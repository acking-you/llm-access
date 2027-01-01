//! Small, credential-free projections of completed Kiro directories.
//! A delayed database fill must never overwrite a newer live observation.
use anyhow::{ensure, Context};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use super::RequestCache;

const MAX_BYTES: usize = 64 * 1024;
// Fit a normal inventory page into one round trip, while retaining the
// previous upper bound of 64 full GETRANGE replies per pipeline.
const PAGE: usize = 200;
const FULL_ROWS: usize = 64;
const PIPE_BYTES: usize = FULL_ROWS * (MAX_BYTES + 1);
// This TTL limits cache residency only. A miss reads the durable row.
const RETENTION: u64 = 36 * 3600;
const WRITE_IF_NEWER: &str = r#"
local head = redis.call('GETRANGE',KEYS[1],0,23)
local t = tonumber(string.match(head, '^(%d+):'))
if t and t > tonumber(ARGV[1]) then return 0 end
redis.call('SET',KEYS[1],ARGV[1] .. ':' .. ARGV[2],'EX',ARGV[3])
return 1
"#;

// Redis GETRANGE uses an inclusive end. Always fetch a sentinel byte so a
// valid JSON prefix cannot be mistaken for a complete observation.
fn range_end(count: usize) -> usize {
    (PIPE_BYTES / count.max(1)).saturating_sub(1).min(MAX_BYTES)
}

async fn read_ranges<'a>(
    conn: &mut redis::aio::ConnectionManager,
    keys: impl Iterator<Item = &'a String>,
    end: usize,
) -> anyhow::Result<Vec<Vec<u8>>> {
    let mut pipe = redis::pipe();
    for key in keys {
        pipe.cmd("GETRANGE").arg(key).arg(0).arg(end);
    }
    let blobs: Vec<Vec<u8>> = pipe
        .query_async(conn)
        .await
        .context("read Kiro catalog batch")?;
    ensure!(blobs.len() == pipe.len(), "invalid catalog response count");
    Ok(blobs)
}

impl RequestCache {
    /// Do not put account names, endpoints, auth fields or profiles in the key.
    pub fn kiro_catalog_key(&self, name: &str, digest: &str) -> String {
        let mut hash = Sha256::new();
        hash.update(name.as_bytes());
        hash.update([0]);
        hash.update(digest.as_bytes());
        format!("{}:kiro:catalog:v1:{:x}", self.key_prefix, hash.finalize())
    }

    /// Bounded reads preserve order. Missing, oversized or corrupt rows are
    /// individual misses; readers still validate the scope and embedded time.
    pub async fn kiro_catalogs<T: DeserializeOwned>(
        &self,
        keys: &[String],
    ) -> anyhow::Result<Vec<Option<(i64, T)>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.connection().await?;
        let mut rows = Vec::with_capacity(keys.len());
        for batch in keys.chunks(PAGE) {
            let end = range_end(batch.len());
            let blobs = read_ranges(&mut conn, batch.iter(), end).await?;
            let mut large = Vec::new();
            for (key, raw) in batch.iter().zip(blobs) {
                if end < MAX_BYTES && raw.len() > end {
                    large.push((rows.len(), key));
                    rows.push(None);
                } else {
                    rows.push(decode(&raw));
                }
            }
            // Fetch whole large values, never splice versions across reads.
            for group in large.chunks(FULL_ROWS) {
                let blobs =
                    read_ranges(&mut conn, group.iter().map(|(_, key)| *key), MAX_BYTES).await?;
                for ((index, _), raw) in group.iter().zip(blobs) {
                    *rows.get_mut(*index).context("invalid catalog position")? = decode(&raw);
                }
            }
        }
        Ok(rows)
    }

    /// Store only snapshots that have been accepted by the durable store.
    pub async fn put_kiro_catalogs<T: Serialize>(
        &self,
        entries: &[(String, i64, T)],
    ) -> anyhow::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut conn = self.connection().await?;
        for batch in entries.chunks(PAGE) {
            let mut bytes = 0;
            let mut pipe = redis::pipe();
            for (key, time, row) in batch {
                let data = serde_json::to_vec(row)?;
                ensure!(*time > 0 && data.len() + 24 <= MAX_BYTES, "invalid catalog size or time");
                // Include a conservative allowance for RESP, time and expiry.
                let size = data.len() + key.len() + WRITE_IF_NEWER.len() + 256;
                ensure!(size <= PIPE_BYTES, "catalog key too large");
                if bytes + size > PIPE_BYTES {
                    pipe.exec_async(&mut conn).await.context("publish Kiro catalog batch")?;
                    pipe = redis::pipe();
                    bytes = 0;
                }
                bytes += size;
                pipe.cmd("EVAL")
                    .arg(WRITE_IF_NEWER)
                    .arg(1)
                    .arg(key)
                    .arg(*time)
                    .arg(data)
                    .arg(RETENTION)
                    .ignore();
            }
            pipe.exec_async(&mut conn)
                .await
                .context("publish Kiro catalog batch")?;
        }
        Ok(())
    }
}

fn decode<T: DeserializeOwned>(raw: &[u8]) -> Option<(i64, T)> {
    if raw.len() > MAX_BYTES {
        return None;
    }
    let (at, payload) = std::str::from_utf8(raw).ok()?.split_once(':')?;
    let at: i64 = at.parse().ok()?;
    (at > 0).then(|| serde_json::from_str(payload).ok().map(|value| (at, value)))?
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalid_rows_are_independent_misses() {
        for raw in
            [b"".as_slice(), b"-1:2", b"2:", b"2:{", b"3:bad", &[0xff], &vec![0; MAX_BYTES + 1]]
        {
            assert!(decode::<u64>(raw).is_none());
        }
        assert_eq!(decode::<u64>(b"7:99"), Some((7, 99)));
    }

    #[test]
    fn every_page_has_room_for_a_truncation_sentinel() {
        for count in 1..=PAGE {
            let end = range_end(count);
            assert!(end <= MAX_BYTES);
            assert!((end + 1) * count <= PIPE_BYTES);
            assert_eq!(end == MAX_BYTES, count <= FULL_ROWS);
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated LLM_ACCESS_TEST_VALKEY_URL"]
    async fn catalog_batch_survives_restart_and_ignores_late_backfill() {
        let config = super::super::RequestCacheConfig {
            url: std::env::var("LLM_ACCESS_TEST_VALKEY_URL").expect("isolated store"),
            key_prefix: format!("kiro-catalog-test-{}", std::process::id()),
        };
        let cache = RequestCache::new(config.clone()).expect("fixture");
        let key = cache.kiro_catalog_key("private-user", "identity");
        let other = cache.kiro_catalog_key("private-user", "changed");
        assert!(!key.contains("private-user"));
        assert_ne!(key, other);
        cache
            .put_kiro_catalogs(&[(key.clone(), 20, "new")])
            .await
            .expect("live");
        cache
            .put_kiro_catalogs(&[(key.clone(), 10, "old")])
            .await
            .expect("stale");
        let next = RequestCache::new(config).expect("restart");
        let batch = next
            .kiro_catalogs::<String>(&[other, key.clone()])
            .await
            .expect("reload");
        assert_eq!(batch, [None, Some((20, "new".to_owned()))]);
        let mut conn = next.connection().await.expect("cache");
        // A wide first page, more than one overflow batch, a missing
        // neighbor and a short final page must all keep their positions.
        let rows = (0..PAGE + 2)
            .map(|i| {
                let k = cache.kiro_catalog_key("batch", &i.to_string());
                let payload = match i {
                    0 => "y".repeat(range_end(PAGE) - 5),
                    1..=70 => "x".repeat(61 * 1024),
                    _ => format!("model-{i}"),
                };
                (k, 20, payload)
            })
            .collect::<Vec<_>>();
        cache.put_kiro_catalogs(&rows).await.expect("wide write");
        let mut keys = rows
            .iter()
            .map(|(key, _, _)| key.clone())
            .collect::<Vec<_>>();
        // A syntactically valid prefix padded past the hard cap is a miss.
        let corrupt = cache.kiro_catalog_key("corrupt", "account");
        redis::cmd("SET")
            .arg(&corrupt)
            .arg(format!("20:\"ok\"{}", " ".repeat(MAX_BYTES)))
            .arg("EX")
            .arg(60)
            .query_async::<()>(&mut conn)
            .await
            .expect("oversized");
        keys.insert(7, corrupt);
        keys.insert(PAGE - 1, cache.kiro_catalog_key("absent", "identity"));
        let mut read = next
            .kiro_catalogs::<String>(&keys)
            .await
            .expect("wide read");
        assert_eq!(read.len(), keys.len());
        assert_eq!(read.remove(PAGE - 1), None);
        assert_eq!(read.remove(7), None);
        for (actual, (_, t, text)) in read.into_iter().zip(rows) {
            assert_eq!(actual, Some((t, text)));
        }
        redis::cmd("DEL")
            .arg(key)
            .arg(keys)
            .query_async::<()>(&mut conn)
            .await
            .expect("cleanup");
    }
}
