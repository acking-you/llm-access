//! Small, credential-free projections of completed Kiro directories.
//! A delayed database fill must never overwrite a newer live observation.
use anyhow::{ensure, Context};
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

use super::RequestCache;

const MAX_BYTES: usize = 64 * 1024;
const CHUNK: usize = 64;
// This TTL limits cache residency only. A miss reads the durable row.
const RETENTION: u64 = 36 * 3600;
const WRITE_IF_NEWER: &str = r#"
local head = redis.call('GETRANGE',KEYS[1],0,23)
local t = tonumber(string.match(head, '^(%d+):'))
if t and t > tonumber(ARGV[1]) then return 0 end
redis.call('SET',KEYS[1],ARGV[1] .. ':' .. ARGV[2],'EX',ARGV[3])
return 1
"#;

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
        for batch in keys.chunks(CHUNK) {
            let mut pipe = redis::pipe();
            for key in batch {
                pipe.cmd("GETRANGE").arg(key).arg(0).arg(MAX_BYTES);
            }
            let blobs: Vec<Vec<u8>> = pipe
                .query_async(&mut conn)
                .await
                .context("read Kiro catalog batch")?;
            ensure!(blobs.len() == batch.len(), "invalid catalog response count");
            rows.extend(blobs.iter().map(|raw| decode(raw)));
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
        for batch in entries.chunks(CHUNK) {
            let mut pipe = redis::pipe();
            for (key, time, row) in batch {
                let data = serde_json::to_vec(row)?;
                ensure!(*time > 0 && data.len() + 24 <= MAX_BYTES, "invalid catalog size or time");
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
        redis::cmd("DEL")
            .arg(key)
            .query_async::<()>(&mut conn)
            .await
            .expect("cleanup");
    }
}
