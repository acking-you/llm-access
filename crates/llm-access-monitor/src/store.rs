//! Bounded SQLite snapshot history. Select timestamps before decoding JSON.

use std::{path::Path, time::Duration};

use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use serde_json::Value;

#[derive(Clone)]
pub(crate) struct Store {
    path: String,
    max_bytes: u64,
    retention_ms: i64,
}

impl Store {
    pub(crate) fn open(path: impl AsRef<Path>, max_bytes: u64, retention_ms: i64) -> Result<Self> {
        anyhow::ensure!(max_bytes >= 1024 * 1024, "history capacity must be at least 1 MiB");
        anyhow::ensure!(retention_ms > 0, "history retention must be positive");
        let store = Self {
            path: path.as_ref().to_string_lossy().into_owned(),
            max_bytes,
            retention_ms,
        };
        let conn = store.connection()?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS samples (sampled_at_ms INTEGER PRIMARY KEY, snapshot TEXT \
             NOT NULL);",
        )?;
        Ok(store)
    }

    fn connection(&self) -> Result<Connection> {
        let conn = Connection::open(&self.path)
            .with_context(|| format!("open monitor history {}", self.path))?;
        conn.busy_timeout(Duration::from_secs(2))?;
        conn.execute_batch(
            "PRAGMA synchronous=NORMAL; PRAGMA cache_size=-2048; PRAGMA \
             journal_size_limit=4194304;",
        )?;
        let page_size: u64 = conn
            .query_row("PRAGMA page_size", [], |r| r.get::<_, u32>(0))?
            .into();
        conn.pragma_update(None, "max_page_count", i64::try_from(self.max_bytes / page_size)?)?;
        Ok(conn)
    }

    pub(crate) fn insert(&self, sampled_at_ms: i64, snapshot: &Value) -> Result<()> {
        let mut conn = self.connection()?;
        let text = serde_json::to_string(snapshot)?;
        anyhow::ensure!(
            text.len() as u64 <= self.max_bytes / 4,
            "snapshot exceeds history capacity"
        );
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM samples WHERE sampled_at_ms < ?", [
            sampled_at_ms.saturating_sub(self.retention_ms)
        ])?;
        // Allocated pages remain after DELETE. Count only occupied pages, otherwise
        // crossing the threshold once would continuously erase retained history.
        let page_size = tx.query_row("PRAGMA page_size", [], |r| r.get::<_, u32>(0))? as u64;
        loop {
            let allocated = tx.query_row("PRAGMA page_count", [], |r| r.get::<_, u32>(0))? as u64;
            let free = tx.query_row("PRAGMA freelist_count", [], |r| r.get::<_, u32>(0))? as u64;
            let occupied = allocated.saturating_sub(free) * page_size;
            if occupied + text.len() as u64 * 2 < self.max_bytes * 3 / 4 {
                break;
            }
            let deleted = tx.execute(
                "DELETE FROM samples WHERE sampled_at_ms IN
                (SELECT sampled_at_ms FROM samples ORDER BY sampled_at_ms LIMIT 32)",
                [],
            )?;
            if deleted == 0 {
                break;
            }
        }
        tx.execute("INSERT OR REPLACE INTO samples(sampled_at_ms,snapshot) VALUES(?,?)", params![
            sampled_at_ms,
            text
        ])?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn history(
        &self,
        from: i64,
        to: i64,
        scope: Option<&str>,
        points: usize,
    ) -> Result<Vec<Value>> {
        let conn = self.connection()?;
        let points = points.clamp(1, 360) as i64;
        let width = (to.saturating_sub(from).saturating_add(1) / points).max(1);
        // The inner query scans the INTEGER PRIMARY KEY only. JSON is fetched
        // for at most `points` samples, not every 10-second snapshot in 24 hours.
        let mut stmt = conn.prepare(
            "SELECT sampled_at_ms,snapshot FROM samples WHERE sampled_at_ms IN
            (SELECT MAX(sampled_at_ms) FROM samples WHERE sampled_at_ms >= ?1 AND sampled_at_ms <= \
             ?2
             GROUP BY MIN((sampled_at_ms - ?1) / ?3, ?4 - 1)) ORDER BY sampled_at_ms",
        )?;
        let rows = stmt.query_map(params![from, to, width, points], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?;
        rows.map(|row| {
            let (ts, text) = row?;
            let value: Value = serde_json::from_str(&text).context("decode monitor history")?;
            Ok(serde_json::json!({"sampled_at_ms": ts, "metrics": select_scope(&value, scope.unwrap_or("host"))}))
        }).collect()
    }

    pub(crate) fn events(&self, from: i64, to: i64) -> Result<Vec<Value>> {
        let conn = self.connection()?;
        // SQLite streams matching JSON events. Bound both the response and Rust
        // allocations; the endpoint is for occasional lifecycle inspection.
        let mut stmt = conn.prepare("SELECT event.value FROM samples, json_each(samples.snapshot, '$.events') AS event
            WHERE sampled_at_ms >= ?1 AND sampled_at_ms <= ?2 ORDER BY sampled_at_ms DESC LIMIT 500")?;
        let rows = stmt.query_map(params![from, to], |r| r.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }
}

fn select_scope(value: &Value, scope: &str) -> Value {
    if scope == "host" {
        return value.get("metrics").cloned().unwrap_or(Value::Null);
    }
    if let Some(id) = scope.strip_prefix("process:") {
        return value
            .get("processes")
            .and_then(Value::as_array)
            .and_then(|a| {
                a.iter()
                    .find(|p| p.get("id").and_then(Value::as_str) == Some(id))
            })
            .and_then(|p| p.get("metrics"))
            .cloned()
            .unwrap_or(Value::Null);
    }
    for key in ["cgroups", "disks", "networks", "filesystems"] {
        if let Some(item) = value.get(key).and_then(Value::as_array).and_then(|a| {
            a.iter()
                .find(|v| v.get("id").and_then(Value::as_str) == Some(scope))
        }) {
            return item.get("metrics").cloned().unwrap_or(Value::Null);
        }
    }
    Value::Null
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retained_history_is_bounded_and_pid_incarnations_are_separate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("history.sqlite3");
        let store = Store::open(&path, 1024 * 1024, 100).expect("store");
        for ts in 0..200 {
            store.insert(ts, &serde_json::json!({"metrics":{"cpu_percent":ts},"processes":[{"id":"boot:42:1","metrics":{"rss_bytes":ts}}],"events":[]})).expect("insert");
        }
        let points = store.history(0, 199, None, 10).expect("history");
        assert!(points.len() <= 10);
        assert_eq!(points.last().expect("last")["sampled_at_ms"], 199);
        assert!(
            points.first().expect("first")["sampled_at_ms"]
                .as_i64()
                .expect("time")
                >= 99
        );
        assert_eq!(
            store
                .history(199, 199, Some("process:boot:42:2"), 1)
                .expect("history")[0]["metrics"],
            Value::Null
        );
        let reopened = Store::open(&path, 1024 * 1024, 100).expect("reopen");
        assert_eq!(
            reopened
                .history(199, 199, Some("process:boot:42:1"), 1)
                .expect("history")[0]["metrics"]["rss_bytes"],
            199
        );
    }

    #[test]
    fn full_database_reuses_pages_without_erasing_every_sample() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("history.sqlite3");
        let store = Store::open(&path, 1024 * 1024, 1_000_000).expect("store");
        let value = serde_json::json!({"metrics":{"cpu_percent":1},"padding":"x".repeat(16*1024),"events":[]});
        for ts in 0..200 {
            store.insert(ts, &value).expect("bounded insert");
        }
        let history = store.history(0, 199, None, 360).expect("history");
        assert!(history.len() > 5 && history.len() < 100, "retained {}", history.len());
        assert_eq!(history.last().expect("last")["sampled_at_ms"], 199);
        assert!(std::fs::metadata(path).expect("db size").len() <= 1024 * 1024);
    }
}
