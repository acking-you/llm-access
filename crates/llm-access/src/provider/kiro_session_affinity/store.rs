//! Shared, write-through affinity records. Keys contain only scoped hashes.
use std::time::Duration;

use anyhow::Context;
use futures_util::future::BoxFuture;
use llm_access_store::request_cache::RequestCacheConfig;
use tokio::sync::OnceCell;

#[derive(Debug)]
pub(super) struct Store {
    client: redis::Client,
    prefix: String,
    connection: OnceCell<redis::aio::ConnectionManager>,
}

impl Store {
    pub(super) fn new(config: &RequestCacheConfig) -> anyhow::Result<Self> {
        Ok(Self {
            client: redis::Client::open(config.url.clone()).context("open Kiro affinity store")?,
            prefix: format!("{}:kiro:affinity:v1", config.key_prefix),
            connection: OnceCell::new(),
        })
    }

    fn connection(&self) -> BoxFuture<'_, anyhow::Result<redis::aio::ConnectionManager>> {
        Box::pin(async move {
            Ok(self
                .connection
                .get_or_try_init(|| async { self.client.get_connection_manager().await })
                .await?
                .clone())
        })
    }

    pub(super) async fn get(&self, key: &str) -> anyhow::Result<Option<String>> {
        tokio::time::timeout(Duration::from_millis(750), async {
            let mut conn = self.connection().await?;
            // Records are small and gateway-owned. Bound retrieval even if
            // external storage has been corrupted.
            let value: Option<String> = redis::Script::new(
                "local v = redis.call('GET', KEYS[1]); if v and string.len(v) <= 4096 then return \
                 v end; return false",
            )
            .key(format!("{}:{key}", self.prefix))
            .invoke_async(&mut conn)
            .await?;
            Ok(value)
        })
        .await
        .context("Kiro affinity read timeout")?
    }

    /// Compare-and-set prevents another process or an older request from
    /// replacing the current owner. Return the winning serialized record.
    pub(super) async fn compare_set(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl: Duration,
    ) -> anyhow::Result<String> {
        tokio::time::timeout(Duration::from_millis(750), async {
            let mut conn = self.connection().await?;
            let winner: String = redis::Script::new(
                "local old = redis.call('GET', KEYS[1]); if old and string.len(old) > 4096 then \
                 return redis.error_reply('invalid affinity record') end; if not old or old == \
                 ARGV[1] then redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3]); return ARGV[2] \
                 end; return old",
            )
            .key(format!("{}:{key}", self.prefix))
            .arg(expected.unwrap_or(""))
            .arg(value)
            .arg(ttl.as_secs().max(1))
            .invoke_async(&mut conn)
            .await?;
            Ok(winner)
        })
        .await
        .context("Kiro affinity write timeout")?
    }

    /// Only for route hints prefixed with a fixed-width completion timestamp.
    pub(super) async fn set_newer(
        &self,
        key: &str,
        value: &str,
        ttl: Duration,
    ) -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_millis(750), async {
            let mut conn = self.connection().await?;
            redis::Script::new(
                "local old=redis.call('GET',KEYS[1]); if not old or string.len(old)>2048 or \
                 old<ARGV[1] then redis.call('SET',KEYS[1],ARGV[1],'EX',ARGV[2]) end; return 1",
            )
            .key(format!("{}:{key}", self.prefix))
            .arg(value)
            .arg(ttl.as_secs().max(1))
            .invoke_async::<i64>(&mut conn)
            .await?;
            Ok(())
        })
        .await
        .context("destination hint write timeout")?
    }

    pub(super) async fn set(&self, key: &str, value: &str, ttl: Duration) -> anyhow::Result<()> {
        tokio::time::timeout(Duration::from_millis(750), async {
            let mut conn = self.connection().await?;
            redis::cmd("SET")
                .arg(format!("{}:{key}", self.prefix))
                .arg(value)
                .arg("EX")
                .arg(ttl.as_secs().max(1))
                .query_async::<()>(&mut conn)
                .await?;
            Ok(())
        })
        .await
        .context("Kiro affinity write timeout")?
    }
}
