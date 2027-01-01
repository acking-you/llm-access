//! Shared Valkey transport and cache operations for the control and usage
//! planes. The caller owns the schema for each typed payload.
mod connection;
mod kiro_catalog;
use std::time::Duration;

use anyhow::Context;
pub use connection::RequestCacheConnection;
use redis::AsyncCommands;
#[cfg(feature = "catalog")]
use redis::Commands;
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};

const AUTH_CACHE_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const RUNTIME_CONFIG_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const REQUEST_SNAPSHOT_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const ACCOUNT_VIEW_TTL: Duration = Duration::from_secs(4 * 60 * 60);
const ACCOUNT_AUTH_TTL: Duration = Duration::from_secs(4 * 60 * 60);
/// One ZSET member per `{provider}:{account_name}`. ZADD updates the score
/// in place, so a name never accumulates duplicate dirty entries. The cap is
/// a safety rail above the live account set, not a history of updates.
const TOKEN_DIRTY_MAX_MEMBERS: usize = 4096;
const PROXY_METADATA_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const ANTHROPIC_UPSTREAM_CHANNELS_TTL: Duration = Duration::from_secs(4 * 60 * 60);
const USAGE_PROXY_ATTRIBUTION_TTL: Duration = Duration::from_secs(30 * 60);
#[cfg(feature = "catalog")]
const USAGE_CATALOG_LOOKUP_TTL: Duration = Duration::from_secs(15 * 60);
#[cfg(feature = "catalog")]
const USAGE_CATALOG_EVENT_LOCATOR_TTL: Duration = Duration::from_secs(30 * 60);
const NEGATIVE_AUTH_TTL: Duration = Duration::from_secs(5 * 60);
const SET_PIPELINE_CHUNK: usize = 128;

/// Shared Valkey configuration for the request-path cache layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestCacheConfig {
    /// Redis or Valkey connection URL.
    pub url: String,
    /// Stable namespace prefix used for all cache entries of one deployment.
    pub key_prefix: String,
}

/// Lazy client and namespace. Cloning shares the connection manager.
#[derive(Debug, Clone)]
pub struct RequestCache {
    connection: RequestCacheConnection,
    key_prefix: String,
}

/// One account in `{prefix}:dispatch:token-dirty`. Member is unique per name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenDirtyEntry {
    /// Owning provider.
    pub provider: String,
    /// Account name without the provider prefix.
    pub account_name: String,
    /// ZSET score and durable account clock. Reconciliation queries this
    /// watermark inclusively so two writes in one millisecond cannot be lost.
    pub updated_at_ms: i64,
}

/// ZSET member for one account. Re-ZADD of the same name only updates score.
fn token_dirty_member(provider: &str, account_name: &str) -> String {
    format!("{provider}:{account_name}")
}

fn parse_token_dirty_member(member: &str) -> Option<(&str, &str)> {
    let (provider, account_name) = member.split_once(':')?;
    if provider.is_empty() || account_name.is_empty() {
        None
    } else {
        Some((provider, account_name))
    }
}

/// Inclusive stop rank for `ZREMRANGEBYRANK` when cardinality exceeds `max`.
fn token_dirty_trim_stop_rank(card: usize, max: usize) -> Option<isize> {
    if card <= max {
        None
    } else {
        Some((card - max - 1) as isize)
    }
}

impl RequestCache {
    // v7 isolates active key policies from the retired provider settings.
    const AUTH_CACHE_NAMESPACE: &str = "auth:v7";
    #[cfg(feature = "catalog")]
    // v3: segment totals gained credit_total / credit_missing_events.
    const USAGE_CATALOG_CACHE_NAMESPACE: &str = "usage:catalog:v3";
    // v15 carries the Kiro reviewer configuration.
    const RUNTIME_CONFIG_CACHE_NAMESPACE: &str = "runtime:config:v15";
    // v9 embeds the same policy as the v7 key cache.
    const REQUEST_SNAPSHOT_CACHE_NAMESPACE: &str = "req:v9";

    /// Prepare a lazily connected client for this deployment.
    pub fn new(config: RequestCacheConfig) -> anyhow::Result<Self> {
        let connection = RequestCacheConnection::new(&config.url)?;
        Ok(Self {
            connection,
            key_prefix: config.key_prefix,
        })
    }

    /// Namespaced key for auth.
    pub fn auth_key(&self, secret_hash: &str) -> String {
        format!("{}:{}:{secret_hash}", self.key_prefix, Self::AUTH_CACHE_NAMESPACE)
    }

    /// Namespaced key for request snapshot.
    pub fn request_snapshot_key(&self, provider: &str, key_id: &str) -> String {
        format!(
            "{}:{}:{provider}:{key_id}",
            self.key_prefix,
            Self::REQUEST_SNAPSHOT_CACHE_NAMESPACE
        )
    }

    /// Namespaced key for runtime config.
    pub fn runtime_config_key(&self) -> String {
        format!("{}:{}", self.key_prefix, Self::RUNTIME_CONFIG_CACHE_NAMESPACE)
    }


    /// Namespaced key for proxy configs.
    pub fn proxy_configs_key(&self, scope: &str) -> String {
        format!("{}:proxy:scope:{scope}:configs", self.key_prefix)
    }

    /// Namespaced key for proxy binding.
    pub fn proxy_binding_key(&self, provider: &str, scope: &str) -> String {
        format!("{}:proxy:scope:{scope}:binding:{provider}", self.key_prefix)
    }

    /// Namespaced key for account view.
    pub fn account_view_key(&self, provider: &str, account_name: &str, scope: &str) -> String {
        format!("{}:acct:view:scope:{scope}:{provider}:{account_name}", self.key_prefix)
    }

    /// Namespaced key for account auth.
    pub fn account_auth_key(&self, provider: &str, account_name: &str) -> String {
        format!("{}:acct:auth:{provider}:{account_name}", self.key_prefix)
    }


    /// Namespaced key for dispatch generation.
    pub fn dispatch_generation_key(&self, provider: &str) -> String {
        format!("{}:gen:dispatch:{provider}", self.key_prefix)
    }

    /// Namespaced key for dispatch inventory.
    pub fn dispatch_inventory_key(&self, provider: &str) -> String {
        format!("{}:dispatch:inventory:{provider}", self.key_prefix)
    }

    /// Namespaced key for token dirty.
    pub fn token_dirty_key(&self) -> String {
        format!("{}:dispatch:token-dirty", self.key_prefix)
    }

    /// Cache lifetime for dispatch inventory.
    pub fn dispatch_inventory_ttl(&self) -> Duration {
        REQUEST_SNAPSHOT_TTL
    }

    /// Namespaced key for anthropic upstream channels.
    pub fn anthropic_upstream_channels_key(&self, scope: &str) -> String {
        format!("{}:anthropic-upstream:scope:{scope}:channels", self.key_prefix)
    }

    /// Namespaced key for usage proxy attribution.
    pub fn usage_proxy_attribution_key(
        &self,
        provider: &str,
        account_name: &str,
        scope: &str,
    ) -> String {
        format!("{}:usage:proxy:scope:{scope}:{provider}:{account_name}", self.key_prefix)
    }

    /// Cache lifetime for anthropic upstream channels.
    pub fn anthropic_upstream_channels_ttl(&self, _scope: &str) -> Duration {
        ANTHROPIC_UPSTREAM_CHANNELS_TTL
    }

    #[cfg(feature = "catalog")]
    /// Namespaced key for usage catalog generation.
    pub fn usage_catalog_generation_key(&self) -> String {
        format!("{}:{}:gen", self.key_prefix, Self::USAGE_CATALOG_CACHE_NAMESPACE)
    }

    #[cfg(feature = "catalog")]
    /// Namespaced key for usage catalog rollups.
    pub fn usage_catalog_rollups_key(&self) -> String {
        format!("{}:{}:rollups", self.key_prefix, Self::USAGE_CATALOG_CACHE_NAMESPACE)
    }

    #[cfg(feature = "catalog")]
    /// Namespaced key for usage catalog filtered segments.
    pub fn usage_catalog_filtered_segments_key(&self, query_fingerprint: &str) -> String {
        format!(
            "{}:{}:segments:filtered:{query_fingerprint}",
            self.key_prefix,
            Self::USAGE_CATALOG_CACHE_NAMESPACE
        )
    }

    #[cfg(feature = "catalog")]
    /// Namespaced key for usage catalog event locator.
    pub fn usage_catalog_event_locator_key(&self, event_id: &str) -> String {
        format!("{}:{}:event:{event_id}", self.key_prefix, Self::USAGE_CATALOG_CACHE_NAMESPACE)
    }

    #[cfg(feature = "catalog")]
    /// Namespaced key for usage catalog filter options.
    pub fn usage_catalog_filter_options_key(&self, query_fingerprint: &str) -> String {
        format!(
            "{}:{}:filter-options:{query_fingerprint}",
            self.key_prefix,
            Self::USAGE_CATALOG_CACHE_NAMESPACE
        )
    }

    /// Cache lifetime for auth.
    pub fn auth_ttl(&self, secret_hash: &str) -> Duration {
        deterministic_jitter_ttl(&self.auth_key(secret_hash), AUTH_CACHE_TTL, 0.8, 1.2)
    }

    /// Cache lifetime for negative auth.
    pub fn negative_auth_ttl(&self, secret_hash: &str) -> Duration {
        deterministic_jitter_ttl(&self.auth_key(secret_hash), NEGATIVE_AUTH_TTL, 0.6, 1.4)
    }

    /// Cache lifetime for runtime config.
    pub fn runtime_config_ttl(&self) -> Duration {
        deterministic_jitter_ttl(&self.runtime_config_key(), RUNTIME_CONFIG_TTL, 0.8, 1.2)
    }


    /// Cache lifetime for request snapshot.
    pub fn request_snapshot_ttl(&self, provider: &str, key_id: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.request_snapshot_key(provider, key_id),
            REQUEST_SNAPSHOT_TTL,
            0.8,
            1.2,
        )
    }


    /// Cache lifetime for proxy configs.
    pub fn proxy_configs_ttl(&self, scope: &str) -> Duration {
        deterministic_jitter_ttl(&self.proxy_configs_key(scope), PROXY_METADATA_TTL, 0.8, 1.2)
    }

    /// Cache lifetime for proxy binding.
    pub fn proxy_binding_ttl(&self, provider: &str, scope: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.proxy_binding_key(provider, scope),
            PROXY_METADATA_TTL,
            0.8,
            1.2,
        )
    }

    /// Cache lifetime for account view.
    pub fn account_view_ttl(&self, provider: &str, account_name: &str, scope: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.account_view_key(provider, account_name, scope),
            ACCOUNT_VIEW_TTL,
            0.75,
            1.25,
        )
    }

    /// Cache lifetime for account auth.
    pub fn account_auth_ttl(&self, provider: &str, account_name: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.account_auth_key(provider, account_name),
            ACCOUNT_AUTH_TTL,
            0.75,
            1.25,
        )
    }

    #[cfg(feature = "catalog")]
    /// Cache lifetime for usage catalog rollups.
    pub fn usage_catalog_rollups_ttl(&self) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_rollups_key(),
            USAGE_CATALOG_LOOKUP_TTL,
            0.8,
            1.2,
        )
    }

    /// Cache lifetime for usage proxy attribution.
    pub fn usage_proxy_attribution_ttl(
        &self,
        provider: &str,
        account_name: &str,
        scope: &str,
    ) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_proxy_attribution_key(provider, account_name, scope),
            USAGE_PROXY_ATTRIBUTION_TTL,
            0.8,
            1.2,
        )
    }

    #[cfg(feature = "catalog")]
    /// Cache lifetime for usage catalog filtered segments.
    pub fn usage_catalog_filtered_segments_ttl(&self, query_fingerprint: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_filtered_segments_key(query_fingerprint),
            USAGE_CATALOG_LOOKUP_TTL,
            0.8,
            1.2,
        )
    }

    #[cfg(feature = "catalog")]
    /// Cache lifetime for usage catalog event locator.
    pub fn usage_catalog_event_locator_ttl(&self, event_id: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_event_locator_key(event_id),
            USAGE_CATALOG_EVENT_LOCATOR_TTL,
            0.8,
            1.2,
        )
    }

    #[cfg(feature = "catalog")]
    /// Cache lifetime for usage catalog filter options.
    pub fn usage_catalog_filter_options_ttl(&self, query_fingerprint: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_filter_options_key(query_fingerprint),
            USAGE_CATALOG_LOOKUP_TTL,
            0.8,
            1.2,
        )
    }

    /// Decode one cached value. A missing key returns `None`.
    pub async fn get_json<T>(&self, key: &str) -> anyhow::Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        let mut conn = self.connection().await?;
        let value: Option<String> = conn
            .get(key)
            .await
            .with_context(|| format!("redis GET `{key}`"))?;
        value
            .map(|json| serde_json::from_str(&json).context("decode request cache json"))
            .transpose()
    }

    /// Read JSON values in request order, preserving misses.
    pub async fn mget_json<T>(&self, keys: &[String]) -> anyhow::Result<Vec<Option<T>>>
    where
        T: DeserializeOwned,
    {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.connection().await?;
        let raw: Vec<Option<String>> = redis::cmd("MGET")
            .arg(keys)
            .query_async(&mut conn)
            .await
            .context("redis MGET request cache json")?;
        raw.into_iter()
            .map(|value| {
                value
                    .map(|json| serde_json::from_str(&json).context("decode request cache json"))
                    .transpose()
            })
            .collect()
    }

    /// Publish a value with a nonzero expiry.
    pub async fn set_json<T>(&self, key: &str, value: &T, ttl: Duration) -> anyhow::Result<()>
    where
        T: Serialize,
    {
        let payload = serde_json::to_string(value).context("encode request cache json")?;
        let ttl_seconds = duration_to_redis_secs(ttl);
        let mut conn = self.connection().await?;
        redis::cmd("SET")
            .arg(key)
            .arg(payload)
            .arg("EX")
            .arg(ttl_seconds)
            .query_async::<()>(&mut conn)
            .await
            .with_context(|| format!("redis SET `{key}`"))?;
        Ok(())
    }

    /// Write independent values in bounded pipeline batches.
    pub async fn set_json_many<T>(&self, entries: &[(String, T, Duration)]) -> anyhow::Result<()>
    where
        T: Serialize,
    {
        if entries.is_empty() {
            return Ok(());
        }
        let mut conn = self.connection().await?;
        for chunk in entries.chunks(SET_PIPELINE_CHUNK) {
            let mut pipe = redis::pipe();
            for (key, value, ttl) in chunk {
                let payload = serde_json::to_string(value).context("encode request cache json")?;
                pipe.cmd("SET")
                    .arg(key)
                    .arg(payload)
                    .arg("EX")
                    .arg(duration_to_redis_secs(*ttl))
                    .ignore();
            }
            pipe.exec_async(&mut conn)
                .await
                .context("redis pipelined SET request cache json")?;
        }
        Ok(())
    }

    /// Invalidate a key, whether or not it currently exists.
    pub async fn delete(&self, key: &str) -> anyhow::Result<()> {
        let mut conn = self.connection().await?;
        let _: usize = conn
            .del(key)
            .await
            .with_context(|| format!("redis DEL `{key}`"))?;
        Ok(())
    }

    /// Invalidate multiple keys in one operation.
    pub async fn delete_many<'a, I>(&self, keys: I) -> anyhow::Result<()>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let keys = keys
            .into_iter()
            .filter(|key| !key.is_empty())
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        if keys.is_empty() {
            return Ok(());
        }
        let mut conn = self.connection().await?;
        let _: usize = conn
            .del(keys)
            .await
            .context("redis DEL many request cache keys")?;
        Ok(())
    }

    /// Read the current revision without incrementing it.
    pub async fn get_i64(&self, key: &str) -> anyhow::Result<Option<i64>> {
        let mut conn = self.connection().await?;
        let value: Option<i64> = conn
            .get(key)
            .await
            .with_context(|| format!("redis GET integer `{key}`"))?;
        Ok(value)
    }

    /// Advance a revision and return its new value.
    pub async fn incr(&self, key: &str) -> anyhow::Result<i64> {
        let mut conn = self.connection().await?;
        conn.incr(key, 1)
            .await
            .with_context(|| format!("redis INCR `{key}`"))
    }

    /// Mark one account dirty. Same member is reused so a name cannot stack
    /// duplicate entries; only the latest `updated_at_ms` score is kept.
    /// Publish a changed token timestamp and trim the bounded change index.
    pub async fn note_token_dirty(
        &self,
        provider: &str,
        account_name: &str,
        updated_at_ms: i64,
    ) -> anyhow::Result<()> {
        let key = self.token_dirty_key();
        let member = token_dirty_member(provider, account_name);
        let ttl_seconds = duration_to_redis_secs(ACCOUNT_AUTH_TTL);
        let mut conn = self.connection().await?;
        // Pipelines always decode their non-ignored replies as an array, even
        // when only ZCARD contributes a value. A one-element tuple mirrors
        // that wire shape; asking Redis 1.x for a bare i64 rejects `[card]`.
        let (card,): (i64,) = redis::pipe()
            .cmd("ZADD")
            .arg(&key)
            .arg("GT")
            .arg(updated_at_ms)
            .arg(&member)
            .ignore()
            .cmd("EXPIRE")
            .arg(&key)
            .arg(ttl_seconds)
            .ignore()
            .cmd("ZCARD")
            .arg(&key)
            .query_async(&mut conn)
            .await
            .with_context(|| format!("redis ZADD `{key}`"))?;
        if let Some(stop) =
            token_dirty_trim_stop_rank(card.max(0) as usize, TOKEN_DIRTY_MAX_MEMBERS)
        {
            let _: i64 = redis::cmd("ZREMRANGEBYRANK")
                .arg(&key)
                .arg(0)
                .arg(stop)
                .query_async(&mut conn)
                .await
                .with_context(|| format!("redis ZREMRANGEBYRANK `{key}`"))?;
        }
        Ok(())
    }

    /// Read changes at or after the watermark, including ties.
    pub async fn list_token_dirty_since(
        &self,
        since_ms: i64,
    ) -> anyhow::Result<Vec<TokenDirtyEntry>> {
        let key = self.token_dirty_key();
        // Inclusive replay is intentional. Account updates use millisecond
        // clocks, so an exclusive cursor can skip a second payload written in
        // the same millisecond. At most the newest score bucket is replayed.
        let min = if since_ms <= 0 { "-inf".to_string() } else { since_ms.to_string() };
        let mut conn = self.connection().await?;
        let rows: Vec<(String, f64)> = redis::cmd("ZRANGEBYSCORE")
            .arg(&key)
            .arg(min)
            .arg("+inf")
            .arg("WITHSCORES")
            .query_async(&mut conn)
            .await
            .with_context(|| format!("redis ZRANGEBYSCORE `{key}`"))?;
        Ok(rows
            .into_iter()
            .filter_map(|(member, score)| {
                let (provider, account_name) = parse_token_dirty_member(&member)?;
                Some(TokenDirtyEntry {
                    provider: provider.to_string(),
                    account_name: account_name.to_string(),
                    updated_at_ms: score as i64,
                })
            })
            .collect())
    }

    /// Forget the indexed account after deletion.
    pub async fn remove_token_dirty(
        &self,
        provider: &str,
        account_name: &str,
    ) -> anyhow::Result<()> {
        let key = self.token_dirty_key();
        let member = token_dirty_member(provider, account_name);
        let mut conn = self.connection().await?;
        let _: usize = conn
            .zrem(&key, member)
            .await
            .with_context(|| format!("redis ZREM `{key}`"))?;
        Ok(())
    }

    #[cfg(feature = "catalog")]
    /// Read one typed catalog value on a blocking analytics worker.
    pub fn get_json_blocking<T>(&self, key: &str) -> anyhow::Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        let mut conn = self.connection_blocking()?;
        let value: Option<String> = conn
            .get(key)
            .with_context(|| format!("redis GET `{key}`"))?;
        value
            .map(|json| serde_json::from_str(&json).context("decode request cache json"))
            .transpose()
    }

    #[cfg(feature = "catalog")]
    /// Publish a typed catalog value on a blocking analytics worker.
    pub fn set_json_blocking<T>(&self, key: &str, value: &T, ttl: Duration) -> anyhow::Result<()>
    where
        T: Serialize,
    {
        let payload = serde_json::to_string(value).context("encode request cache json")?;
        let ttl_seconds = duration_to_redis_secs(ttl);
        let mut conn = self.connection_blocking()?;
        redis::cmd("SET")
            .arg(key)
            .arg(payload)
            .arg("EX")
            .arg(ttl_seconds)
            .query::<()>(&mut conn)
            .with_context(|| format!("redis SET `{key}`"))?;
        Ok(())
    }

    #[cfg(feature = "catalog")]
    /// Read a catalog generation on a blocking analytics worker.
    pub fn get_i64_blocking(&self, key: &str) -> anyhow::Result<Option<i64>> {
        let mut conn = self.connection_blocking()?;
        let value: Option<i64> = conn
            .get(key)
            .with_context(|| format!("redis GET integer `{key}`"))?;
        Ok(value)
    }

    #[cfg(feature = "catalog")]
    /// Advance the catalog generation on a blocking analytics worker.
    pub fn incr_blocking(&self, key: &str) -> anyhow::Result<i64> {
        let mut conn = self.connection_blocking()?;
        conn.incr(key, 1)
            .with_context(|| format!("redis INCR `{key}`"))
    }

    async fn connection(&self) -> anyhow::Result<redis::aio::ConnectionManager> {
        self.connection.connection().await
    }

    #[cfg(feature = "catalog")]
    fn connection_blocking(&self) -> anyhow::Result<redis::Connection> {
        self.connection.blocking_connection()
    }
}

fn deterministic_jitter_ttl(
    key: &str,
    base: Duration,
    floor_ratio: f64,
    ceil_ratio: f64,
) -> Duration {
    let digest = Sha256::digest(key.as_bytes());
    let raw = u64::from_be_bytes(digest[..8].try_into().expect("8 digest bytes"));
    let normalized = (raw as f64) / (u64::MAX as f64);
    let ratio = floor_ratio + ((ceil_ratio - floor_ratio) * normalized);
    Duration::from_secs_f64(base.as_secs_f64() * ratio)
}

fn duration_to_redis_secs(ttl: Duration) -> u64 {
    ttl.as_secs().max(1)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[test]
    fn deterministic_jitter_is_stable_for_same_key() {
        let a = super::deterministic_jitter_ttl(
            "llma:req:kiro:key-1",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        let b = super::deterministic_jitter_ttl(
            "llma:req:kiro:key-1",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        assert_eq!(a, b);
    }

    #[test]
    fn deterministic_jitter_differs_for_different_keys() {
        let a = super::deterministic_jitter_ttl(
            "llma:req:kiro:key-1",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        let b = super::deterministic_jitter_ttl(
            "llma:req:kiro:key-2",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        assert_ne!(a, b);
    }

    #[tokio::test]
    async fn set_json_many_empty_skips_redis() {
        let cache = super::RequestCache::new(super::RequestCacheConfig {
            url: "redis://127.0.0.1:6379/0".to_string(),
            key_prefix: "llma:test".to_string(),
        })
        .expect("build request cache");
        cache
            .set_json_many::<serde_json::Value>(&[])
            .await
            .expect("empty pipeline must not connect");
    }

    #[tokio::test]
    #[ignore = "requires LLM_ACCESS_TEST_VALKEY_URL"]
    async fn live_valkey_token_dirty_pipeline_round_trips() {
        let url = std::env::var("LLM_ACCESS_TEST_VALKEY_URL")
            .expect("LLM_ACCESS_TEST_VALKEY_URL must be set");
        let prefix = format!(
            "llma:test:{}:{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        );
        let cache = super::RequestCache::new(super::RequestCacheConfig {
            url,
            key_prefix: prefix,
        })
        .expect("build request cache");

        cache
            .note_token_dirty("kiro", "account-a", 42)
            .await
            .expect("write token-dirty member");
        assert_eq!(
            cache
                .list_token_dirty_since(0)
                .await
                .expect("read token-dirty member"),
            vec![super::TokenDirtyEntry {
                provider: "kiro".to_string(),
                account_name: "account-a".to_string(),
                updated_at_ms: 42,
            }]
        );
        cache
            .remove_token_dirty("kiro", "account-a")
            .await
            .expect("remove token-dirty member");
    }

    #[test]
    fn request_cache_key_namespace_is_stable() {
        let cache = super::RequestCache::new(super::RequestCacheConfig {
            url: "redis://127.0.0.1:6379/0".to_string(),
            key_prefix: "llma:test".to_string(),
        })
        .expect("build request cache");

        assert_eq!(cache.auth_key("secret-hash"), "llma:test:auth:v7:secret-hash".to_string());
        assert_eq!(
            cache.request_snapshot_key("kiro", "key-1"),
            "llma:test:req:v9:kiro:key-1".to_string()
        );
        assert_eq!(
            cache.account_view_key("kiro", "acct-1", "core"),
            "llma:test:acct:view:scope:core:kiro:acct-1".to_string()
        );
        assert_eq!(
            cache.account_auth_key("kiro", "acct-1"),
            "llma:test:acct:auth:kiro:acct-1".to_string()
        );
        assert_eq!(
            cache.proxy_configs_key("edge-a"),
            "llma:test:proxy:scope:edge-a:configs".to_string()
        );
        assert_eq!(
            cache.proxy_binding_key("kiro", "edge-a"),
            "llma:test:proxy:scope:edge-a:binding:kiro".to_string()
        );
        assert_eq!(
            cache.account_view_key("kiro", "acct-1", "edge-a"),
            "llma:test:acct:view:scope:edge-a:kiro:acct-1".to_string()
        );
        assert_eq!(
            cache.dispatch_generation_key("kiro"),
            "llma:test:gen:dispatch:kiro".to_string()
        );
        assert_eq!(cache.token_dirty_key(), "llma:test:dispatch:token-dirty".to_string());
        assert_eq!(
            cache.anthropic_upstream_channels_key("edge-a"),
            "llma:test:anthropic-upstream:scope:edge-a:channels".to_string()
        );
        assert_eq!(
            cache.usage_proxy_attribution_key("kiro", "acct-1", "edge-a"),
            "llma:test:usage:proxy:scope:edge-a:kiro:acct-1".to_string()
        );
        assert_eq!(
            cache.usage_catalog_generation_key(),
            "llma:test:usage:catalog:v3:gen".to_string()
        );
        assert_eq!(
            cache.usage_catalog_rollups_key(),
            "llma:test:usage:catalog:v3:rollups".to_string()
        );
        assert_eq!(
            cache.usage_catalog_filtered_segments_key("start:-:end:-:key:key-1:provider:kiro"),
            "llma:test:usage:catalog:v3:segments:filtered:start:-:end:-:key:key-1:provider:kiro"
                .to_string()
        );
        assert_eq!(
            cache.usage_catalog_event_locator_key("evt-1"),
            "llma:test:usage:catalog:v3:event:evt-1".to_string()
        );
        assert_eq!(
            cache.usage_catalog_filter_options_key("start:-:end:-:key:-:provider:-:filters:-"),
            "llma:test:usage:catalog:v3:filter-options:start:-:end:-:key:-:provider:-:filters:-"
                .to_string()
        );
        assert_eq!(cache.runtime_config_key(), "llma:test:runtime:config:v15".to_string());
    }

    #[test]
    fn token_dirty_member_is_unique_per_account_name() {
        assert_eq!(
            super::token_dirty_member("kiro", "acct-1"),
            super::token_dirty_member("kiro", "acct-1")
        );
        assert_ne!(
            super::token_dirty_member("kiro", "acct-1"),
            super::token_dirty_member("kiro", "acct-2")
        );
        assert_eq!(super::parse_token_dirty_member("kiro:acct-1"), Some(("kiro", "acct-1")));
        assert_eq!(
            super::parse_token_dirty_member("kiro:user:with:colons"),
            Some(("kiro", "user:with:colons"))
        );
        assert_eq!(super::token_dirty_trim_stop_rank(362, 4096), None);
        assert_eq!(super::token_dirty_trim_stop_rank(4096, 4096), None);
        assert_eq!(super::token_dirty_trim_stop_rank(4097, 4096), Some(0));
        assert_eq!(super::token_dirty_trim_stop_rank(5000, 4096), Some(903));
    }
}
