//! Catch-up/auth source used by the background actor. Request-path reads never
//! call this trait. PostgreSQL is the authoritative routing snapshot; Valkey
//! is limited to generation signals and incremental auth-token dirties.

use anyhow::Result;
use async_trait::async_trait;

use super::replica::{DispatchReplica, TokenPlane};

/// One-account auth row loaded from Postgres before OAuth.
#[derive(Clone, PartialEq, Eq)]
pub struct AccountAuthRow {
    /// Provider (`kiro` / `codex`).
    pub provider: String,
    /// Account name.
    pub account_name: String,
    /// Auth JSON.
    pub auth_json: String,
    /// Postgres `updated_at_ms`.
    pub updated_at_ms: i64,
    /// Account status.
    pub status: String,
    /// Last error.
    pub last_error: Option<String>,
    /// Last refresh timestamp.
    pub last_refresh_at_ms: Option<i64>,
    /// Kiro profile ARN / Codex unused.
    pub profile_arn: Option<String>,
    /// Kiro user id.
    pub user_id: Option<String>,
    /// Codex account id.
    pub account_id: Option<String>,
}

/// Postgres (or test) loader for background hydrate and expired-token GET.
#[async_trait]
pub trait DispatchSource: Send + Sync {
    /// Load a full replica from durable storage.
    async fn load_replica(&self) -> Result<DispatchReplica>;
    /// Shared Valkey generations `(kiro, codex)`. `None` means Valkey is not
    /// configured, so periodic durable snapshots must not be skipped.
    async fn current_generations(&self) -> Result<Option<(i64, i64)>>;
    /// Reload one account's auth JSON after an OAuth refresh path requests it.
    async fn load_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> Result<Option<AccountAuthRow>>;
    /// Incremental token rows with `updated_at_ms >= since_ms`.
    ///
    /// Uses the Valkey dirty ZSET (one member per account name) as a bounded
    /// change index, then point-loads those durable rows. Without Valkey, the
    /// timestamp query is inclusive for same-millisecond safety.
    async fn load_token_delta(&self, since_ms: i64) -> Result<TokenPlane>;
    /// Full token plane used by the 15-minute scan.
    async fn load_token_plane(&self) -> Result<TokenPlane>;
    /// Seed request-path Valkey entries from an authoritative Postgres
    /// snapshot. Never increments routing generations.
    async fn mirror_replica(
        &self,
        replica: &DispatchReplica,
        generations: (i64, i64),
    ) -> Result<()>;
}

/// Source that panics if the request path ever hydrates.
#[derive(Debug, Default)]
pub struct PanicSource;

#[async_trait]
impl DispatchSource for PanicSource {
    async fn load_replica(&self) -> Result<DispatchReplica> {
        panic!("local dispatch request path must not call DispatchSource::load_replica");
    }

    async fn current_generations(&self) -> Result<Option<(i64, i64)>> {
        panic!("local dispatch request path must not call DispatchSource::current_generations");
    }

    async fn load_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> Result<Option<AccountAuthRow>> {
        panic!(
            "local dispatch request path must not call DispatchSource::load_account_auth \
             ({provider}/{account})"
        );
    }

    async fn load_token_delta(&self, since_ms: i64) -> Result<TokenPlane> {
        panic!(
            "local dispatch request path must not call DispatchSource::load_token_delta \
             ({since_ms})"
        );
    }

    async fn load_token_plane(&self) -> Result<TokenPlane> {
        panic!("local dispatch request path must not call DispatchSource::load_token_plane");
    }

    async fn mirror_replica(
        &self,
        _replica: &DispatchReplica,
        _generations: (i64, i64),
    ) -> Result<()> {
        panic!("local dispatch request path must not call DispatchSource::mirror_replica");
    }
}
