//! Catch-up/auth source used by the background actor. Request-path reads never
//! call this trait. PostgreSQL is the authoritative routing snapshot; Valkey
//! is limited to generation signals and incremental auth-token dirties.

use anyhow::Result;

use super::replica::{DispatchReplica, TokenPlane};

/// One-account auth row loaded from Postgres before OAuth.
#[derive(Clone, PartialEq, Eq)]
pub struct AccountAuthRow {
    /// Provider (`kiro`).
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
    /// Kiro profile ARN.
    pub profile_arn: Option<String>,
    /// Kiro user id.
    pub user_id: Option<String>,
}

/// Postgres (or test) loader for background hydrate and expired-token GET.
pub trait DispatchSource: Send + Sync {
    /// Load a full replica from durable storage.
    fn load_replica(&self) -> impl std::future::Future<Output = Result<DispatchReplica>> + Send;
    /// Shared Valkey Kiro generation. `None` means Valkey is not
    /// configured, so periodic durable snapshots must not be skipped.
    fn current_generation(&self) -> impl std::future::Future<Output = Result<Option<i64>>> + Send;
    /// Reload one account's auth JSON after an OAuth refresh path requests it.
    fn load_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> impl std::future::Future<Output = Result<Option<AccountAuthRow>>> + Send;
    /// Incremental token rows with `updated_at_ms >= since_ms`.
    ///
    /// Uses the Valkey dirty ZSET (one member per account name) as a bounded
    /// change index, then point-loads those durable rows. Without Valkey, the
    /// timestamp query is inclusive for same-millisecond safety.
    fn load_token_delta(
        &self,
        since_ms: i64,
    ) -> impl std::future::Future<Output = Result<TokenPlane>> + Send;
    /// Full token plane used by the 15-minute scan.
    fn load_token_plane(&self) -> impl std::future::Future<Output = Result<TokenPlane>> + Send;
    /// Seed request-path Valkey entries from an authoritative Postgres
    /// snapshot. Never increments routing generation.
    fn mirror_replica(
        &self,
        replica: &DispatchReplica,
        generation: i64,
    ) -> impl std::future::Future<Output = Result<()>> + Send;
}

// The process-wide cache can be backed by different repositories across
// restarts. Erase only the optional single-account reload at that boundary.
type Reload<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Option<AccountAuthRow>>> + Send + 'a>,
>;
pub(super) trait AccountLoader: Send + Sync {
    fn reload<'a>(&'a self, provider: &'a str, account: &'a str) -> Reload<'a>;
}
impl<S: DispatchSource> AccountLoader for S {
    fn reload<'a>(&'a self, provider: &'a str, account: &'a str) -> Reload<'a> {
        Box::pin(self.load_account_auth(provider, account))
    }
}
