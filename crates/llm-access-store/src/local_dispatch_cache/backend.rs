//! Hydrate/auth source used by the background actor. Request-path reads never
//! call this trait.

use anyhow::Result;
use async_trait::async_trait;

use super::replica::DispatchReplica;

/// One-account auth row loaded from Postgres before OAuth.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// Load one account's auth JSON. Used only from `ensure_context_for_route`.
    async fn load_account_auth(
        &self,
        provider: &str,
        account: &str,
    ) -> Result<Option<AccountAuthRow>>;
}

/// Source that panics if the request path ever hydrates.
#[derive(Debug, Default)]
pub struct PanicSource;

#[async_trait]
impl DispatchSource for PanicSource {
    async fn load_replica(&self) -> Result<DispatchReplica> {
        panic!("local dispatch request path must not call DispatchSource::load_replica");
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
}
