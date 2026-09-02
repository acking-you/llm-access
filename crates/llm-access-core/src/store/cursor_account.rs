//! Cursor account administration and request-route projections.

use serde::{Deserialize, Serialize};

use super::ProviderProxyConfig;
use crate::provider::RouteStrategy;

/// Default per-account Cursor request-start limit.
pub const DEFAULT_CURSOR_REQUEST_RPM_LIMIT: u64 = 30;

/// Provider-specific transport served by the Cursor gateway.
///
/// Keys, groups, account policy, proxies, and usage all use the shared
/// `cursor` control-plane provider. This discriminator is deliberately kept
/// on the account so the Cursor and Grok adapters can retain independent
/// credential, selection, and request behavior.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum CursorUpstream {
    /// Cursor AgentService/Run.
    #[default]
    Cursor,
    /// xAI Grok CLI proxy.
    Grok,
}

impl CursorUpstream {
    /// Stable Postgres/API representation.
    pub const fn as_storage_str(self) -> &'static str {
        match self {
            Self::Cursor => "cursor",
            Self::Grok => "grok",
        }
    }

    /// Parse a Postgres/API representation.
    pub fn from_storage_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "cursor" => Some(Self::Cursor),
            "grok" => Some(Self::Grok),
            _ => None,
        }
    }
}

/// Admin-facing Cursor OAuth account.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminCursorAccount {
    /// Stable account name used by keys and groups.
    pub name: String,
    /// Provider-specific transport that consumes this credential.
    pub upstream_provider: CursorUpstream,
    /// Optional operator-facing label.
    pub label: Option<String>,
    /// Upstream email when known.
    pub email: Option<String>,
    /// Upstream user id when known.
    pub user_id: Option<String>,
    /// Account state: `active`, `disabled`, or `unavailable`.
    pub status: String,
    /// Import source for diagnostics.
    pub source: String,
    /// Whether an access token is present without exposing it in list views.
    pub has_access_token: bool,
    /// Optional account concurrency limit.
    pub request_max_concurrency: Option<u64>,
    /// Optional minimum interval between starts.
    pub request_min_start_interval_ms: Option<u64>,
    /// Rolling request starts allowed per minute.
    pub request_rpm_limit: u64,
    /// Shared proxy selection mode: `inherit`, `none`, or `fixed`.
    pub proxy_mode: String,
    /// Shared proxy configuration id when `proxy_mode = fixed`.
    pub proxy_config_id: Option<String>,
    /// Latest account/runtime error.
    pub last_error: Option<String>,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// New managed Cursor account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewAdminCursorAccount {
    /// Stable account name used by keys and groups.
    pub name: String,
    /// Provider-specific transport that consumes this credential.
    pub upstream_provider: CursorUpstream,
    /// Optional operator-facing label.
    pub label: Option<String>,
    /// Upstream email when known.
    pub email: Option<String>,
    /// Upstream user id when known.
    pub user_id: Option<String>,
    /// Import source for diagnostics.
    pub source: String,
    /// Cursor credential JSON.
    pub auth_json: String,
    /// Optional account concurrency limit.
    pub request_max_concurrency: Option<u64>,
    /// Optional minimum interval between starts.
    pub request_min_start_interval_ms: Option<u64>,
    /// Rolling request starts allowed per minute.
    pub request_rpm_limit: u64,
    /// Shared proxy selection mode: `inherit`, `none`, or `fixed`.
    pub proxy_mode: String,
    /// Shared proxy configuration id when `proxy_mode = fixed`.
    pub proxy_config_id: Option<String>,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
}

/// Mutable Cursor account policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdminCursorAccountPatch {
    /// Replacement label.
    pub label: Option<Option<String>>,
    /// Replacement email.
    pub email: Option<Option<String>>,
    /// Replacement user id.
    pub user_id: Option<Option<String>>,
    /// Replacement status.
    pub status: Option<String>,
    /// Replacement credential JSON.
    pub auth_json: Option<String>,
    /// Replacement account concurrency limit.
    pub request_max_concurrency: Option<Option<u64>>,
    /// Replacement minimum start interval.
    pub request_min_start_interval_ms: Option<Option<u64>>,
    /// Replacement RPM limit.
    pub request_rpm_limit: Option<u64>,
    /// Replacement shared proxy selection mode.
    pub proxy_mode: Option<String>,
    /// Replacement shared proxy binding.
    pub proxy_config_id: Option<Option<String>>,
    /// Replacement latest error.
    pub last_error: Option<Option<String>>,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Cursor credential and policies resolved for one authenticated request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCursorRoute {
    /// Selected account name.
    pub account_name: String,
    /// Provider-specific transport that consumes this credential.
    pub upstream_provider: CursorUpstream,
    /// Account group id captured at request time.
    pub account_group_id_at_event: Option<String>,
    /// Key route strategy captured at request time.
    pub route_strategy_at_event: RouteStrategy,
    /// Persisted Cursor credential JSON.
    pub auth_json: String,
    /// Whether keyword moderation applies to this key route.
    pub moderation_enabled: bool,
    /// Key-level concurrency cap.
    pub request_max_concurrency: Option<u64>,
    /// Key-level request pacing interval.
    pub request_min_start_interval_ms: Option<u64>,
    /// Account-level concurrency cap.
    pub account_request_max_concurrency: Option<u64>,
    /// Account-level request pacing interval.
    pub account_request_min_start_interval_ms: Option<u64>,
    /// Account-level rolling starts per minute.
    pub account_request_rpm_limit: u64,
    /// Resolved request proxy.
    pub proxy: Option<ProviderProxyConfig>,
}
