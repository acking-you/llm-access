//! Managed account administration and request-route projections.

use serde::{Deserialize, Serialize};

use super::ProviderProxyConfig;
use crate::provider::RouteStrategy;

/// Default per-account Cursor request-start limit.
pub const DEFAULT_CURSOR_REQUEST_RPM_LIMIT: u64 = 30;

/// Default remaining percentage below which an enabled Grok reset may run.
pub const fn default_grok_auto_reset_threshold_percent() -> u64 {
    3
}

/// Provider-specific transport served by a managed data plane.
///
/// Keys, groups, account policy, proxies, and usage all use the shared
/// control-plane policy. This discriminator is deliberately kept
/// on the account so the Cursor and Grok adapters can retain independent
/// credential, selection, and request behavior.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum ManagedAccountProvider {
    /// Cursor AgentService/Run.
    #[default]
    Cursor,
    /// xAI Grok CLI proxy.
    Grok,
    /// Grok Bot InferenceService, authenticated by a Cursor OAuth session.
    GrokBot,
    /// Google Antigravity Cloud Code / Gemini transport.
    Antigravity,
    /// OpenCode Console inference API.
    Opencode,
}

impl ManagedAccountProvider {
    /// Stable Postgres/API representation.
    pub const fn as_storage_str(self) -> &'static str {
        match self {
            Self::Cursor => "cursor",
            Self::Grok => "grok",
            Self::GrokBot => "grok_bot",
            Self::Antigravity => "antigravity",
            Self::Opencode => "opencode",
        }
    }

    /// Parse a Postgres/API representation.
    pub fn from_storage_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "cursor" => Some(Self::Cursor),
            "grok" => Some(Self::Grok),
            "grok_bot" => Some(Self::GrokBot),
            "antigravity" => Some(Self::Antigravity),
            "opencode" => Some(Self::Opencode),
            _ => None,
        }
    }
}

/// Administrative view of a managed OAuth account.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagedAccount {
    /// Stable account name used by keys and groups.
    pub name: String,
    /// Provider-specific transport that consumes this credential.
    pub upstream_provider: ManagedAccountProvider,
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
    /// Automatically redeem a Grok reset token below the remaining allowance
    /// threshold.
    #[serde(default)]
    pub auto_reset_rate_limit_enabled: bool,
    /// Remaining allowance trigger, an integer percentage from 1 through 100.
    #[serde(default = "default_grok_auto_reset_threshold_percent")]
    pub auto_reset_rate_limit_threshold_percent: u64,
    /// Shared proxy selection mode: `inherit`, `none`, or `fixed`.
    pub proxy_mode: String,
    /// Shared proxy configuration id when `proxy_mode = fixed`.
    pub proxy_config_id: Option<String>,
    /// Latest account/runtime error.
    pub last_error: Option<String>,
    /// Last successful upstream identity, quota, model, and billed-cost
    /// snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_snapshot: Option<ManagedAccountSnapshot>,
    /// Timestamp of the last successful upstream snapshot refresh.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_snapshot_at_ms: Option<i64>,
    /// Latest upstream snapshot refresh error, without discarding last-good
    /// data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_snapshot_error: Option<String>,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Identity reported by the selected managed account.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManagedAccountIdentity {
    /// Login email returned by the upstream identity endpoint.
    pub email: Option<String>,
    /// Stable upstream user identifier.
    pub user_id: Option<String>,
    /// Optional upstream first name.
    pub first_name: Option<String>,
    /// Optional upstream last name.
    pub last_name: Option<String>,
    /// Subscription tier reported by the upstream.
    pub subscription_tier: Option<String>,
}

/// One model exposed to the selected upstream account.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagedAccountModel {
    /// Exact model id accepted by the upstream request API.
    pub model_id: String,
    /// Optional alternate id rendered by the upstream client.
    pub display_model_id: Option<String>,
    /// Human-readable model name.
    pub display_name: Option<String>,
    /// Whether the catalog entry represents a max-context variant.
    pub max_mode: Option<bool>,
    /// Additional model aliases advertised by the upstream.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    /// Provider-advertised context window when available.
    pub context_window: Option<u64>,
    /// Provider-advertised output-token limit when available.
    pub max_completion_tokens: Option<u64>,
    /// Provider-reported model allowance, absent when the upstream omits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<ManagedAccountModelQuota>,
}

/// A model's upstream allowance; independent model pools must not be summed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagedAccountModelQuota {
    /// Remaining share in [0, 1]. Missing is unknown, not an exhausted
    /// allowance.
    pub remaining_fraction: Option<f64>,
    /// Upstream RFC 3339 reset timestamp, when provided.
    pub reset_at: Option<String>,
}

/// Subscription metadata reported by Cursor's current Dashboard API.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManagedAccountPlan {
    /// Provider plan name.
    pub name: Option<String>,
    /// Provider-formatted subscription price label.
    pub price_label: Option<String>,
    /// Included usage amount in USD cents when provided.
    pub included_amount_cents: Option<i64>,
    /// Billing-cycle start timestamp in Unix milliseconds.
    pub billing_cycle_start_ms: Option<i64>,
    /// Billing-cycle end timestamp in Unix milliseconds.
    pub billing_cycle_end_ms: Option<i64>,
}

/// Provider-reported allowance state for the current billing period.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ManagedAccountUsage {
    /// Cursor included-usage percentage across all named/Auto buckets.
    pub total_percent_used: Option<f64>,
    /// Grok Bot's advisory availability flag, not an inference entitlement
    /// check.
    pub has_available_usage: Option<bool>,
    /// Whether Grok Bot grants a nonzero included allowance.
    pub has_non_zero_included_limit: Option<bool>,
    /// Pooled enterprise usage must not be presented as an individual
    /// percentage.
    pub uses_pooled_enterprise_allowance: Option<bool>,
    /// Provider-reported on-demand setting; eligibility alone is not
    /// enablement.
    pub on_demand_enabled: Option<bool>,
    /// Cursor Auto bucket usage percentage.
    pub auto_percent_used: Option<f64>,
    /// Cursor named/API bucket usage percentage.
    pub api_percent_used: Option<f64>,
    /// Grok included-credit usage percentage.
    pub credit_usage_percent: Option<f64>,
    /// Grok usage-period proto enum name, for example
    /// `USAGE_PERIOD_TYPE_WEEKLY`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_type: Option<String>,
    /// Cursor provider-calculated cost over the represented billing window.
    pub total_cost_cents: Option<f64>,
    /// Grok legacy included-credit limit in USD cents.
    pub included_limit_cents: Option<i64>,
    /// Grok legacy included credits consumed in USD cents.
    pub included_used_cents: Option<i64>,
    /// Grok on-demand cap in USD cents.
    pub on_demand_cap_cents: Option<i64>,
    /// Grok on-demand usage in USD cents.
    pub on_demand_used_cents: Option<i64>,
    /// Grok prepaid balance in USD cents.
    pub prepaid_balance_cents: Option<i64>,
    /// Provider-formatted billing-period start.
    pub period_start: Option<String>,
    /// Provider-formatted billing-period end.
    pub period_end: Option<String>,
}

/// Provider-billed Cursor usage for one exact model id.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagedModelBilledUsage {
    /// Exact provider model intent.
    pub model: String,
    /// Non-cached input tokens billed in this period.
    pub input_tokens: u64,
    /// Output tokens billed in this period.
    pub output_tokens: u64,
    /// Prompt-cache write tokens billed in this period.
    pub cache_write_tokens: u64,
    /// Prompt-cache read tokens billed in this period.
    pub cache_read_tokens: u64,
    /// Actual charge returned by Cursor, not a locally guessed token price.
    pub total_cost_cents: f64,
}

/// Last-good upstream account snapshot cached in the shared control plane.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManagedAccountSnapshot {
    /// Fresh Grok reset-token inventory; absent for other providers or failed
    /// queries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_credits: Option<super::GrokResetCredits>,
    /// Provider-reported account identity.
    pub identity: ManagedAccountIdentity,
    /// Provider-reported subscription plan.
    pub plan: Option<ManagedAccountPlan>,
    /// Provider-reported allowance and billing state.
    pub usage: Option<ManagedAccountUsage>,
    /// Exact model catalog available to this account.
    #[serde(default)]
    pub models: Vec<ManagedAccountModel>,
    /// Provider-billed model totals for the represented period.
    #[serde(default)]
    pub model_billed_usage: Vec<ManagedModelBilledUsage>,
    /// Provider field used for all cost values in this snapshot.
    pub cost_source: Option<String>,
    /// Optional non-fatal failures for secondary upstream data sources.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// New managed Cursor account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewManagedAccount {
    /// Stable account name used by keys and groups.
    pub name: String,
    /// Provider-specific transport that consumes this credential.
    pub upstream_provider: ManagedAccountProvider,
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
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ManagedAccountPatch {
    /// Update automatic Grok reset opt-in.
    pub auto_reset_rate_limit_enabled: Option<bool>,
    /// Update the remaining allowance trigger percentage.
    pub auto_reset_rate_limit_threshold_percent: Option<u64>,
    /// Optional compare-and-swap guard for provider refresh and snapshot
    /// writes.
    pub expected_auth_json: Option<String>,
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
    /// Replacement last-good upstream snapshot.
    pub upstream_snapshot: Option<Option<ManagedAccountSnapshot>>,
    /// Replacement successful upstream snapshot refresh timestamp.
    pub upstream_snapshot_at_ms: Option<Option<i64>>,
    /// Replacement upstream snapshot refresh error.
    pub upstream_snapshot_error: Option<Option<String>>,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Secret account material used only by an authenticated administrative
/// upstream refresh. It is never serialized into an admin HTTP response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAccountCredential {
    /// Stable managed-account name.
    pub name: String,
    /// Provider adapter that owns this credential.
    pub upstream_provider: ManagedAccountProvider,
    /// Secret provider credential JSON.
    pub auth_json: String,
    /// Resolved request proxy, if configured.
    pub proxy: Option<ProviderProxyConfig>,
}

/// Cursor credential and policies resolved for one authenticated request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedAccountRoute {
    /// Selected account name.
    pub account_name: String,
    /// Provider-specific transport that consumes this credential.
    pub upstream_provider: ManagedAccountProvider,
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

/// Provider scope enforced by managed-account persistence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountScope {
    /// Internal control-plane access to all managed providers.
    All,
    /// Cursor, Grok, and Grok Bot account namespace.
    Cursor,
    /// Google Antigravity account namespace.
    Antigravity,
    /// OpenCode Console account namespace.
    Opencode,
}

impl AccountScope {
    /// Key/group and usage provider owned by this data plane.
    pub const fn provider_type(self) -> crate::provider::ProviderType {
        match self {
            Self::All | Self::Cursor => crate::provider::ProviderType::Cursor,
            Self::Antigravity => crate::provider::ProviderType::Antigravity,
            Self::Opencode => crate::provider::ProviderType::Opencode,
        }
    }

    /// Providers that may be queried and mutated by this data plane.
    pub const fn allowed_upstreams(self) -> &'static [crate::store::ManagedAccountProvider] {
        use crate::store::ManagedAccountProvider;
        match self {
            Self::All => &[
                ManagedAccountProvider::Cursor,
                ManagedAccountProvider::Grok,
                ManagedAccountProvider::GrokBot,
                ManagedAccountProvider::Antigravity,
                ManagedAccountProvider::Opencode,
            ],
            Self::Cursor => &[
                ManagedAccountProvider::Cursor,
                ManagedAccountProvider::Grok,
                ManagedAccountProvider::GrokBot,
            ],
            Self::Antigravity => &[ManagedAccountProvider::Antigravity],
            Self::Opencode => &[ManagedAccountProvider::Opencode],
        }
    }

    /// Test whether a persisted account belongs to this gateway namespace.
    pub const fn allows(self, upstream: crate::store::ManagedAccountProvider) -> bool {
        match self {
            Self::All => true,
            Self::Cursor => matches!(
                upstream,
                crate::store::ManagedAccountProvider::Cursor
                    | crate::store::ManagedAccountProvider::Grok
                    | crate::store::ManagedAccountProvider::GrokBot
            ),
            Self::Antigravity => {
                matches!(upstream, crate::store::ManagedAccountProvider::Antigravity)
            },
            Self::Opencode => matches!(upstream, crate::store::ManagedAccountProvider::Opencode),
        }
    }

    /// Return the persisted upstream discriminator for this scope.
    pub const fn upstream(self) -> crate::store::ManagedAccountProvider {
        match self {
            Self::All | Self::Cursor => crate::store::ManagedAccountProvider::Cursor,
            Self::Antigravity => crate::store::ManagedAccountProvider::Antigravity,
            Self::Opencode => crate::store::ManagedAccountProvider::Opencode,
        }
    }
}

#[cfg(test)]
mod managed_account_scope_tests {
    use super::AccountScope;
    use crate::store::ManagedAccountProvider;

    #[test]
    fn scopes_map_to_disjoint_upstreams() {
        assert_eq!(AccountScope::Cursor.upstream(), ManagedAccountProvider::Cursor);
        assert_eq!(AccountScope::Antigravity.upstream(), ManagedAccountProvider::Antigravity);
        assert!(AccountScope::Cursor.allows(ManagedAccountProvider::Grok));
        assert!(AccountScope::Cursor.allows(ManagedAccountProvider::GrokBot));
        assert!(!AccountScope::Cursor.allows(ManagedAccountProvider::Antigravity));
        assert!(!AccountScope::Antigravity.allows(ManagedAccountProvider::Cursor));
        assert_ne!(AccountScope::Cursor.upstream(), AccountScope::Antigravity.upstream());
    }
}
