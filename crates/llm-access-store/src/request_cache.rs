//! Typed control-plane payloads. Valkey wire keys and TTLs live in
//! llm-access-valkey.
use std::collections::BTreeMap;

use llm_access_core::store::{
    AdminKiroBalanceView, AdminKiroCacheView, AdminProxyBinding, AdminProxyConfig,
    ProviderProxyConfig, DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS,
    DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS, DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
    DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
};
pub(crate) use llm_access_valkey::RequestCache;
pub use llm_access_valkey::{RequestCacheConfig, RequestCacheConnection};
use serde::{Deserialize, Serialize};

use crate::records::RuntimeConfigRecord;

const fn default_true() -> bool {
    true
}

const fn default_kiro_context_usage_min_request_tokens() -> u64 {
    DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS
}

const fn default_kiro_compact_trigger_tokens() -> u64 {
    DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS
}

const fn default_kiro_upstream_headers_timeout_ms() -> u64 {
    DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS
}

const fn default_kiro_stream_idle_timeout_ms() -> u64 {
    DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS
}

fn default_kiro_pool_strategy() -> String {
    llm_access_core::store::default_kiro_pool_strategy()
}

fn default_anthropic_upstream_pool_mode() -> String {
    llm_access_core::store::default_anthropic_upstream_pool_mode()
}

fn default_kiro_policy_fallback_model() -> String {
    llm_access_core::store::default_kiro_policy_fallback_model()
}


#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedAuthenticatedKey {
    /// Per-key concurrency cap, independent of account selection.
    #[serde(default)]
    pub request_max_concurrency: Option<u64>,
    /// Per-key pacing interval, independent of account selection.
    #[serde(default)]
    pub request_min_start_interval_ms: Option<u64>,
    pub key_id: String,
    pub key_name: String,
    pub provider_type: String,
    pub protocol_family: String,
    pub status: String,
    pub quota_billable_limit: i64,
    pub billable_tokens_used: i64,
    #[serde(default)]
    pub full_request_logging_enabled: bool,
    #[serde(default)]
    pub kiro_thinking_guard_enabled: bool,
    /// Enable deterministic native Kiro request budget compaction.
    #[serde(default)]
    pub kiro_context_compaction_enabled: bool,
    /// Return synthetic approvals for Claude Code safeguard and legacy
    /// classifier requests.
    #[serde(default)]
    pub kiro_claude_auto_approve_enabled: bool,
    /// Prune older images across the complete Kiro request when enabled.
    #[serde(default)]
    pub kiro_image_pruning_enabled: bool,
    /// Prefer low live load after Kiro session/cache affinity.
    #[serde(default = "default_true")]
    pub kiro_low_load_routing_enabled: bool,
    #[serde(default)]
    pub moderation_fallback_enabled: bool,
    /// Managed pool and custom service routes for a Kiro key.
    #[serde(default)]
    pub fallback: llm_access_core::store::FallbackConfig,
    /// Managed-provider cache estimate in basis points; only fills missing
    /// upstream cache usage.
    #[serde(default = "llm_access_core::store::default_managed_cache_hit_rate_bps")]
    pub cursor_cache_hit_rate_bps: u16,
    /// Selected reasoning effort; Each provider applies it according to
    /// `reasoning_mode`.
    #[serde(default)]
    pub reasoning_effort: llm_access_core::store::KeyReasoningEffort,
    /// How requests use the selected reasoning effort.
    #[serde(default)]
    pub reasoning_mode: llm_access_core::store::KeyReasoningMode,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedAuthLookup {
    pub key: Option<CachedAuthenticatedKey>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedRuntimeConfigLookup {
    pub record: Option<RuntimeConfigRecord>,
}


#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedProxyConfigsLookup {
    #[serde(default)]
    pub generation: i64,
    pub configs: Vec<AdminProxyConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedProxyBindingLookup {
    #[serde(default)]
    pub generation: i64,
    pub binding: AdminProxyBinding,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedUsageProxyAttributionView {
    pub provider_type: String,
    pub account_name: String,
    pub proxy_source: String,
    pub proxy_config_id: Option<String>,
    pub proxy_config_name: Option<String>,
    pub proxy_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedUsageProxyAttributionLookup {
    #[serde(default)]
    pub generation: i64,
    pub attribution: Option<CachedUsageProxyAttributionView>,
}


#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedKiroRequestSnapshot {
    pub key: CachedAuthenticatedKey,
    pub generation: i64,
    /// Durable key-row clock; required for monotonic lazy-fill merge.
    #[serde(default)]
    pub key_updated_at_ms: i64,
    pub route_strategy: String,
    pub account_group_id_at_event: Option<String>,
    pub selected_account_names: Vec<String>,
    /// Defaulted so Valkey payloads written before pool routing still decode.
    #[serde(default = "default_kiro_pool_strategy")]
    pub preferred_pool_strategy: String,
    /// Defaulted so Valkey payloads written before direct Anthropic routing
    /// still decode and keep old Kiro behavior.
    #[serde(default = "default_anthropic_upstream_pool_mode")]
    pub anthropic_upstream_pool_mode: String,
    /// Exact request-model to preferred account names. Defaulted so older
    /// Valkey payloads keep legacy affinity/ordering behavior.
    #[serde(default)]
    pub model_group_preferred_account_names: BTreeMap<String, Vec<String>>,
    /// Source model-to-group mapping used by the local replica to update
    /// resolved preferences after an account-group mutation.
    #[serde(default)]
    pub model_group_preference_group_ids: BTreeMap<String, String>,
    /// Exact request-model to preferred direct-channel names. Defaulted so
    /// older Valkey payloads keep legacy direct-channel ordering behavior.
    #[serde(default)]
    pub model_channel_preferences: BTreeMap<String, String>,
    pub request_max_concurrency: Option<u64>,
    pub request_min_start_interval_ms: Option<u64>,
    #[serde(default = "default_true")]
    pub moderation_enabled: bool,
    pub request_validation_enabled: bool,
    pub cache_estimation_enabled: bool,
    pub zero_cache_debug_enabled: bool,
    pub full_request_logging_enabled: bool,
    #[serde(default)]
    pub policy_fallback_enabled: bool,
    #[serde(default = "default_kiro_policy_fallback_model")]
    pub policy_fallback_model: String,
    #[serde(default)]
    pub remote_media_resolution_enabled: bool,
    #[serde(default = "default_true")]
    pub latency_routing_enabled: bool,
    #[serde(default)]
    pub thinking_guard_enabled: bool,
    pub model_name_map_json: String,
    pub cache_kmodels_json: String,
    pub cache_policy_json: String,
    #[serde(default)]
    pub cache_policy_override_json: Option<String>,
    #[serde(default = "default_kiro_context_usage_min_request_tokens")]
    pub context_usage_min_request_tokens: u64,
    #[serde(default = "default_kiro_compact_trigger_tokens")]
    pub compact_trigger_tokens: u64,
    #[serde(default = "default_kiro_upstream_headers_timeout_ms")]
    pub upstream_headers_timeout_ms: u64,
    #[serde(default = "default_kiro_stream_idle_timeout_ms")]
    pub stream_idle_timeout_ms: u64,
    #[serde(default = "llm_access_core::store::default_kiro_rate_limit_cooldown_seconds")]
    pub rate_limit_cooldown_seconds: u64,
    pub prefix_cache_mode: String,
    pub prefix_cache_max_tokens: u64,
    pub prefix_cache_entry_ttl_seconds: u64,
    pub conversation_anchor_max_entries: u64,
    pub conversation_anchor_ttl_seconds: u64,
    pub billable_model_multipliers_json: String,
    #[serde(default)]
    pub billable_model_multipliers_override_json: Option<String>,
    pub status_refresh_interval_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedProxyConfig {
    pub proxy_url: String,
    pub proxy_username: Option<String>,
    pub proxy_password: Option<String>,
}

impl From<ProviderProxyConfig> for CachedProxyConfig {
    fn from(value: ProviderProxyConfig) -> Self {
        Self {
            proxy_url: value.proxy_url,
            proxy_username: value.proxy_username,
            proxy_password: value.proxy_password,
        }
    }
}

impl From<CachedProxyConfig> for ProviderProxyConfig {
    fn from(value: CachedProxyConfig) -> Self {
        Self {
            proxy_url: value.proxy_url,
            proxy_username: value.proxy_username,
            proxy_password: value.proxy_password,
        }
    }
}



#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct CachedKiroAccountView {
    #[serde(default)]
    pub generation: i64,
    pub account_name: String,
    pub profile_arn: Option<String>,
    pub user_id: Option<String>,
    pub status: String,
    pub request_max_concurrency: Option<u64>,
    #[serde(default = "default_kiro_channel_rpm_limit")]
    pub request_rpm_limit: u64,
    pub request_min_start_interval_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Fail-closed routing error, separate from provider auth/refresh errors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_error: Option<String>,
    pub disabled: bool,
    pub minimum_remaining_credits_before_block: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manual_usage_limit: Option<f64>,
    /// Defaulted so Valkey payloads written before pool routing still decode.
    #[serde(default = "default_kiro_pool_strategy")]
    pub pool_strategy: String,
    pub api_region: String,
    pub proxy: Option<CachedProxyConfig>,
    pub routing_identity: String,
    pub cached_balance: Option<AdminKiroBalanceView>,
    pub cached_cache: Option<AdminKiroCacheView>,
}


const fn default_kiro_channel_rpm_limit() -> u64 {
    llm_access_core::store::DEFAULT_KIRO_CHANNEL_RPM_LIMIT
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedAccountAuth {
    pub auth_json: String,
    /// Postgres `updated_at_ms`. Defaulted so Valkey payloads written before
    /// write-through still decode.
    #[serde(default)]
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct CachedKiroInventoryTarget {
    pub name: String,
    pub disabled: bool,
    pub refresh_interval_seconds: u64,
    pub last_success_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct CachedKiroInventory {
    #[serde(default)]
    pub generation: i64,
    pub targets: Vec<CachedKiroInventoryTarget>,
}






#[cfg(test)]
mod tests {
    #[test]
    fn cached_authenticated_key_round_trips_as_json() {
        let payload = super::CachedAuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: "key-1".to_string(),
            key_name: "demo".to_string(),
            provider_type: "kiro".to_string(),
            protocol_family: "anthropic".to_string(),
            status: "active".to_string(),
            quota_billable_limit: 1234,
            billable_tokens_used: 321,
            moderation_fallback_enabled: false,
            fallback: llm_access_core::store::FallbackConfig {
                review_kiro_key_id: Some("kiro-key-review".into()),
                ..Default::default()
            },
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            full_request_logging_enabled: true,
            kiro_thinking_guard_enabled: false,
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
        };

        let json = serde_json::to_string(&payload).expect("serialize auth payload");
        let decoded: super::CachedAuthenticatedKey =
            serde_json::from_str(&json).expect("deserialize auth payload");

        assert_eq!(decoded, payload);
    }

    #[test]
    fn cached_authenticated_key_defaults_full_request_logging_to_disabled() {
        let decoded: super::CachedAuthenticatedKey = serde_json::from_value(serde_json::json!({
            "key_id": "key-1",
            "key_name": "legacy",
            "provider_type": "kiro",
            "protocol_family": "anthropic",
            "status": "active",
            "quota_billable_limit": 1234,
            "billable_tokens_used": 321,
        }))
        .expect("deserialize legacy auth payload");

        assert!(!decoded.full_request_logging_enabled);
        assert!(!decoded.kiro_context_compaction_enabled);
        assert!(!decoded.kiro_claude_auto_approve_enabled);
        assert!(!decoded.kiro_image_pruning_enabled);
        assert!(decoded.kiro_low_load_routing_enabled);
    }

    #[test]
    fn cached_runtime_config_lookup_round_trips_as_json() {
        let record = crate::records::RuntimeConfigRecord {
            kiro_review_key_id: Some("review-key".to_string()),
            ..Default::default()
        };
        let payload = super::CachedRuntimeConfigLookup {
            record: Some(record),
        };

        let json = serde_json::to_string(&payload).expect("serialize runtime config payload");
        let decoded: super::CachedRuntimeConfigLookup =
            serde_json::from_str(&json).expect("deserialize runtime config payload");

        assert_eq!(decoded, payload);
        let record = decoded.record.expect("runtime config record");
        assert_eq!(record.kiro_review_key_id.as_deref(), Some("review-key"));
    }

#[test]
    fn cached_account_auth_defaults_legacy_updated_at_ms() {
        let decoded: super::CachedAccountAuth = serde_json::from_value(serde_json::json!({
            "auth_json": "{\"accessToken\":\"x\"}"
        }))
        .expect("decode legacy auth");
        assert_eq!(decoded.updated_at_ms, 0);
        assert_eq!(decoded.auth_json, "{\"accessToken\":\"x\"}");
    }
}
