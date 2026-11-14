mod connection;
use std::{collections::BTreeMap, time::Duration};

use anyhow::Context;
pub use connection::RequestCacheConnection;
use llm_access_core::store::{
    AdminKiroBalanceView, AdminKiroCacheView, AdminProxyBinding, AdminProxyConfig,
    CodexRateLimitStatus, ProviderProxyConfig, DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS,
    DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS, DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
    DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
};
use redis::AsyncCommands;
#[cfg(feature = "duckdb-runtime")]
use redis::Commands;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::records::RuntimeConfigRecord;

const AUTH_CACHE_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const RUNTIME_CONFIG_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const REQUEST_SNAPSHOT_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const ACCOUNT_VIEW_TTL: Duration = Duration::from_secs(4 * 60 * 60);
const ACCOUNT_AUTH_TTL: Duration = Duration::from_secs(4 * 60 * 60);
/// One ZSET member per `{provider}:{account_name}`. ZADD updates the score
/// in place, so a name never accumulates duplicate dirty entries. The cap is
/// a safety rail above the live account set, not a history of updates.
const TOKEN_DIRTY_MAX_MEMBERS: usize = 4096;
const ACCOUNT_PRINCIPAL_TTL: Duration = Duration::from_secs(4 * 60 * 60);
const CODEX_STATUS_TTL: Duration = Duration::from_secs(4 * 60 * 60);
const PROXY_METADATA_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const ANTHROPIC_UPSTREAM_CHANNELS_TTL: Duration = Duration::from_secs(4 * 60 * 60);
const USAGE_PROXY_ATTRIBUTION_TTL: Duration = Duration::from_secs(30 * 60);
#[cfg(feature = "duckdb-runtime")]
const USAGE_CATALOG_LOOKUP_TTL: Duration = Duration::from_secs(15 * 60);
#[cfg(feature = "duckdb-runtime")]
const USAGE_CATALOG_EVENT_LOCATOR_TTL: Duration = Duration::from_secs(30 * 60);
const NEGATIVE_AUTH_TTL: Duration = Duration::from_secs(5 * 60);
const SET_PIPELINE_CHUNK: usize = 128;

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

const fn default_codex_image_generation_max_concurrency() -> u64 {
    llm_access_core::store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY
}

/// Shared Valkey configuration for the request-path cache layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestCacheConfig {
    /// Redis or Valkey connection URL.
    pub url: String,
    /// Stable namespace prefix used for all cache entries of one deployment.
    pub key_prefix: String,
}

#[derive(Debug, Clone)]
pub(crate) struct RequestCache {
    connection: RequestCacheConnection,
    key_prefix: String,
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
    #[serde(default = "default_true")]
    pub codex_responses_lite_enabled: bool,
    /// Remove encrypted replay state before upstream dispatch.
    #[serde(default)]
    pub codex_strip_encrypted_content: bool,
    #[serde(default)]
    pub codex_full_request_logging_enabled: bool,
    /// Skip account RPM admission and accounting for this Codex key.
    #[serde(default)]
    pub codex_account_rpm_exempt: bool,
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
    /// Per-key managed-provider chain, independent of Codex accounts.
    #[serde(default)]
    pub codex_fallback: llm_access_core::store::CodexFallbackConfig,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct CachedCodexStatusLookup {
    pub snapshot: Option<CodexRateLimitStatus>,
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
pub(crate) struct CachedCodexRequestSnapshot {
    pub key: CachedAuthenticatedKey,
    pub generation: i64,
    /// Durable key-row clock. Legacy payloads decode as zero and will fall
    /// back to Postgres when a newer local tombstone exists.
    #[serde(default)]
    pub key_updated_at_ms: i64,
    pub route_strategy: String,
    pub account_group_id_at_event: Option<String>,
    pub selected_account_names: Vec<String>,
    pub request_max_concurrency: Option<u64>,
    pub request_min_start_interval_ms: Option<u64>,
    #[serde(default = "default_true")]
    pub moderation_enabled: bool,
    #[serde(default = "default_true")]
    pub codex_fast_enabled: bool,
    #[serde(default)]
    pub codex_fast_mode: llm_access_core::store::CodexFastMode,
    #[serde(default)]
    pub codex_strict_session_rejection_enabled: bool,
    #[serde(default = "default_true")]
    pub codex_image_generation_enabled: bool,
    #[serde(default)]
    pub codex_image_direct_generation_enabled: bool,
    pub codex_weight_free: i64,
    pub codex_weight_plus: i64,
    pub codex_weight_pro5x: i64,
    pub codex_weight_pro20x: i64,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedCodexAccountView {
    #[serde(default)]
    pub generation: i64,
    pub account_name: String,
    pub installation_id: String,
    #[serde(default)]
    pub account_id: Option<String>,
    pub status: String,
    pub map_gpt53_codex_to_spark: bool,
    pub auth_refresh_enabled: bool,
    #[serde(default)]
    pub default_environment: Option<llm_access_core::store::CodexDefaultEnvironment>,
    #[serde(default)]
    pub session_capacity: llm_access_core::store::CodexSessionCapacityConfig,
    #[serde(default)]
    pub auto_reset_rate_limit_enabled: bool,
    #[serde(default = "default_codex_auto_reset_threshold")]
    pub auto_reset_rate_limit_threshold_percent: u64,
    pub route_weight_tier: Option<String>,
    pub request_max_concurrency: Option<u64>,
    pub request_min_start_interval_ms: Option<u64>,
    #[serde(default = "default_codex_account_rpm_limit")]
    pub request_rpm_limit: u64,
    #[serde(default)]
    pub codex_fast_enabled: bool,
    #[serde(default)]
    pub codex_image_generation_enabled: bool,
    #[serde(default = "default_codex_image_generation_max_concurrency")]
    pub codex_image_generation_max_concurrency: u64,
    pub last_refresh_at_ms: Option<i64>,
    pub last_error: Option<String>,
    /// Fail-closed routing error, separate from provider auth/refresh errors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing_error: Option<String>,
    pub access_token: Option<String>,
    pub proxy: Option<CachedProxyConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedCodexPrincipalLookup {
    #[serde(default)]
    pub generation: i64,
    pub account_name: Option<String>,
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

const fn default_codex_account_rpm_limit() -> u64 {
    llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT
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

/// One account in `{prefix}:dispatch:token-dirty`. Member is unique per name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TokenDirtyEntry {
    pub provider: String,
    pub account_name: String,
    /// ZSET score and durable account clock. Reconciliation queries this
    /// watermark inclusively so two writes in one millisecond cannot be lost.
    pub updated_at_ms: i64,
}

/// ZSET member for one account. Re-ZADD of the same name only updates score.
pub(crate) fn token_dirty_member(provider: &str, account_name: &str) -> String {
    format!("{provider}:{account_name}")
}

pub(crate) fn parse_token_dirty_member(member: &str) -> Option<(&str, &str)> {
    let (provider, account_name) = member.split_once(':')?;
    if provider.is_empty() || account_name.is_empty() {
        None
    } else {
        Some((provider, account_name))
    }
}

/// Inclusive stop rank for `ZREMRANGEBYRANK` when cardinality exceeds `max`.
pub(crate) fn token_dirty_trim_stop_rank(card: usize, max: usize) -> Option<isize> {
    if card <= max {
        None
    } else {
        Some((card - max - 1) as isize)
    }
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedCodexInventoryTarget {
    pub name: String,
    pub status: String,
    #[serde(default)]
    pub auto_reset_rate_limit_enabled: bool,
    #[serde(default = "default_codex_auto_reset_threshold")]
    pub auto_reset_rate_limit_threshold_percent: u64,
}

const fn default_codex_auto_reset_threshold() -> u64 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CachedCodexInventory {
    #[serde(default)]
    pub generation: i64,
    pub targets: Vec<CachedCodexInventoryTarget>,
}

#[cfg(test)]
mod codex_image_cache_tests {
    use serde_json::json;

    use super::{CachedCodexAccountView, CachedCodexRequestSnapshot, CachedKiroRequestSnapshot};

    #[test]
    fn legacy_codex_request_snapshot_defaults_standalone_image_generation_enabled_and_direct_disabled(
    ) {
        let snapshot: CachedCodexRequestSnapshot = serde_json::from_value(json!({
            "key": {
                "key_id": "key-1",
                "key_name": "Codex",
                "provider_type": "codex",
                "protocol_family": "openai",
                "status": "active",
                "quota_billable_limit": 1000,
                "billable_tokens_used": 0
            },
            "generation": 7,
            "route_strategy": "auto",
            "account_group_id_at_event": null,
            "selected_account_names": ["acc-a"],
            "use_all_active_accounts": false,
            "request_max_concurrency": null,
            "request_min_start_interval_ms": null,
            "moderation_enabled": true,
            "codex_fast_enabled": true,
            "codex_strict_session_rejection_enabled": false,
            "codex_weight_free": 1,
            "codex_weight_plus": 2,
            "codex_weight_pro5x": 5,
            "codex_weight_pro20x": 20
        }))
        .expect("legacy snapshot must decode");

        assert!(snapshot.codex_image_generation_enabled);
        assert!(!snapshot.codex_image_direct_generation_enabled);
    }

    #[test]
    fn legacy_codex_account_view_defaults_image_settings_closed() {
        let view: CachedCodexAccountView = serde_json::from_value(json!({
            "generation": 1,
            "account_name": "acc-a",
            "installation_id": "f930da16-c89f-4d3c-b5d0-58b50f5d71e8",
            "status": "active",
            "map_gpt53_codex_to_spark": false,
            "auth_refresh_enabled": true,
            "route_weight_tier": null,
            "request_max_concurrency": null,
            "request_min_start_interval_ms": null,
            "last_refresh_at_ms": null,
            "last_error": null,
            "access_token": null,
            "proxy": null
        }))
        .expect("legacy account view must decode");

        assert!(!view.codex_image_generation_enabled);
        assert_eq!(view.codex_image_generation_max_concurrency, 3);
        assert!(!view.auto_reset_rate_limit_enabled);
        assert_eq!(view.auto_reset_rate_limit_threshold_percent, 3);
    }

    #[test]
    fn cached_codex_account_view_requires_installation_id() {
        let result = serde_json::from_value::<CachedCodexAccountView>(json!({
            "generation": 1,
            "account_name": "acc-a",
            "status": "active",
            "map_gpt53_codex_to_spark": false,
            "auth_refresh_enabled": true,
            "route_weight_tier": null,
            "request_max_concurrency": null,
            "request_min_start_interval_ms": null,
            "last_refresh_at_ms": null,
            "last_error": null,
            "access_token": null,
            "proxy": null
        }));

        assert!(result.is_err());
    }

    #[test]
    fn legacy_kiro_request_snapshot_defaults_direct_anthropic_pool_disabled() {
        let snapshot: CachedKiroRequestSnapshot = serde_json::from_value(json!({
            "key": {
                "key_id": "key-1",
                "key_name": "Kiro",
                "provider_type": "kiro",
                "protocol_family": "anthropic",
                "status": "active",
                "quota_billable_limit": 1000,
                "billable_tokens_used": 0
            },
            "generation": 7,
            "route_strategy": "auto",
            "account_group_id_at_event": null,
            "selected_account_names": ["acc-a"],
            "use_all_active_accounts": false,
            "preferred_pool_strategy": "balanced",
            "request_max_concurrency": null,
            "request_min_start_interval_ms": null,
            "request_validation_enabled": true,
            "cache_estimation_enabled": true,
            "zero_cache_debug_enabled": false,
            "full_request_logging_enabled": false,
            "remote_media_resolution_enabled": false,
            "latency_routing_enabled": true,
            "thinking_guard_enabled": false,
            "model_name_map_json": "{}",
            "cache_kmodels_json": "{}",
            "cache_policy_json": "{}",
            "prefix_cache_mode": "formula",
            "prefix_cache_max_tokens": 100,
            "prefix_cache_entry_ttl_seconds": 60,
            "conversation_anchor_max_entries": 10,
            "conversation_anchor_ttl_seconds": 60,
            "billable_model_multipliers_json": "{}",
            "status_refresh_interval_seconds": 300
        }))
        .expect("legacy kiro snapshot must decode");

        assert_eq!(
            snapshot.anthropic_upstream_pool_mode,
            llm_access_core::store::ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED
        );
        assert_eq!(snapshot.upstream_headers_timeout_ms, 30_000);
        assert_eq!(snapshot.stream_idle_timeout_ms, 300_000);
    }
}

impl RequestCache {
    // v6: review selectors extend the strict fallback object. Older binaries
    // must neither read these auth entries nor overwrite them without the
    // selector; reload from the authoritative control store instead.
    const AUTH_CACHE_NAMESPACE: &str = "auth:v6";
    #[cfg(feature = "duckdb-runtime")]
    // v3: segment totals gained credit_total / credit_missing_events.
    const USAGE_CATALOG_CACHE_NAMESPACE: &str = "usage:catalog:v3";
    // v14: migration 0115 advances the Codex wire/client version.
    // Older independently deployed services can still mirror pre-migration
    // runtime records; never reuse those entries after the migration.
    const RUNTIME_CONFIG_CACHE_NAMESPACE: &str = "runtime:config:v14";
    // v8: snapshots embed the same strict fallback object as auth entries.
    const REQUEST_SNAPSHOT_CACHE_NAMESPACE: &str = "req:v8";

    pub(crate) fn new(config: RequestCacheConfig) -> anyhow::Result<Self> {
        let connection = RequestCacheConnection::new(&config.url)?;
        Ok(Self {
            connection,
            key_prefix: config.key_prefix,
        })
    }

    pub(crate) fn auth_key(&self, secret_hash: &str) -> String {
        format!("{}:{}:{secret_hash}", self.key_prefix, Self::AUTH_CACHE_NAMESPACE)
    }

    pub(crate) fn request_snapshot_key(&self, provider: &str, key_id: &str) -> String {
        format!(
            "{}:{}:{provider}:{key_id}",
            self.key_prefix,
            Self::REQUEST_SNAPSHOT_CACHE_NAMESPACE
        )
    }

    pub(crate) fn runtime_config_key(&self) -> String {
        format!("{}:{}", self.key_prefix, Self::RUNTIME_CONFIG_CACHE_NAMESPACE)
    }

    pub(crate) fn codex_status_key(&self) -> String {
        format!("{}:status:codex", self.key_prefix)
    }

    pub(crate) fn proxy_configs_key(&self, scope: &str) -> String {
        format!("{}:proxy:scope:{scope}:configs", self.key_prefix)
    }

    pub(crate) fn proxy_binding_key(&self, provider: &str, scope: &str) -> String {
        format!("{}:proxy:scope:{scope}:binding:{provider}", self.key_prefix)
    }

    pub(crate) fn account_view_key(
        &self,
        provider: &str,
        account_name: &str,
        scope: &str,
    ) -> String {
        format!("{}:acct:view:scope:{scope}:{provider}:{account_name}", self.key_prefix)
    }

    pub(crate) fn account_auth_key(&self, provider: &str, account_name: &str) -> String {
        format!("{}:acct:auth:{provider}:{account_name}", self.key_prefix)
    }

    pub(crate) fn codex_principal_key(&self, principal_hash: &str) -> String {
        format!("{}:acct:principal:codex:{principal_hash}", self.key_prefix)
    }

    pub(crate) fn codex_principal_lookup_key(&self, principal_id: &str) -> String {
        let principal_hash = format!("{:x}", Sha256::digest(principal_id.as_bytes()));
        self.codex_principal_key(&principal_hash)
    }

    pub(crate) fn dispatch_generation_key(&self, provider: &str) -> String {
        format!("{}:gen:dispatch:{provider}", self.key_prefix)
    }

    pub(crate) fn dispatch_inventory_key(&self, provider: &str) -> String {
        format!("{}:dispatch:inventory:{provider}", self.key_prefix)
    }

    pub(crate) fn token_dirty_key(&self) -> String {
        format!("{}:dispatch:token-dirty", self.key_prefix)
    }

    pub(crate) fn dispatch_inventory_ttl(&self) -> Duration {
        REQUEST_SNAPSHOT_TTL
    }

    pub(crate) fn anthropic_upstream_channels_key(&self, scope: &str) -> String {
        format!("{}:anthropic-upstream:scope:{scope}:channels", self.key_prefix)
    }

    pub(crate) fn usage_proxy_attribution_key(
        &self,
        provider: &str,
        account_name: &str,
        scope: &str,
    ) -> String {
        format!("{}:usage:proxy:scope:{scope}:{provider}:{account_name}", self.key_prefix)
    }

    pub(crate) fn anthropic_upstream_channels_ttl(&self, _scope: &str) -> Duration {
        ANTHROPIC_UPSTREAM_CHANNELS_TTL
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_generation_key(&self) -> String {
        format!("{}:{}:gen", self.key_prefix, Self::USAGE_CATALOG_CACHE_NAMESPACE)
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_rollups_key(&self) -> String {
        format!("{}:{}:rollups", self.key_prefix, Self::USAGE_CATALOG_CACHE_NAMESPACE)
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_filtered_segments_key(&self, query_fingerprint: &str) -> String {
        format!(
            "{}:{}:segments:filtered:{query_fingerprint}",
            self.key_prefix,
            Self::USAGE_CATALOG_CACHE_NAMESPACE
        )
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_event_locator_key(&self, event_id: &str) -> String {
        format!("{}:{}:event:{event_id}", self.key_prefix, Self::USAGE_CATALOG_CACHE_NAMESPACE)
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_filter_options_key(&self, query_fingerprint: &str) -> String {
        format!(
            "{}:{}:filter-options:{query_fingerprint}",
            self.key_prefix,
            Self::USAGE_CATALOG_CACHE_NAMESPACE
        )
    }

    pub(crate) fn auth_ttl(&self, secret_hash: &str) -> Duration {
        deterministic_jitter_ttl(&self.auth_key(secret_hash), AUTH_CACHE_TTL, 0.8, 1.2)
    }

    pub(crate) fn negative_auth_ttl(&self, secret_hash: &str) -> Duration {
        deterministic_jitter_ttl(&self.auth_key(secret_hash), NEGATIVE_AUTH_TTL, 0.6, 1.4)
    }

    pub(crate) fn runtime_config_ttl(&self) -> Duration {
        deterministic_jitter_ttl(&self.runtime_config_key(), RUNTIME_CONFIG_TTL, 0.8, 1.2)
    }

    pub(crate) fn codex_principal_ttl(&self, principal_hash: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.codex_principal_key(principal_hash),
            ACCOUNT_PRINCIPAL_TTL,
            0.8,
            1.2,
        )
    }

    pub(crate) fn codex_principal_lookup_ttl(&self, principal_id: &str) -> Duration {
        let principal_hash = format!("{:x}", Sha256::digest(principal_id.as_bytes()));
        self.codex_principal_ttl(&principal_hash)
    }

    pub(crate) fn request_snapshot_ttl(&self, provider: &str, key_id: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.request_snapshot_key(provider, key_id),
            REQUEST_SNAPSHOT_TTL,
            0.8,
            1.2,
        )
    }

    pub(crate) fn codex_status_ttl(&self) -> Duration {
        deterministic_jitter_ttl(&self.codex_status_key(), CODEX_STATUS_TTL, 0.75, 1.25)
    }

    pub(crate) fn proxy_configs_ttl(&self, scope: &str) -> Duration {
        deterministic_jitter_ttl(&self.proxy_configs_key(scope), PROXY_METADATA_TTL, 0.8, 1.2)
    }

    pub(crate) fn proxy_binding_ttl(&self, provider: &str, scope: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.proxy_binding_key(provider, scope),
            PROXY_METADATA_TTL,
            0.8,
            1.2,
        )
    }

    pub(crate) fn account_view_ttl(
        &self,
        provider: &str,
        account_name: &str,
        scope: &str,
    ) -> Duration {
        deterministic_jitter_ttl(
            &self.account_view_key(provider, account_name, scope),
            ACCOUNT_VIEW_TTL,
            0.75,
            1.25,
        )
    }

    pub(crate) fn account_auth_ttl(&self, provider: &str, account_name: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.account_auth_key(provider, account_name),
            ACCOUNT_AUTH_TTL,
            0.75,
            1.25,
        )
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_rollups_ttl(&self) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_rollups_key(),
            USAGE_CATALOG_LOOKUP_TTL,
            0.8,
            1.2,
        )
    }

    pub(crate) fn usage_proxy_attribution_ttl(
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

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_filtered_segments_ttl(&self, query_fingerprint: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_filtered_segments_key(query_fingerprint),
            USAGE_CATALOG_LOOKUP_TTL,
            0.8,
            1.2,
        )
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_event_locator_ttl(&self, event_id: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_event_locator_key(event_id),
            USAGE_CATALOG_EVENT_LOCATOR_TTL,
            0.8,
            1.2,
        )
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn usage_catalog_filter_options_ttl(&self, query_fingerprint: &str) -> Duration {
        deterministic_jitter_ttl(
            &self.usage_catalog_filter_options_key(query_fingerprint),
            USAGE_CATALOG_LOOKUP_TTL,
            0.8,
            1.2,
        )
    }

    pub(crate) async fn get_json<T>(&self, key: &str) -> anyhow::Result<Option<T>>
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

    pub(crate) async fn mget_json<T>(&self, keys: &[String]) -> anyhow::Result<Vec<Option<T>>>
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

    pub(crate) async fn set_json<T>(
        &self,
        key: &str,
        value: &T,
        ttl: Duration,
    ) -> anyhow::Result<()>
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

    pub(crate) async fn set_json_many<T>(
        &self,
        entries: &[(String, T, Duration)],
    ) -> anyhow::Result<()>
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

    pub(crate) async fn delete(&self, key: &str) -> anyhow::Result<()> {
        let mut conn = self.connection().await?;
        let _: usize = conn
            .del(key)
            .await
            .with_context(|| format!("redis DEL `{key}`"))?;
        Ok(())
    }

    pub(crate) async fn delete_many<'a, I>(&self, keys: I) -> anyhow::Result<()>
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

    pub(crate) async fn get_i64(&self, key: &str) -> anyhow::Result<Option<i64>> {
        let mut conn = self.connection().await?;
        let value: Option<i64> = conn
            .get(key)
            .await
            .with_context(|| format!("redis GET integer `{key}`"))?;
        Ok(value)
    }

    pub(crate) async fn incr(&self, key: &str) -> anyhow::Result<i64> {
        let mut conn = self.connection().await?;
        conn.incr(key, 1)
            .await
            .with_context(|| format!("redis INCR `{key}`"))
    }

    /// Mark one account dirty. Same member is reused so a name cannot stack
    /// duplicate entries; only the latest `updated_at_ms` score is kept.
    pub(crate) async fn note_token_dirty(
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

    pub(crate) async fn list_token_dirty_since(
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

    pub(crate) async fn remove_token_dirty(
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

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn get_json_blocking<T>(&self, key: &str) -> anyhow::Result<Option<T>>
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

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn set_json_blocking<T>(
        &self,
        key: &str,
        value: &T,
        ttl: Duration,
    ) -> anyhow::Result<()>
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

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn get_i64_blocking(&self, key: &str) -> anyhow::Result<Option<i64>> {
        let mut conn = self.connection_blocking()?;
        let value: Option<i64> = conn
            .get(key)
            .with_context(|| format!("redis GET integer `{key}`"))?;
        Ok(value)
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(crate) fn incr_blocking(&self, key: &str) -> anyhow::Result<i64> {
        let mut conn = self.connection_blocking()?;
        conn.incr(key, 1)
            .with_context(|| format!("redis INCR `{key}`"))
    }

    async fn connection(&self) -> anyhow::Result<redis::aio::ConnectionManager> {
        self.connection.connection().await
    }

    #[cfg(feature = "duckdb-runtime")]
    fn connection_blocking(&self) -> anyhow::Result<redis::Connection> {
        self.connection.blocking_connection()
    }
}

pub(crate) fn deterministic_jitter_ttl(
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

    fn cached_key() -> super::CachedAuthenticatedKey {
        super::CachedAuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: "key-1".to_string(),
            key_name: "codex key".to_string(),
            provider_type: "codex".to_string(),
            protocol_family: "openai".to_string(),
            status: "active".to_string(),
            quota_billable_limit: 1000,
            billable_tokens_used: 10,
            moderation_fallback_enabled: false,
            codex_fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            codex_responses_lite_enabled: true,
            codex_strip_encrypted_content: false,
            codex_full_request_logging_enabled: false,
            codex_account_rpm_exempt: false,
            kiro_thinking_guard_enabled: false,
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
        }
    }

    #[test]
    fn deterministic_jitter_is_stable_for_same_key() {
        let a = super::deterministic_jitter_ttl(
            "llma:req:codex:key-1",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        let b = super::deterministic_jitter_ttl(
            "llma:req:codex:key-1",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        assert_eq!(a, b);
    }

    #[test]
    fn deterministic_jitter_differs_for_different_keys() {
        let a = super::deterministic_jitter_ttl(
            "llma:req:codex:key-1",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        let b = super::deterministic_jitter_ttl(
            "llma:req:codex:key-2",
            Duration::from_secs(6 * 3600),
            0.8,
            1.2,
        );
        assert_ne!(a, b);
    }

    #[test]
    fn cached_codex_request_snapshot_round_trips_strict_session_rejection_flag() {
        let snapshot = super::CachedCodexRequestSnapshot {
            key: cached_key(),
            generation: 7,
            key_updated_at_ms: 8,
            route_strategy: "single".to_string(),
            account_group_id_at_event: Some("group-a".to_string()),
            selected_account_names: vec!["codex-a".to_string()],
            request_max_concurrency: Some(2),
            request_min_start_interval_ms: Some(50),
            moderation_enabled: false,
            codex_fast_enabled: false,
            codex_fast_mode: llm_access_core::store::CodexFastMode::ForceOff,
            codex_strict_session_rejection_enabled: true,
            codex_image_generation_enabled: false,
            codex_image_direct_generation_enabled: false,
            codex_weight_free: 1,
            codex_weight_plus: 2,
            codex_weight_pro5x: 3,
            codex_weight_pro20x: 4,
        };

        let encoded = serde_json::to_string(&snapshot).expect("encode snapshot");
        let decoded: super::CachedCodexRequestSnapshot =
            serde_json::from_str(&encoded).expect("decode snapshot");

        assert_eq!(decoded, snapshot);
    }

    #[test]
    fn cached_codex_request_snapshot_defaults_legacy_fields() {
        let legacy = serde_json::json!({
            "key": cached_key(),
            "generation": 7,
            "route_strategy": "single",
            "account_group_id_at_event": null,
            "selected_account_names": ["codex-a"],
            "use_all_active_accounts": false,
            "request_max_concurrency": null,
            "request_min_start_interval_ms": null,
            "codex_weight_free": 1,
            "codex_weight_plus": 2,
            "codex_weight_pro5x": 3,
            "codex_weight_pro20x": 4
        });

        let decoded: super::CachedCodexRequestSnapshot =
            serde_json::from_value(legacy).expect("decode legacy snapshot");

        assert!(decoded.codex_fast_enabled);
        assert!(!decoded.codex_strict_session_rejection_enabled);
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

        assert_eq!(cache.auth_key("secret-hash"), "llma:test:auth:v6:secret-hash".to_string());
        assert_eq!(
            cache.request_snapshot_key("codex", "key-1"),
            "llma:test:req:v8:codex:key-1".to_string()
        );
        assert_eq!(
            cache.account_view_key("kiro", "acct-1", "core"),
            "llma:test:acct:view:scope:core:kiro:acct-1".to_string()
        );
        assert_eq!(
            cache.account_auth_key("codex", "acct-1"),
            "llma:test:acct:auth:codex:acct-1".to_string()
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
            cache.usage_proxy_attribution_key("codex", "acct-1", "edge-a"),
            "llma:test:usage:proxy:scope:edge-a:codex:acct-1".to_string()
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
            cache.usage_catalog_filtered_segments_key("start:-:end:-:key:key-1:provider:codex"),
            "llma:test:usage:catalog:v3:segments:filtered:start:-:end:-:key:key-1:provider:codex"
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
        assert_eq!(cache.runtime_config_key(), "llma:test:runtime:config:v14".to_string());
        assert_eq!(cache.codex_status_key(), "llma:test:status:codex".to_string());
    }

    #[test]
    fn cached_authenticated_key_round_trips_as_json() {
        let payload = super::CachedAuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: "key-1".to_string(),
            key_name: "demo".to_string(),
            provider_type: "codex".to_string(),
            protocol_family: "openai".to_string(),
            status: "active".to_string(),
            quota_billable_limit: 1234,
            billable_tokens_used: 321,
            moderation_fallback_enabled: false,
            codex_fallback: llm_access_core::store::CodexFallbackConfig {
                review_kiro_key_id: Some("kiro-key-review".into()),
                ..Default::default()
            },
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            codex_responses_lite_enabled: false,
            codex_strip_encrypted_content: false,
            codex_full_request_logging_enabled: true,
            codex_account_rpm_exempt: true,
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
            "provider_type": "codex",
            "protocol_family": "openai",
            "status": "active",
            "quota_billable_limit": 1234,
            "billable_tokens_used": 321,
            "codex_responses_lite_enabled": true
        }))
        .expect("deserialize legacy auth payload");

        assert!(!decoded.codex_full_request_logging_enabled);
        assert!(!decoded.codex_account_rpm_exempt);
        assert!(!decoded.kiro_context_compaction_enabled);
        assert!(!decoded.kiro_claude_auto_approve_enabled);
        assert!(!decoded.kiro_image_pruning_enabled);
        assert!(decoded.kiro_low_load_routing_enabled);
    }

    #[test]
    fn cached_authenticated_key_defaults_responses_lite_to_enabled() {
        let decoded: super::CachedAuthenticatedKey = serde_json::from_value(serde_json::json!({
            "key_id": "key-1",
            "key_name": "legacy",
            "provider_type": "codex",
            "protocol_family": "openai",
            "status": "active",
            "quota_billable_limit": 1234,
            "billable_tokens_used": 321
        }))
        .expect("deserialize legacy auth payload");

        assert!(decoded.codex_responses_lite_enabled);
    }

    #[test]
    fn cached_runtime_config_lookup_round_trips_as_json() {
        let record = crate::records::RuntimeConfigRecord {
            kiro_thinking_guard_codex_key_id: Some("review-key".to_string()),
            codex_session_affinity_max_entries: 123,
            codex_fallback_affinity_prefix_bytes: 456,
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
        assert_eq!(record.kiro_thinking_guard_codex_key_id.as_deref(), Some("review-key"));
        assert_eq!(record.codex_session_affinity_max_entries, 123);
        assert_eq!(record.codex_fallback_affinity_prefix_bytes, 456);
    }

    #[test]
    fn cached_runtime_config_lookup_defaults_legacy_upstream_error_cooldown_to_sixty_seconds() {
        let value = serde_json::to_value(super::CachedRuntimeConfigLookup {
            record: Some(crate::records::RuntimeConfigRecord::default()),
        })
        .expect("serialize runtime config payload");
        let mut object = value.as_object().cloned().expect("cache payload object");
        object
            .get_mut("record")
            .and_then(serde_json::Value::as_object_mut)
            .expect("runtime config record")
            .remove("codex_upstream_error_cooldown_seconds");

        let decoded: super::CachedRuntimeConfigLookup =
            serde_json::from_value(object.into()).expect("deserialize legacy runtime config");

        assert_eq!(
            decoded
                .record
                .expect("runtime config record")
                .codex_upstream_error_cooldown_seconds,
            60
        );
    }

    #[test]
    fn cached_codex_status_lookup_round_trips_as_json() {
        let payload = super::CachedCodexStatusLookup {
            snapshot: Some(llm_access_core::store::CodexRateLimitStatus::loading(300)),
        };

        let json = serde_json::to_string(&payload).expect("serialize codex status payload");
        let decoded: super::CachedCodexStatusLookup =
            serde_json::from_str(&json).expect("deserialize codex status payload");

        assert_eq!(decoded, payload);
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
            super::parse_token_dirty_member("codex:user:with:colons"),
            Some(("codex", "user:with:colons"))
        );
        assert_eq!(super::token_dirty_trim_stop_rank(362, 4096), None);
        assert_eq!(super::token_dirty_trim_stop_rank(4096, 4096), None);
        assert_eq!(super::token_dirty_trim_stop_rank(4097, 4096), Some(0));
        assert_eq!(super::token_dirty_trim_stop_rank(5000, 4096), Some(903));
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
