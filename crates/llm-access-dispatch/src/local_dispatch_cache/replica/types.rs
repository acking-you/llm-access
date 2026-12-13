//! Immutable routing and token-plane data carried by the local replica.

use std::fmt;

use hashbrown::HashMap;
use llm_access_core::{
    provider::RouteStrategy,
    store::{
        default_kiro_pool_strategy, AdminKiroBalanceView, AdminKiroCacheView,
        AnthropicCacheHitRateLimit, AuthenticatedKey, ProviderProxyConfig,
        DEFAULT_KIRO_CHANNEL_RPM_LIMIT, DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
        DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS, DEFAULT_MANAGED_CACHE_HIT_RATE_BPS,
    },
};

use crate::records::RuntimeConfigRecord;

/// Tombstone identity for a deleted live row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TombstoneKey {
    /// API key id.
    KeyId(String),
    /// SHA-256 of the bearer secret.
    KeyHash(String),
    /// Kiro account name.
    KiroAccount(String),
    /// Account group id.
    Group(String),
    /// Anthropic upstream channel name.
    Channel(String),
    /// Kiro auth row (same name as the account).
    KiroAuth(String),
}

/// Deleted-row marker used only by merge, never by the read path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tombstone {
    /// Deletion time in Unix milliseconds.
    pub deleted_at_ms: i64,
    /// In-process apply sequence at deletion.
    pub apply_seq: u64,
}

/// Account-group membership used to expand `selected_account_names`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupEntry {
    /// Member account names.
    pub account_names: Vec<String>,
    /// Group-row `updated_at_ms`.
    pub updated_at_ms: i64,
    /// In-process apply sequence.
    pub apply_seq: u64,
}

/// Direct Anthropic upstream channel copied onto the routing plane.
#[derive(Debug, Clone, PartialEq)]
pub struct AnthropicChannelEntry {
    /// Channel name.
    pub channel_name: String,
    /// Channel status.
    pub status: String,
    /// Anthropic-compatible base URL.
    pub base_url: String,
    /// API key sent as `x-api-key`.
    pub api_key: Option<String>,
    /// Manual scheduler weight.
    pub weight: i64,
    /// Channel concurrency cap.
    pub max_concurrency: i64,
    /// Channel RPM.
    pub rpm_limit: i64,
    /// Channel min-start interval.
    pub min_start_interval_ms: i64,
    /// Cache hit-rate caps.
    pub cache_hit_rate_limits: Vec<AnthropicCacheHitRateLimit>,
    /// Resolved proxy.
    pub proxy: Option<ProviderProxyConfig>,
    /// Invalid proxy/binding state. Such a channel remains observable but is
    /// never schedulable.
    pub routing_error: Option<String>,
    /// Channel-row clock.
    pub updated_at_ms: i64,
    /// In-process apply sequence.
    pub apply_seq: u64,
}

/// One persisted account auth payload.
#[derive(Clone, PartialEq, Eq)]
pub struct TokenEntry {
    /// Auth JSON (never logged). Arc-backed so copy-on-write routing updates
    /// do not copy every multi-megabyte provider payload.
    pub auth_json: std::sync::Arc<str>,
    /// Postgres `updated_at_ms`.
    pub updated_at_ms: i64,
    /// In-process apply sequence.
    pub apply_seq: u64,
}

impl fmt::Debug for TokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenEntry")
            .field("updated_at_ms", &self.updated_at_ms)
            .field("apply_seq", &self.apply_seq)
            .field("auth_json_len", &self.auth_json.len())
            .finish()
    }
}

/// Token plane: Kiro auth JSON keyed by account name.
#[derive(Debug, Clone, Default)]
pub struct TokenPlane {
    /// Token epoch, incremented on a successful token merge/push.
    pub token_epoch: u64,
    /// Kiro auth JSON.
    pub kiro_auth: HashMap<String, TokenEntry>,
}

/// Key routing metadata plus independently-clocked billable usage.
#[derive(Debug, Clone)]
pub struct KeyDispatchEntry {
    /// Key id.
    pub key_id: String,
    /// SHA-256 of the bearer secret.
    pub key_hash: String,
    /// Display name.
    pub key_name: String,
    /// Key provider.
    pub provider_type: String,
    /// Protocol family.
    pub protocol_family: String,
    /// Key status.
    pub status: String,
    /// Billable quota limit.
    pub quota_billable_limit: i64,
    /// Billable usage; merged with `max`, not the key-row clock.
    pub billable_tokens_used: i64,
    /// Full managed request logging.
    pub full_request_logging_enabled: bool,
    /// Kiro thinking guard.
    pub kiro_thinking_guard_enabled: bool,
    /// Enable deterministic native Kiro request budget compaction.
    pub kiro_context_compaction_enabled: bool,
    /// Return synthetic approvals for Claude Code safeguard and legacy
    /// classifier requests.
    pub kiro_claude_auto_approve_enabled: bool,
    /// Prune older images across the complete Kiro request when enabled.
    pub kiro_image_pruning_enabled: bool,
    /// Prefer low live load after Kiro session/cache affinity.
    pub kiro_low_load_routing_enabled: bool,
    /// Route strategy storage string.
    pub route_strategy: String,
    /// Optional account group.
    pub account_group_id: Option<String>,
    /// Selected account names for this key.
    pub selected_account_names: Vec<String>,
    /// True when auto-routing with no group and no explicit account list.
    pub uses_default_account_pool: bool,
    /// Key-row `updated_at_ms`.
    pub key_updated_at_ms: i64,
    /// In-process apply sequence for routing fields.
    pub apply_seq: u64,
    /// Snapshot-level Kiro policy copied onto each candidate.
    pub policy: KeyRoutePolicy,
}

impl KeyDispatchEntry {
    pub(crate) fn authenticated_key(&self) -> AuthenticatedKey {
        AuthenticatedKey {
            request_max_concurrency: self.policy.request_max_concurrency,
            request_min_start_interval_ms: self.policy.request_min_start_interval_ms,
            key_id: self.key_id.clone(),
            key_name: self.key_name.clone(),
            provider_type: self.provider_type.clone(),
            protocol_family: self.protocol_family.clone(),
            status: self.status.clone(),
            quota_billable_limit: self.quota_billable_limit,
            billable_tokens_used: self.billable_tokens_used,
            full_request_logging_enabled: self.full_request_logging_enabled,
            kiro_thinking_guard_enabled: self.kiro_thinking_guard_enabled,
            kiro_context_compaction_enabled: self.kiro_context_compaction_enabled,
            kiro_claude_auto_approve_enabled: self.kiro_claude_auto_approve_enabled,
            kiro_image_pruning_enabled: self.kiro_image_pruning_enabled,
            kiro_low_load_routing_enabled: self.kiro_low_load_routing_enabled,
            moderation_fallback_enabled: self.policy.moderation_fallback_enabled,
            fallback: self.policy.fallback.clone(),
            cursor_cache_hit_rate_bps: self.policy.cursor_cache_hit_rate_bps,
            reasoning_effort: self.policy.reasoning_effort,
            reasoning_mode: self.policy.reasoning_mode,
        }
    }

    /// Resolve the key’s stored strategy into a typed route.
    pub fn route_strategy(&self) -> RouteStrategy {
        match self.route_strategy.as_str() {
            "fixed" => RouteStrategy::Fixed,
            _ => RouteStrategy::Auto,
        }
    }
}

/// Key-level policy copied onto candidate routes.
#[derive(Debug, Clone)]
pub struct KeyRoutePolicy {
    /// Upstream headers timeout.
    pub upstream_headers_timeout_ms: u64,
    /// Stream idle timeout.
    pub stream_idle_timeout_ms: u64,
    /// Account cooldown for throttling without an upstream retry hint.
    pub rate_limit_cooldown_seconds: u64,
    /// Moderation enabled.
    pub moderation_enabled: bool,
    /// Reviewed moderation fallback enabled.
    pub moderation_fallback_enabled: bool,
    /// Managed pool and custom service routes for a Kiro key.
    pub fallback: llm_access_core::store::FallbackConfig,
    /// Cursor cache estimate in basis points; only fills missing upstream cache
    /// usage.
    pub cursor_cache_hit_rate_bps: u16,
    /// Selected reasoning effort; Each provider applies it according to
    /// `reasoning_mode`.
    pub reasoning_effort: llm_access_core::store::KeyReasoningEffort,
    /// How requests use the selected reasoning effort.
    pub reasoning_mode: llm_access_core::store::KeyReasoningMode,
    /// Request validation.
    pub request_validation_enabled: bool,
    /// Cache estimation.
    pub cache_estimation_enabled: bool,
    /// Zero-cache debug.
    pub zero_cache_debug_enabled: bool,
    /// Full request logging.
    pub full_request_logging_enabled: bool,
    /// Policy fallback.
    pub policy_fallback_enabled: bool,
    /// Policy fallback model.
    pub policy_fallback_model: String,
    /// Remote media resolution.
    pub remote_media_resolution_enabled: bool,
    /// Latency routing.
    pub latency_routing_enabled: bool,
    /// Thinking guard.
    pub thinking_guard_enabled: bool,
    /// Model name map JSON.
    pub model_name_map_json: String,
    /// Model-group preferred accounts.
    pub model_group_preferred_account_names: std::collections::BTreeMap<String, Vec<String>>,
    /// Model to source group id, retained so group/account mutations can
    /// recompute the resolved preference without reloading every key row.
    pub model_group_preference_group_ids: std::collections::BTreeMap<String, String>,
    /// Cache k-models JSON.
    pub cache_kmodels_json: String,
    /// Cache policy JSON.
    pub cache_policy_json: String,
    /// Raw key-level cache-policy override, retained so runtime updates can
    /// recompute the effective merged policy.
    pub cache_policy_override_json: Option<String>,
    /// Context-usage min tokens.
    pub context_usage_min_request_tokens: u64,
    /// Compact trigger tokens.
    pub compact_trigger_tokens: u64,
    /// Prefix-cache mode.
    pub prefix_cache_mode: String,
    /// Prefix-cache max tokens.
    pub prefix_cache_max_tokens: u64,
    /// Prefix-cache TTL.
    pub prefix_cache_entry_ttl_seconds: u64,
    /// Conversation-anchor max entries.
    pub conversation_anchor_max_entries: u64,
    /// Conversation-anchor TTL.
    pub conversation_anchor_ttl_seconds: u64,
    /// Billable multipliers JSON.
    pub billable_model_multipliers_json: String,
    /// Raw key-level billable-multiplier override.
    pub billable_model_multipliers_override_json: Option<String>,
    /// Request max concurrency.
    pub request_max_concurrency: Option<u64>,
    /// Min start interval.
    pub request_min_start_interval_ms: Option<u64>,
    /// Preferred Kiro pool.
    pub preferred_pool_strategy: String,
    /// Status refresh interval.
    pub status_refresh_interval_seconds: u64,
    /// Anthropic upstream pool mode.
    pub anthropic_upstream_pool_mode: String,
    /// Model to preferred direct channel.
    pub model_channel_preferences: std::collections::BTreeMap<String, String>,
}

impl Default for KeyRoutePolicy {
    fn default() -> Self {
        Self {
            upstream_headers_timeout_ms: DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS,
            stream_idle_timeout_ms: DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
            rate_limit_cooldown_seconds:
                llm_access_core::store::default_kiro_rate_limit_cooldown_seconds(),
            moderation_enabled: true,
            moderation_fallback_enabled: false,
            fallback: Default::default(),
            cursor_cache_hit_rate_bps: DEFAULT_MANAGED_CACHE_HIT_RATE_BPS,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            request_validation_enabled: true,
            cache_estimation_enabled: true,
            zero_cache_debug_enabled: false,
            full_request_logging_enabled: false,
            policy_fallback_enabled: false,
            policy_fallback_model: llm_access_core::store::default_kiro_policy_fallback_model(),
            remote_media_resolution_enabled: false,
            latency_routing_enabled: true,
            thinking_guard_enabled: false,
            model_name_map_json: "{}".to_string(),
            model_group_preferred_account_names: std::collections::BTreeMap::new(),
            model_group_preference_group_ids: std::collections::BTreeMap::new(),
            cache_kmodels_json: "{}".to_string(),
            cache_policy_json: "{}".to_string(),
            cache_policy_override_json: None,
            context_usage_min_request_tokens: 0,
            compact_trigger_tokens: 0,
            prefix_cache_mode: "off".to_string(),
            prefix_cache_max_tokens: 0,
            prefix_cache_entry_ttl_seconds: 0,
            conversation_anchor_max_entries: 0,
            conversation_anchor_ttl_seconds: 0,
            billable_model_multipliers_json: "{}".to_string(),
            billable_model_multipliers_override_json: None,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            preferred_pool_strategy: default_kiro_pool_strategy(),
            status_refresh_interval_seconds: 0,
            anthropic_upstream_pool_mode:
                llm_access_core::store::default_anthropic_upstream_pool_mode(),
            model_channel_preferences: std::collections::BTreeMap::new(),
        }
    }
}

/// Kiro account routing row with a split status-cache clock.
#[derive(Debug, Clone)]
pub struct KiroRoutingEntry {
    /// Account name.
    pub account_name: String,
    /// Profile ARN.
    pub profile_arn: Option<String>,
    /// User id.
    pub user_id: Option<String>,
    /// Account status.
    pub status: String,
    /// Concurrency cap.
    pub request_max_concurrency: Option<u64>,
    /// RPM limit.
    pub request_rpm_limit: u64,
    /// Min start interval.
    pub request_min_start_interval_ms: Option<u64>,
    /// Last account-row error.
    pub last_error: Option<String>,
    /// Invalid proxy/binding state, kept separate so auth refreshes cannot
    /// accidentally make an unroutable account schedulable.
    pub routing_error: Option<String>,
    /// Disabled flag.
    pub disabled: bool,
    /// Credit floor.
    pub minimum_remaining_credits_before_block: f64,
    /// Manual usage limit.
    pub manual_usage_limit: Option<f64>,
    /// Pool strategy.
    pub pool_strategy: String,
    /// API region.
    pub api_region: String,
    /// Resolved proxy.
    pub proxy: Option<ProviderProxyConfig>,
    /// Routing identity.
    pub routing_identity: String,
    /// Last refresh.
    pub last_refresh_at_ms: Option<i64>,
    /// Account-row clock.
    pub account_updated_at_ms: i64,
    /// Account-row apply sequence.
    pub account_apply_seq: u64,
    /// Cached balance.
    pub cached_balance: Option<AdminKiroBalanceView>,
    /// Cached status.
    pub cached_cache: Option<AdminKiroCacheView>,
    /// Status-cache clock.
    pub status_refreshed_at_ms: i64,
    /// Status-cache apply sequence.
    pub status_apply_seq: u64,
}

impl Default for KiroRoutingEntry {
    fn default() -> Self {
        Self {
            account_name: String::new(),
            profile_arn: None,
            user_id: None,
            status: llm_access_core::store::KEY_STATUS_ACTIVE.to_string(),
            request_max_concurrency: None,
            request_rpm_limit: DEFAULT_KIRO_CHANNEL_RPM_LIMIT,
            request_min_start_interval_ms: None,
            last_error: None,
            routing_error: None,
            disabled: false,
            minimum_remaining_credits_before_block: 0.0,
            manual_usage_limit: None,
            pool_strategy: default_kiro_pool_strategy(),
            api_region: String::new(),
            proxy: None,
            routing_identity: String::new(),
            last_refresh_at_ms: None,
            account_updated_at_ms: 0,
            account_apply_seq: 0,
            cached_balance: None,
            cached_cache: None,
            status_refreshed_at_ms: 0,
            status_apply_seq: 0,
        }
    }
}

impl KiroRoutingEntry {
    pub(super) fn apply_seq(&self) -> u64 {
        self.account_apply_seq.max(self.status_apply_seq)
    }
}


/// Routing plane: keys, accounts, groups, proxy, channels.
#[derive(Debug, Clone, Default)]
pub struct RoutingPlane {
    /// Routing epoch.
    pub routing_epoch: u64,
    /// Last successful hydrate finish, Unix ms.
    pub hydrated_at_ms: i64,
    /// Last hydrate SQL start, Unix ms.
    pub last_hydrate_started_at_ms: i64,
    /// Keys by id.
    pub keys_by_id: HashMap<String, KeyDispatchEntry>,
    /// Keys by secret hash.
    pub keys_by_hash: HashMap<String, String>,
    /// Kiro accounts.
    pub kiro_accounts: HashMap<String, KiroRoutingEntry>,
    /// Group id → membership.
    pub groups_by_id: HashMap<String, GroupEntry>,
    /// Direct Anthropic channels.
    pub anthropic_channels: HashMap<String, AnthropicChannelEntry>,
    /// Latest runtime config used to stamp key policy.
    pub runtime: RuntimeConfigRecord,
    /// In-process apply sequence for the runtime config.
    pub runtime_apply_seq: u64,
    /// Merge-only tombstones.
    pub tombstones: HashMap<TombstoneKey, Tombstone>,
}

/// Full replica snapshot used by hydrate.
#[derive(Debug, Clone, Default)]
pub struct DispatchReplica {
    /// Routing plane.
    pub routing: RoutingPlane,
    /// Token plane.
    pub tokens: TokenPlane,
}
