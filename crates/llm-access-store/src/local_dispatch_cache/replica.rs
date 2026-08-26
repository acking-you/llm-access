//! In-process routing and token planes plus monotonic merge.

use std::fmt;

use hashbrown::{HashMap, HashSet};
use llm_access_core::{
    provider::RouteStrategy,
    store::{
        default_kiro_pool_strategy, AdminKiroBalanceView, AdminKiroCacheView,
        AnthropicCacheHitRateLimit, AuthenticatedKey, CodexRateLimitStatus, ProviderProxyConfig,
        DEFAULT_KIRO_CHANNEL_RPM_LIMIT, DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
        DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS, PROVIDER_CODEX, PROVIDER_KIRO,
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
    /// Codex account name.
    CodexAccount(String),
    /// Account group id.
    Group(String),
    /// Anthropic upstream channel name.
    Channel(String),
    /// Kiro auth row (same name as the account).
    KiroAuth(String),
    /// Codex auth row (same name as the account).
    CodexAuth(String),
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
    /// Channel-row clock.
    pub updated_at_ms: i64,
    /// In-process apply sequence.
    pub apply_seq: u64,
}

/// Compare two (timestamp, seq) clocks. Equal timestamps use `apply_seq`.
pub(crate) fn clock_ge(a_ms: i64, a_seq: u64, b_ms: i64, b_seq: u64) -> bool {
    a_ms > b_ms || (a_ms == b_ms && a_seq >= b_seq)
}

fn clock_gt(a_ms: i64, a_seq: u64, b_ms: i64, b_seq: u64) -> bool {
    a_ms > b_ms || (a_ms == b_ms && a_seq > b_seq)
}

fn tombstone_blocks(tombstone: Option<&Tombstone>, row_updated_at_ms: i64, apply_seq: u64) -> bool {
    tombstone.is_some_and(|tombstone| {
        clock_ge(tombstone.deleted_at_ms, tombstone.apply_seq, row_updated_at_ms, apply_seq)
    })
}

fn insert_tombstone(
    tombstones: &mut HashMap<TombstoneKey, Tombstone>,
    key: TombstoneKey,
    incoming: Tombstone,
) {
    if tombstones.get(&key).is_none_or(|existing| {
        clock_ge(
            incoming.deleted_at_ms,
            incoming.apply_seq,
            existing.deleted_at_ms,
            existing.apply_seq,
        )
    }) {
        tombstones.insert(key, incoming);
    }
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

/// Token plane: Kiro and Codex auth JSON keyed by account name.
#[derive(Debug, Clone, Default)]
pub struct TokenPlane {
    /// Token epoch, incremented on a successful token merge/push.
    pub token_epoch: u64,
    /// Kiro auth JSON.
    pub kiro_auth: HashMap<String, TokenEntry>,
    /// Codex auth JSON.
    pub codex_auth: HashMap<String, TokenEntry>,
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
    /// `codex` or `kiro`.
    pub provider_type: String,
    /// Protocol family.
    pub protocol_family: String,
    /// Key status.
    pub status: String,
    /// Billable quota limit.
    pub quota_billable_limit: i64,
    /// Billable usage; merged with `max`, not the key-row clock.
    pub billable_tokens_used: i64,
    /// Responses Lite.
    pub codex_responses_lite_enabled: bool,
    /// Full Codex request logging.
    pub codex_full_request_logging_enabled: bool,
    /// Kiro thinking guard.
    pub kiro_thinking_guard_enabled: bool,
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
    /// Snapshot-level Kiro/Codex policy copied onto each candidate.
    pub policy: KeyRoutePolicy,
}

impl KeyDispatchEntry {
    pub(crate) fn authenticated_key(&self) -> AuthenticatedKey {
        AuthenticatedKey {
            key_id: self.key_id.clone(),
            key_name: self.key_name.clone(),
            provider_type: self.provider_type.clone(),
            protocol_family: self.protocol_family.clone(),
            status: self.status.clone(),
            quota_billable_limit: self.quota_billable_limit,
            billable_tokens_used: self.billable_tokens_used,
            codex_responses_lite_enabled: self.codex_responses_lite_enabled,
            codex_full_request_logging_enabled: self.codex_full_request_logging_enabled,
            kiro_thinking_guard_enabled: self.kiro_thinking_guard_enabled,
        }
    }

    pub(crate) fn route_strategy(&self) -> RouteStrategy {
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
    /// Moderation enabled.
    pub moderation_enabled: bool,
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
    /// Codex fast.
    pub codex_fast_enabled: bool,
    /// Strict session rejection.
    pub codex_strict_session_rejection_enabled: bool,
    /// Image generation.
    pub codex_image_generation_enabled: bool,
    /// Direct image generation.
    pub codex_image_direct_generation_enabled: bool,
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
            moderation_enabled: true,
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
            codex_fast_enabled: true,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: true,
            codex_image_direct_generation_enabled: false,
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
    fn apply_seq(&self) -> u64 {
        self.account_apply_seq.max(self.status_apply_seq)
    }
}

/// Codex account routing row.
#[derive(Debug, Clone)]
pub struct CodexRoutingEntry {
    /// Account name.
    pub account_name: String,
    /// Installation id.
    pub installation_id: String,
    /// Account id.
    pub account_id: Option<String>,
    /// Status.
    pub status: String,
    /// Map gpt-5.3-codex to Spark.
    pub map_gpt53_codex_to_spark: bool,
    /// Auth refresh enabled.
    pub auth_refresh_enabled: bool,
    /// Automatically clear a provider rate-limit state after recovery.
    pub auto_reset_rate_limit_enabled: bool,
    /// Remaining-percent threshold used by automatic reset.
    pub auto_reset_rate_limit_threshold_percent: u64,
    /// Weight tier.
    pub route_weight_tier: Option<String>,
    /// Concurrency.
    pub request_max_concurrency: Option<u64>,
    /// Min start interval.
    pub request_min_start_interval_ms: Option<u64>,
    /// RPM.
    pub request_rpm_limit: u64,
    /// Image generation.
    pub codex_image_generation_enabled: bool,
    /// Image concurrency.
    pub codex_image_generation_max_concurrency: u64,
    /// Last refresh.
    pub last_refresh_at_ms: Option<i64>,
    /// Last error.
    pub last_error: Option<String>,
    /// Access-token expiry when known.
    pub access_expires_at_ms: Option<i64>,
    /// Proxy.
    pub proxy: Option<ProviderProxyConfig>,
    /// Account-row clock.
    pub account_updated_at_ms: i64,
    /// Apply sequence.
    pub apply_seq: u64,
}

impl Default for CodexRoutingEntry {
    fn default() -> Self {
        Self {
            account_name: String::new(),
            installation_id: String::new(),
            account_id: None,
            status: llm_access_core::store::KEY_STATUS_ACTIVE.to_string(),
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: true,
            auto_reset_rate_limit_enabled: false,
            auto_reset_rate_limit_threshold_percent: 3,
            route_weight_tier: None,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            request_rpm_limit: llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            codex_image_generation_enabled: false,
            codex_image_generation_max_concurrency:
                llm_access_core::store::DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY,
            last_refresh_at_ms: None,
            last_error: None,
            access_expires_at_ms: None,
            proxy: None,
            account_updated_at_ms: 0,
            apply_seq: 0,
        }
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
    /// Codex accounts.
    pub codex_accounts: HashMap<String, CodexRoutingEntry>,
    /// Group id → membership.
    pub groups_by_id: HashMap<String, GroupEntry>,
    /// Direct Anthropic channels.
    pub anthropic_channels: HashMap<String, AnthropicChannelEntry>,
    /// Latest runtime config used to stamp key policy.
    pub runtime: RuntimeConfigRecord,
    /// In-process apply sequence for the runtime config.
    pub runtime_apply_seq: u64,
    /// Optional Codex rate-limit snapshot used to sort candidates.
    pub codex_rate_limit: Option<CodexRateLimitStatus>,
    /// In-process apply sequence for the Codex rate-limit snapshot.
    pub codex_rate_limit_apply_seq: u64,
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

fn apply_incoming_token(
    current: &mut HashMap<String, TokenEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    tombstone_key: TombstoneKey,
    name: String,
    incoming: TokenEntry,
) -> bool {
    if tombstone_blocks(tombstones.get(&tombstone_key), incoming.updated_at_ms, incoming.apply_seq)
    {
        return false;
    }
    match current.get(&name) {
        Some(existing)
            if clock_gt(
                existing.updated_at_ms,
                existing.apply_seq,
                incoming.updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            current.insert(name, incoming);
            return true;
        },
    }
    false
}

fn apply_incoming_kiro(
    current: &mut HashMap<String, KiroRoutingEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: KiroRoutingEntry,
) {
    let name = incoming.account_name.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::KiroAccount(name.clone())),
        incoming.account_updated_at_ms,
        incoming.account_apply_seq,
    ) {
        return;
    }
    match current.get(&name) {
        Some(existing) => {
            current.insert(name, merge_kiro_entry(existing, &incoming));
        },
        None => {
            current.insert(name, incoming);
        },
    }
}

fn merge_kiro_entry(current: &KiroRoutingEntry, incoming: &KiroRoutingEntry) -> KiroRoutingEntry {
    let mut merged = current.clone();
    if clock_ge(
        incoming.account_updated_at_ms,
        incoming.account_apply_seq,
        current.account_updated_at_ms,
        current.account_apply_seq,
    ) {
        merged.account_name = incoming.account_name.clone();
        merged.profile_arn = incoming.profile_arn.clone();
        merged.user_id = incoming.user_id.clone();
        merged.status = incoming.status.clone();
        merged.request_max_concurrency = incoming.request_max_concurrency;
        merged.request_rpm_limit = incoming.request_rpm_limit;
        merged.request_min_start_interval_ms = incoming.request_min_start_interval_ms;
        merged.last_error = incoming.last_error.clone();
        merged.disabled = incoming.disabled;
        merged.minimum_remaining_credits_before_block =
            incoming.minimum_remaining_credits_before_block;
        merged.manual_usage_limit = incoming.manual_usage_limit;
        merged.pool_strategy = incoming.pool_strategy.clone();
        merged.api_region = incoming.api_region.clone();
        merged.proxy = incoming.proxy.clone();
        merged.routing_identity = incoming.routing_identity.clone();
        merged.last_refresh_at_ms = incoming.last_refresh_at_ms;
        merged.account_updated_at_ms = incoming.account_updated_at_ms;
        merged.account_apply_seq = incoming.account_apply_seq;
    }
    if clock_ge(
        incoming.status_refreshed_at_ms,
        incoming.status_apply_seq,
        current.status_refreshed_at_ms,
        current.status_apply_seq,
    ) {
        merged.cached_balance = incoming.cached_balance.clone();
        merged.cached_cache = incoming.cached_cache.clone();
        merged.status_refreshed_at_ms = incoming.status_refreshed_at_ms;
        merged.status_apply_seq = incoming.status_apply_seq;
    }
    merged
}

fn apply_incoming_codex(
    current: &mut HashMap<String, CodexRoutingEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: CodexRoutingEntry,
) {
    let name = incoming.account_name.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::CodexAccount(name.clone())),
        incoming.account_updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match current.get(&name) {
        Some(existing)
            if clock_gt(
                existing.account_updated_at_ms,
                existing.apply_seq,
                incoming.account_updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            current.insert(name, incoming);
        },
    }
}

fn apply_incoming_group(
    groups: &mut HashMap<String, GroupEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    id: String,
    incoming: GroupEntry,
) {
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::Group(id.clone())),
        incoming.updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match groups.get(&id) {
        Some(existing)
            if clock_gt(
                existing.updated_at_ms,
                existing.apply_seq,
                incoming.updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            groups.insert(id, incoming);
        },
    }
}

fn apply_incoming_channel(
    channels: &mut HashMap<String, AnthropicChannelEntry>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: AnthropicChannelEntry,
) {
    let name = incoming.channel_name.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::Channel(name.clone())),
        incoming.updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match channels.get(&name) {
        Some(existing)
            if clock_gt(
                existing.updated_at_ms,
                existing.apply_seq,
                incoming.updated_at_ms,
                incoming.apply_seq,
            ) => {},
        _ => {
            channels.insert(name, incoming);
        },
    }
}

fn apply_incoming_key(
    keys_by_id: &mut HashMap<String, KeyDispatchEntry>,
    keys_by_hash: &mut HashMap<String, String>,
    tombstones: &HashMap<TombstoneKey, Tombstone>,
    incoming: KeyDispatchEntry,
) {
    let id = incoming.key_id.clone();
    if tombstone_blocks(
        tombstones.get(&TombstoneKey::KeyId(id.clone())),
        incoming.key_updated_at_ms,
        incoming.apply_seq,
    ) || tombstone_blocks(
        tombstones.get(&TombstoneKey::KeyHash(incoming.key_hash.clone())),
        incoming.key_updated_at_ms,
        incoming.apply_seq,
    ) {
        return;
    }
    match keys_by_id.get(&id) {
        Some(existing) => {
            let mut merged = if clock_ge(
                incoming.key_updated_at_ms,
                incoming.apply_seq,
                existing.key_updated_at_ms,
                existing.apply_seq,
            ) {
                incoming.clone()
            } else {
                existing.clone()
            };
            merged.billable_tokens_used = existing
                .billable_tokens_used
                .max(incoming.billable_tokens_used);
            if existing.key_hash != merged.key_hash
                && keys_by_hash
                    .get(&existing.key_hash)
                    .is_some_and(|mapped_id| mapped_id == &existing.key_id)
            {
                keys_by_hash.remove(&existing.key_hash);
            }
            keys_by_hash.insert(merged.key_hash.clone(), merged.key_id.clone());
            keys_by_id.insert(id, merged);
        },
        None => {
            keys_by_hash.insert(incoming.key_hash.clone(), incoming.key_id.clone());
            keys_by_id.insert(id, incoming);
        },
    }
}

// Request snapshots can live for up to 7.2 hours after deterministic TTL
// jitter. Keep deletion clocks slightly longer so a failed Valkey DEL *and*
// generation INCR cannot resurrect a stale key/account after a full hydrate.
const TOMBSTONE_RETENTION_MS: i64 = 8 * 60 * 60 * 1_000;

fn gc_tombstones(
    tombstones: &mut HashMap<TombstoneKey, Tombstone>,
    preserve_after_seq: u64,
    hydrated_at_ms: i64,
) {
    if hydrated_at_ms <= 0 {
        return;
    }
    let oldest_safe_ms = hydrated_at_ms.saturating_sub(TOMBSTONE_RETENTION_MS);
    tombstones.retain(|_, tombstone| {
        tombstone.apply_seq > preserve_after_seq || tombstone.deleted_at_ms >= oldest_safe_ms
    });
}

fn clear_confirmed_tombstone(
    tombstones: &mut HashMap<TombstoneKey, Tombstone>,
    key: TombstoneKey,
    preserve_after_seq: u64,
) {
    if tombstones
        .get(&key)
        .is_some_and(|tombstone| tombstone.apply_seq <= preserve_after_seq)
    {
        tombstones.remove(&key);
    }
}

/// Local sequences at or before the hydrate watermark describe mutations the
/// authoritative query must already include. Demote them before comparing
/// equal-millisecond rows, otherwise a local sequence would incorrectly beat
/// the final durable payload merely because Postgres rows carry sequence zero.
fn demote_confirmed_apply_sequences(current: &mut DispatchReplica, preserve_after_seq: u64) {
    for key in current.routing.keys_by_id.values_mut() {
        if key.apply_seq <= preserve_after_seq {
            key.apply_seq = 0;
        }
    }
    for account in current.routing.kiro_accounts.values_mut() {
        if account.account_apply_seq <= preserve_after_seq {
            account.account_apply_seq = 0;
        }
        if account.status_apply_seq <= preserve_after_seq {
            account.status_apply_seq = 0;
        }
    }
    for account in current.routing.codex_accounts.values_mut() {
        if account.apply_seq <= preserve_after_seq {
            account.apply_seq = 0;
        }
    }
    for group in current.routing.groups_by_id.values_mut() {
        if group.apply_seq <= preserve_after_seq {
            group.apply_seq = 0;
        }
    }
    for channel in current.routing.anthropic_channels.values_mut() {
        if channel.apply_seq <= preserve_after_seq {
            channel.apply_seq = 0;
        }
    }
    for token in current
        .tokens
        .kiro_auth
        .values_mut()
        .chain(current.tokens.codex_auth.values_mut())
    {
        if token.apply_seq <= preserve_after_seq {
            token.apply_seq = 0;
        }
    }
    if current.routing.runtime_apply_seq <= preserve_after_seq {
        current.routing.runtime_apply_seq = 0;
    }
}

/// Full-hydrate merge. The durable snapshot replaces old state while local
/// mutations committed after `preserve_after_seq` survive the async load.
///
/// ```text
/// capture seq N -> await Postgres -> lock writer -> merge snapshot
///                                      `-> preserve local seq > N only
/// ```
pub fn merge_hydrate_full(
    current: &mut DispatchReplica,
    incoming: DispatchReplica,
    hydrate_started_at_ms: i64,
    preserve_after_seq: u64,
) {
    demote_confirmed_apply_sequences(current, preserve_after_seq);
    // The Postgres snapshot is authoritative over mutations already committed
    // at its watermark. Only tombstones published while the async load was in
    // flight may reject rows in this snapshot. Older tombstones are retained
    // separately for stale Valkey lazy fills.
    let concurrent_tombstones = current
        .routing
        .tombstones
        .iter()
        .filter(|(_, tombstone)| tombstone.apply_seq > preserve_after_seq)
        .map(|(key, tombstone)| (key.clone(), *tombstone))
        .collect::<HashMap<_, _>>();
    let incoming_keys = incoming
        .routing
        .keys_by_id
        .values()
        .map(|key| (key.key_id.clone(), key.key_hash.clone()))
        .collect::<HashMap<_, _>>();
    for (_, key) in incoming.routing.keys_by_id {
        apply_incoming_key(
            &mut current.routing.keys_by_id,
            &mut current.routing.keys_by_hash,
            &concurrent_tombstones,
            key,
        );
    }
    current
        .routing
        .keys_by_id
        .retain(|id, entry| incoming_keys.contains_key(id) || entry.apply_seq > preserve_after_seq);
    current
        .routing
        .keys_by_hash
        .retain(|_, id| current.routing.keys_by_id.contains_key(id));

    let incoming_kiro: HashSet<String> = incoming.routing.kiro_accounts.keys().cloned().collect();
    for (_, account) in incoming.routing.kiro_accounts {
        apply_incoming_kiro(&mut current.routing.kiro_accounts, &concurrent_tombstones, account);
    }
    current.routing.kiro_accounts.retain(|name, entry| {
        incoming_kiro.contains(name) || entry.apply_seq() > preserve_after_seq
    });

    let incoming_codex: HashSet<String> = incoming.routing.codex_accounts.keys().cloned().collect();
    for (_, account) in incoming.routing.codex_accounts {
        apply_incoming_codex(&mut current.routing.codex_accounts, &concurrent_tombstones, account);
    }
    current.routing.codex_accounts.retain(|name, entry| {
        incoming_codex.contains(name) || entry.apply_seq > preserve_after_seq
    });

    let incoming_groups: HashSet<String> = incoming.routing.groups_by_id.keys().cloned().collect();
    for (id, group) in incoming.routing.groups_by_id {
        apply_incoming_group(&mut current.routing.groups_by_id, &concurrent_tombstones, id, group);
    }
    current
        .routing
        .groups_by_id
        .retain(|id, entry| incoming_groups.contains(id) || entry.apply_seq > preserve_after_seq);

    let incoming_channels: HashSet<String> = incoming
        .routing
        .anthropic_channels
        .keys()
        .cloned()
        .collect();
    for (_, channel) in incoming.routing.anthropic_channels {
        apply_incoming_channel(
            &mut current.routing.anthropic_channels,
            &concurrent_tombstones,
            channel,
        );
    }
    current.routing.anthropic_channels.retain(|name, entry| {
        incoming_channels.contains(name) || entry.apply_seq > preserve_after_seq
    });

    if clock_ge(
        incoming.routing.runtime.updated_at_ms,
        incoming.routing.runtime_apply_seq,
        current.routing.runtime.updated_at_ms,
        current.routing.runtime_apply_seq,
    ) {
        current.routing.runtime = incoming.routing.runtime;
        current.routing.runtime_apply_seq = incoming.routing.runtime_apply_seq;
    }
    if current.routing.codex_rate_limit_apply_seq <= preserve_after_seq {
        current.routing.codex_rate_limit = incoming.routing.codex_rate_limit;
        current.routing.codex_rate_limit_apply_seq = incoming.routing.codex_rate_limit_apply_seq;
    }

    let incoming_kiro_tokens = incoming
        .tokens
        .kiro_auth
        .keys()
        .cloned()
        .collect::<HashSet<_>>();
    let incoming_codex_tokens = incoming
        .tokens
        .codex_auth
        .keys()
        .cloned()
        .collect::<HashSet<_>>();

    // A row present in the authoritative snapshot confirms that every older
    // local delete for that identity has been superseded. Keep only deletes
    // committed after the watermark; those may not be visible to the query.
    for (key_id, key_hash) in &incoming_keys {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KeyId(key_id.clone()),
            preserve_after_seq,
        );
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KeyHash(key_hash.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_kiro {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAccount(name.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_codex {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAccount(name.clone()),
            preserve_after_seq,
        );
    }
    for group_id in &incoming_groups {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::Group(group_id.clone()),
            preserve_after_seq,
        );
    }
    for channel_name in &incoming_channels {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::Channel(channel_name.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_kiro_tokens {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAuth(name.clone()),
            preserve_after_seq,
        );
    }
    for name in &incoming_codex_tokens {
        clear_confirmed_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAuth(name.clone()),
            preserve_after_seq,
        );
    }

    gc_tombstones(
        &mut current.routing.tombstones,
        preserve_after_seq,
        incoming.routing.hydrated_at_ms,
    );
    current.routing.hydrated_at_ms = incoming
        .routing
        .hydrated_at_ms
        .max(current.routing.hydrated_at_ms);
    current.routing.last_hydrate_started_at_ms = hydrate_started_at_ms;
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);

    let token_count_before = current
        .tokens
        .kiro_auth
        .len()
        .saturating_add(current.tokens.codex_auth.len());
    let retained_tombstones =
        std::mem::replace(&mut current.routing.tombstones, concurrent_tombstones);
    merge_delta_tokens(current, incoming.tokens);
    current.routing.tombstones = retained_tombstones;
    current.tokens.kiro_auth.retain(|name, entry| {
        incoming_kiro_tokens.contains(name) || entry.apply_seq > preserve_after_seq
    });
    current.tokens.codex_auth.retain(|name, entry| {
        incoming_codex_tokens.contains(name) || entry.apply_seq > preserve_after_seq
    });
    let token_count_after = current
        .tokens
        .kiro_auth
        .len()
        .saturating_add(current.tokens.codex_auth.len());
    if token_count_after < token_count_before {
        current.tokens.token_epoch = current.tokens.token_epoch.saturating_add(1);
    }
}

/// Merge one request-path lazy fill using durable row clocks. Unlike mutation
/// write-through, lazy data must never receive a local apply sequence.
pub fn merge_lazy_slice(
    current: &mut DispatchReplica,
    key: KeyDispatchEntry,
    kiro: Vec<(KiroRoutingEntry, Option<TokenEntry>)>,
    codex: Vec<(CodexRoutingEntry, Option<TokenEntry>)>,
) {
    apply_incoming_key(
        &mut current.routing.keys_by_id,
        &mut current.routing.keys_by_hash,
        &current.routing.tombstones,
        key,
    );
    let mut tokens = TokenPlane::default();
    for (entry, token) in kiro {
        let name = entry.account_name.clone();
        apply_incoming_kiro(&mut current.routing.kiro_accounts, &current.routing.tombstones, entry);
        if let Some(token) = token {
            tokens.kiro_auth.insert(name, token);
        }
    }
    for (entry, token) in codex {
        let name = entry.account_name.clone();
        apply_incoming_codex(
            &mut current.routing.codex_accounts,
            &current.routing.tombstones,
            entry,
        );
        if let Some(token) = token {
            tokens.codex_auth.insert(name, token);
        }
    }
    merge_delta_tokens(current, tokens);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one locally reloaded key row.
pub fn merge_key_upsert(current: &mut DispatchReplica, key: KeyDispatchEntry) {
    apply_incoming_key(
        &mut current.routing.keys_by_id,
        &mut current.routing.keys_by_hash,
        &current.routing.tombstones,
        key,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply a key deletion only when its clock is not older than a concurrently
/// recreated row.
pub fn merge_key_delete(
    current: &mut DispatchReplica,
    key_id: &str,
    key_hash: &str,
    tombstone: Tombstone,
) {
    let delete_wins = current.routing.keys_by_id.get(key_id).is_none_or(|entry| {
        clock_ge(
            tombstone.deleted_at_ms,
            tombstone.apply_seq,
            entry.key_updated_at_ms,
            entry.apply_seq,
        )
    });
    if delete_wins {
        if let Some(entry) = current.routing.keys_by_id.remove(key_id) {
            if current
                .routing
                .keys_by_hash
                .get(&entry.key_hash)
                .is_some_and(|mapped_id| mapped_id == key_id)
            {
                current.routing.keys_by_hash.remove(&entry.key_hash);
            }
        }
        if current
            .routing
            .keys_by_hash
            .get(key_hash)
            .is_some_and(|mapped_id| mapped_id == key_id)
        {
            current.routing.keys_by_hash.remove(key_hash);
        }
    }
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::KeyId(key_id.to_string()),
        tombstone,
    );
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::KeyHash(key_hash.to_string()),
        tombstone,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one account-group row and fan its effective membership
/// out to keys that reference it.
pub fn merge_group_upsert(current: &mut DispatchReplica, id: String, group: GroupEntry) {
    apply_incoming_group(
        &mut current.routing.groups_by_id,
        &current.routing.tombstones,
        id.clone(),
        group,
    );
    if let Some(effective) = current.routing.groups_by_id.get(&id) {
        for key in current.routing.keys_by_id.values_mut() {
            if key.account_group_id.as_deref() == Some(id.as_str()) {
                key.selected_account_names = effective.account_names.clone();
            }
        }
    }
    refresh_all_model_group_preferences(&mut current.routing);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one direct Anthropic channel row.
pub fn merge_anthropic_channel_upsert(
    current: &mut DispatchReplica,
    channel: AnthropicChannelEntry,
) {
    apply_incoming_channel(
        &mut current.routing.anthropic_channels,
        &current.routing.tombstones,
        channel,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply a group deletion only when it is not older than a recreated row.
pub fn merge_group_delete(
    current: &mut DispatchReplica,
    provider: &str,
    group_id: &str,
    tombstone: Tombstone,
) {
    let delete_wins = current
        .routing
        .groups_by_id
        .get(group_id)
        .is_none_or(|entry| {
            clock_ge(
                tombstone.deleted_at_ms,
                tombstone.apply_seq,
                entry.updated_at_ms,
                entry.apply_seq,
            )
        });
    if delete_wins {
        current.routing.groups_by_id.remove(group_id);
        for key in current.routing.keys_by_id.values_mut() {
            if key.account_group_id.as_deref() == Some(group_id) {
                key.account_group_id = None;
                if key.route_strategy != "fixed" {
                    key.uses_default_account_pool = true;
                } else {
                    key.selected_account_names.clear();
                }
            }
        }
        fanout_selected_account_names(&mut current.routing, provider);
    }
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::Group(group_id.to_string()),
        tombstone,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply a channel deletion only when it is not older than a recreated row.
pub fn merge_anthropic_channel_delete(
    current: &mut DispatchReplica,
    channel_name: &str,
    tombstone: Tombstone,
) {
    let delete_wins = current
        .routing
        .anthropic_channels
        .get(channel_name)
        .is_none_or(|entry| {
            clock_ge(
                tombstone.deleted_at_ms,
                tombstone.apply_seq,
                entry.updated_at_ms,
                entry.apply_seq,
            )
        });
    if delete_wins {
        current.routing.anthropic_channels.remove(channel_name);
    }
    insert_tombstone(
        &mut current.routing.tombstones,
        TombstoneKey::Channel(channel_name.to_string()),
        tombstone,
    );
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one locally reloaded Kiro account and optional token.
pub fn merge_kiro_account_upsert(
    current: &mut DispatchReplica,
    entry: KiroRoutingEntry,
    token: Option<TokenEntry>,
) {
    let name = entry.account_name.clone();
    apply_incoming_kiro(&mut current.routing.kiro_accounts, &current.routing.tombstones, entry);
    let mut tokens = TokenPlane::default();
    if let Some(token) = token {
        tokens.kiro_auth.insert(name, token);
    }
    merge_delta_tokens(current, tokens);
    fanout_selected_account_names(&mut current.routing, PROVIDER_KIRO);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Monotonically merge one locally reloaded Codex account and optional token.
pub fn merge_codex_account_upsert(
    current: &mut DispatchReplica,
    entry: CodexRoutingEntry,
    token: Option<TokenEntry>,
) {
    let name = entry.account_name.clone();
    apply_incoming_codex(&mut current.routing.codex_accounts, &current.routing.tombstones, entry);
    let mut tokens = TokenPlane::default();
    if let Some(token) = token {
        tokens.codex_auth.insert(name, token);
    }
    merge_delta_tokens(current, tokens);
    fanout_selected_account_names(&mut current.routing, PROVIDER_CODEX);
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
}

/// Apply an account deletion independently to routing and token clocks. This
/// prevents a delayed delete callback from removing a concurrently recreated
/// account while still retaining the historical tombstone for stale fills.
pub fn merge_account_delete(
    current: &mut DispatchReplica,
    provider: &str,
    account_name: &str,
    tombstone: Tombstone,
) -> bool {
    let (route_removed, token_removed) = if provider_is_kiro(provider) {
        let route_delete_wins =
            current
                .routing
                .kiro_accounts
                .get(account_name)
                .is_none_or(|entry| {
                    clock_ge(
                        tombstone.deleted_at_ms,
                        tombstone.apply_seq,
                        entry.account_updated_at_ms,
                        entry.account_apply_seq,
                    )
                });
        let token_delete_wins = current
            .tokens
            .kiro_auth
            .get(account_name)
            .is_none_or(|entry| {
                clock_ge(
                    tombstone.deleted_at_ms,
                    tombstone.apply_seq,
                    entry.updated_at_ms,
                    entry.apply_seq,
                )
            });
        if route_delete_wins {
            current.routing.kiro_accounts.remove(account_name);
        }
        if token_delete_wins {
            current.tokens.kiro_auth.remove(account_name);
        }
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAccount(account_name.to_string()),
            tombstone,
        );
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::KiroAuth(account_name.to_string()),
            tombstone,
        );
        (route_delete_wins, token_delete_wins)
    } else if provider_is_codex(provider) {
        let route_delete_wins =
            current
                .routing
                .codex_accounts
                .get(account_name)
                .is_none_or(|entry| {
                    clock_ge(
                        tombstone.deleted_at_ms,
                        tombstone.apply_seq,
                        entry.account_updated_at_ms,
                        entry.apply_seq,
                    )
                });
        let token_delete_wins = current
            .tokens
            .codex_auth
            .get(account_name)
            .is_none_or(|entry| {
                clock_ge(
                    tombstone.deleted_at_ms,
                    tombstone.apply_seq,
                    entry.updated_at_ms,
                    entry.apply_seq,
                )
            });
        if route_delete_wins {
            current.routing.codex_accounts.remove(account_name);
        }
        if token_delete_wins {
            current.tokens.codex_auth.remove(account_name);
        }
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAccount(account_name.to_string()),
            tombstone,
        );
        insert_tombstone(
            &mut current.routing.tombstones,
            TombstoneKey::CodexAuth(account_name.to_string()),
            tombstone,
        );
        (route_delete_wins, token_delete_wins)
    } else {
        (false, false)
    };
    if route_removed {
        drop_account_from_selected_names(&mut current.routing, provider, account_name);
    }
    if token_removed {
        current.tokens.token_epoch = current.tokens.token_epoch.saturating_add(1);
    }
    current.routing.routing_epoch = current.routing.routing_epoch.saturating_add(1);
    token_removed
}

/// Delta merge: only keys present in `incoming`; never drop, never GC
/// tombstones.
pub fn merge_delta_tokens(current: &mut DispatchReplica, incoming: TokenPlane) {
    let mut changed = false;
    for (name, entry) in incoming.kiro_auth {
        changed |= apply_incoming_token(
            &mut current.tokens.kiro_auth,
            &current.routing.tombstones,
            TombstoneKey::KiroAuth(name.clone()),
            name,
            entry,
        );
    }
    for (name, entry) in incoming.codex_auth {
        let access_expires_at_ms =
            llm_access_core::store::codex_auth_access_token_expires_at_ms(&entry.auth_json);
        let token_applied = apply_incoming_token(
            &mut current.tokens.codex_auth,
            &current.routing.tombstones,
            TombstoneKey::CodexAuth(name.clone()),
            name.clone(),
            entry,
        );
        if token_applied {
            if let (Some(account), Some(expires)) =
                (current.routing.codex_accounts.get_mut(&name), access_expires_at_ms)
            {
                account.access_expires_at_ms = Some(expires);
            }
        }
        changed |= token_applied;
    }
    if changed {
        current.tokens.token_epoch = current.tokens.token_epoch.saturating_add(1);
    }
}

/// Expand a key's selected account names from the live replica maps.
pub fn expand_selected_account_names(
    routing: &RoutingPlane,
    provider: &str,
    strategy: &str,
    group_id: Option<&str>,
    fixed_account_name: Option<&str>,
    auto_account_names: &[String],
) -> Vec<String> {
    let mut default_pool = if provider_is_kiro(provider) {
        routing.kiro_accounts.keys().cloned().collect::<Vec<_>>()
    } else if provider_is_codex(provider) {
        routing.codex_accounts.keys().cloned().collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    default_pool.sort_unstable();
    match strategy {
        "fixed" => {
            if let Some(group_id) = group_id.filter(|value| !value.is_empty()) {
                routing
                    .groups_by_id
                    .get(group_id)
                    .map(|group| group.account_names.clone())
                    .filter(|names| names.len() == 1)
                    .unwrap_or_default()
            } else {
                fixed_account_name
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(|value| vec![value.to_string()])
                    .unwrap_or_default()
            }
        },
        _ => {
            if let Some(group_id) = group_id.filter(|value| !value.is_empty()) {
                if let Some(group) = routing.groups_by_id.get(group_id) {
                    if !group.account_names.is_empty() {
                        return group.account_names.clone();
                    }
                }
            }
            if !auto_account_names.is_empty() {
                return auto_account_names.to_vec();
            }
            default_pool
        },
    }
}

/// Recompute selected names for default-pool and grouped keys of one provider.
pub fn fanout_selected_account_names(routing: &mut RoutingPlane, provider: &str) {
    let mut default_pool = if provider_is_kiro(provider) {
        routing.kiro_accounts.keys().cloned().collect::<Vec<_>>()
    } else if provider_is_codex(provider) {
        routing.codex_accounts.keys().cloned().collect::<Vec<_>>()
    } else {
        return;
    };
    default_pool.sort_unstable();
    for key in routing.keys_by_id.values_mut() {
        if key.provider_type != provider {
            continue;
        }
        if let Some(group_id) = key.account_group_id.as_deref() {
            if let Some(group) = routing.groups_by_id.get(group_id) {
                key.selected_account_names = group.account_names.clone();
                refresh_model_group_preferences(key, &routing.groups_by_id);
                continue;
            }
        }
        if key.uses_default_account_pool {
            key.selected_account_names = default_pool.clone();
        }
        refresh_model_group_preferences(key, &routing.groups_by_id);
    }
}

fn refresh_all_model_group_preferences(routing: &mut RoutingPlane) {
    let groups = &routing.groups_by_id;
    for key in routing.keys_by_id.values_mut() {
        refresh_model_group_preferences(key, groups);
    }
}

fn refresh_model_group_preferences(
    key: &mut KeyDispatchEntry,
    groups: &HashMap<String, GroupEntry>,
) {
    let selected = key
        .selected_account_names
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    key.policy.model_group_preferred_account_names = key
        .policy
        .model_group_preference_group_ids
        .iter()
        .filter_map(|(model, group_id)| {
            let group = groups.get(group_id)?;
            let names = group
                .account_names
                .iter()
                .filter(|name| selected.contains(name.as_str()))
                .cloned()
                .collect::<Vec<_>>();
            Some((model.clone(), names))
        })
        .collect();
}

/// Drop a deleted account name from every key's selected set, then fan-out.
pub fn drop_account_from_selected_names(
    routing: &mut RoutingPlane,
    provider: &str,
    account_name: &str,
) {
    for key in routing.keys_by_id.values_mut() {
        if key.provider_type != provider {
            continue;
        }
        key.selected_account_names
            .retain(|name| name != account_name);
    }
    fanout_selected_account_names(routing, provider);
}

pub(crate) fn provider_is_kiro(provider: &str) -> bool {
    provider == PROVIDER_KIRO
}

pub(crate) fn provider_is_codex(provider: &str) -> bool {
    provider == PROVIDER_CODEX
}
