//! Shared control-plane record types used by non-SQLite backends.

use llm_access_core::store::{self as core_store, AdminRuntimeConfig};
use serde::{Deserialize, Serialize};

/// Complete key state loaded from the control-plane store.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyBundle {
    /// API key row.
    pub key: KeyRecord,
    /// Route configuration row.
    pub route: KeyRouteConfig,
    /// Accumulated usage rollup row.
    pub rollup: KeyUsageRollup,
}

/// API key current-state row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRecord {
    /// Stable key id.
    pub key_id: String,
    /// Human-readable key name.
    pub name: String,
    /// Plaintext secret retained for source-compatible admin behavior.
    pub secret: String,
    /// SHA-256 hash of the bearer secret.
    pub key_hash: String,
    /// Key status.
    pub status: String,
    /// Provider type.
    pub provider_type: String,
    /// Client protocol family.
    pub protocol_family: String,
    /// Whether this key is public-visible.
    pub public_visible: bool,
    /// Billable quota limit.
    pub quota_billable_limit: i64,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// API key route configuration row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRouteConfig {
    /// Owning key id.
    pub key_id: String,
    /// Account route strategy.
    pub route_strategy: Option<String>,
    /// Fixed account name for fixed routing.
    pub fixed_account_name: Option<String>,
    /// JSON array of account names for auto routing.
    pub auto_account_names_json: Option<String>,
    /// Account group id selected by the key.
    pub account_group_id: Option<String>,
    /// Preferred Kiro scheduler pool when route strategy is automatic.
    pub preferred_pool_strategy: String,
    /// JSON object mapping public model names to upstream model names.
    pub model_name_map_json: Option<String>,
    /// JSON object mapping exact Kiro request-model names to account-group ids.
    pub kiro_model_group_preferences_json: Option<String>,
    /// JSON object mapping exact Kiro request-model names to direct channel
    /// names.
    pub kiro_model_channel_preferences_json: Option<String>,
    /// Optional per-key concurrency cap.
    pub request_max_concurrency: Option<i64>,
    /// Optional per-key pacing interval.
    pub request_min_start_interval_ms: Option<i64>,
    /// Whether keyword moderation blocks requests for this key.
    pub moderation_enabled: bool,
    /// Whether an AI-reviewed moderation rejection uses the global fallback.
    pub moderation_fallback_enabled: bool,
    /// Per-key managed-provider chain, independent of Codex accounts.
    pub codex_fallback: llm_access_core::store::CodexFallbackConfig,
    /// Cursor cache estimate in basis points; only fills missing upstream cache
    /// usage.
    pub cursor_cache_hit_rate_bps: u16,
    /// Selected reasoning effort; Each provider applies it according to
    /// `reasoning_mode`.
    pub reasoning_effort: llm_access_core::store::KeyReasoningEffort,
    /// How requests use the selected reasoning effort.
    pub reasoning_mode: llm_access_core::store::KeyReasoningMode,
    /// Whether Codex fast/priority requests are enabled for this key.
    pub codex_fast_enabled: bool,
    /// How this key handles Codex fast/priority service tiers.
    pub codex_fast_mode: llm_access_core::store::CodexFastMode,
    /// Whether model profiles may activate Responses Lite for this key.
    pub codex_responses_lite_enabled: bool,
    /// Remove encrypted replay state before upstream dispatch.
    pub codex_strip_encrypted_content: bool,
    /// Whether every Codex request should retain full request payloads.
    pub codex_full_request_logging_enabled: bool,
    /// Skip account RPM admission and accounting for this Codex key.
    pub codex_account_rpm_exempt: bool,
    /// Whether repeated fatal Codex session errors are rejected early.
    pub codex_strict_session_rejection_enabled: bool,
    /// Whether Codex image generation/edit requests are enabled through the
    /// standalone image gateway for this key.
    pub codex_image_generation_enabled: bool,
    /// Whether Codex image generation/edit requests are enabled directly
    /// through the main Codex API service for this key.
    pub codex_image_direct_generation_enabled: bool,
    /// Whether Kiro public request validation is enabled.
    pub kiro_request_validation_enabled: bool,
    /// Whether Kiro cache estimation is enabled.
    pub kiro_cache_estimation_enabled: bool,
    /// Whether zero-cache diagnostic capture is enabled.
    pub kiro_zero_cache_debug_enabled: bool,
    /// Whether every Kiro request should retain full request payloads.
    pub kiro_full_request_logging_enabled: bool,
    /// Whether Kiro Runtime policy refusals may retry once with another model.
    pub kiro_policy_fallback_enabled: bool,
    /// Public Kiro model selected for a policy-refusal retry.
    pub kiro_policy_fallback_model: String,
    /// Whether URL image/document sources should be fetched server-side.
    pub kiro_remote_media_resolution_enabled: bool,
    /// Whether recent Kiro latency metrics may influence route ordering.
    pub kiro_latency_routing_enabled: bool,
    /// Whether latest-user-turn Kiro probe review is enabled.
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
    /// Optional Kiro cache policy override JSON.
    pub kiro_cache_policy_override_json: Option<String>,
    /// Optional Kiro billable multiplier override JSON.
    pub kiro_billable_model_multipliers_override_json: Option<String>,
    /// Direct Anthropic upstream pool mode for Kiro keys.
    pub kiro_anthropic_upstream_pool_mode: String,
}

/// API key accumulated usage rollup row.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyUsageRollup {
    /// Owning key id.
    pub key_id: String,
    /// Accumulated uncached input tokens.
    pub input_uncached_tokens: i64,
    /// Accumulated cached input tokens.
    pub input_cached_tokens: i64,
    /// Accumulated output tokens.
    pub output_tokens: i64,
    /// Accumulated billable tokens.
    pub billable_tokens: i64,
    /// Accumulated credit usage.
    pub credit_total: f64,
    /// Number of events missing credit usage.
    pub credit_missing_events: i64,
    /// Accumulated Codex image-generation tokens reported by upstream.
    pub codex_image_usage_tokens: i64,
    /// Number of successful Codex image responses missing upstream usage.
    pub codex_image_usage_missing_events: i64,
    /// Last successful Codex image usage timestamp.
    pub codex_image_last_used_at_ms: Option<i64>,
    /// Last usage timestamp.
    pub last_used_at_ms: Option<i64>,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Runtime configuration row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeConfigRecord {
    #[serde(default, serialize_with = "serialize_fallback_services")]
    pub fallback_services: Vec<core_store::FallbackService>,
    /// Singleton id.
    pub id: String,
    /// Auth cache TTL in seconds.
    pub auth_cache_ttl_seconds: i64,
    /// Maximum request body size.
    pub max_request_body_bytes: i64,
    /// Deployment-wide rolling-minute inference admission budget.
    #[serde(default = "default_global_request_rpm_limit_record")]
    pub global_request_rpm_limit: i64,
    /// Account failure retry limit.
    pub account_failure_retry_limit: i64,
    /// Codex client version.
    pub codex_client_version: String,
    /// Account cooldown after a real Codex upstream error.
    #[serde(default = "default_codex_upstream_error_cooldown_seconds_i64")]
    pub codex_upstream_error_cooldown_seconds: i64,
    /// Default Kiro per-account concurrency.
    pub kiro_channel_max_concurrency: i64,
    /// Default Kiro per-account pacing interval.
    pub kiro_channel_min_start_interval_ms: i64,
    /// Codex minimum status refresh interval.
    pub codex_status_refresh_min_interval_seconds: i64,
    /// Codex maximum status refresh interval.
    pub codex_status_refresh_max_interval_seconds: i64,
    /// Codex per-account refresh jitter.
    pub codex_status_account_jitter_max_seconds: i64,
    /// Free Codex routing weight.
    pub codex_weight_free: i64,
    /// Plus Codex routing weight.
    pub codex_weight_plus: i64,
    /// Pro 5x Codex routing weight.
    pub codex_weight_pro5x: i64,
    /// Pro 20x Codex routing weight.
    pub codex_weight_pro20x: i64,
    /// Codex account-affinity toggle.
    #[serde(default = "default_codex_session_affinity_enabled")]
    pub codex_session_affinity_enabled: bool,
    /// Codex account-affinity LRU capacity.
    #[serde(default = "default_codex_session_affinity_max_entries_i64")]
    pub codex_session_affinity_max_entries: i64,
    /// Explicit Codex session-affinity TTL.
    #[serde(default = "default_codex_session_affinity_ttl_seconds_i64")]
    pub codex_session_affinity_ttl_seconds: i64,
    /// Body-prefix fallback affinity toggle.
    #[serde(default = "default_codex_fallback_affinity_enabled")]
    pub codex_fallback_affinity_enabled: bool,
    /// Body-prefix fallback affinity TTL.
    #[serde(default = "default_codex_fallback_affinity_ttl_seconds_i64")]
    pub codex_fallback_affinity_ttl_seconds: i64,
    /// Body-prefix fallback sample bytes.
    #[serde(default = "default_codex_fallback_affinity_prefix_bytes_i64")]
    pub codex_fallback_affinity_prefix_bytes: i64,
    /// Body-prefix fallback minimum body bytes.
    #[serde(default = "default_codex_fallback_affinity_min_body_bytes_i64")]
    pub codex_fallback_affinity_min_body_bytes: i64,
    /// Kiro minimum status refresh interval.
    pub kiro_status_refresh_min_interval_seconds: i64,
    /// Kiro maximum status refresh interval.
    pub kiro_status_refresh_max_interval_seconds: i64,
    /// Kiro per-account refresh jitter.
    pub kiro_status_account_jitter_max_seconds: i64,
    /// Process-wide AWS Bedrock authentication refresh concurrency.
    #[serde(default = "default_kiro_auth_refresh_max_concurrency_i64")]
    pub kiro_auth_refresh_max_concurrency: i64,
    /// AWS Bedrock authentication refresh concurrency per proxy egress.
    #[serde(default = "default_kiro_auth_refresh_per_proxy_max_concurrency_i64")]
    pub kiro_auth_refresh_per_proxy_max_concurrency: i64,
    /// Deadline for receiving Kiro upstream HTTP response headers.
    #[serde(default = "default_kiro_upstream_headers_timeout_ms_i64")]
    pub kiro_upstream_headers_timeout_ms: i64,
    /// Maximum silence between token-bearing Kiro response-stream events.
    #[serde(default = "default_kiro_stream_idle_timeout_ms_i64")]
    pub kiro_stream_idle_timeout_ms: i64,
    /// Account cooldown for throttling without an upstream retry hint.
    #[serde(default = "default_kiro_rate_limit_cooldown_seconds_i64")]
    pub kiro_rate_limit_cooldown_seconds: i64,
    /// Usage event flush batch size.
    pub usage_event_flush_batch_size: i64,
    /// Usage event flush interval.
    pub usage_event_flush_interval_seconds: i64,
    /// Usage event flush max buffer bytes.
    pub usage_event_flush_max_buffer_bytes: i64,
    /// DuckDB usage writer memory limit in MiB.
    pub duckdb_usage_memory_limit_mib: i64,
    /// DuckDB usage writer WAL checkpoint threshold in MiB.
    pub duckdb_usage_checkpoint_threshold_mib: i64,
    /// Number of recent days retained in DuckDB usage analytics.
    pub usage_analytics_retention_days: i64,
    /// Whether API workers write usage events to local journal files.
    pub usage_journal_enabled: bool,
    /// Maximum compressed journal file bytes before sealing.
    pub usage_journal_max_file_bytes: i64,
    /// Maximum journal file age before sealing.
    pub usage_journal_max_file_age_ms: i64,
    /// Maximum journal files retained on disk.
    pub usage_journal_max_files: i64,
    /// Target uncompressed bytes per journal block.
    pub usage_journal_block_target_uncompressed_bytes: i64,
    /// Maximum events per journal block.
    pub usage_journal_block_max_events: i64,
    /// Journal fsync interval in milliseconds.
    pub usage_journal_fsync_interval_ms: i64,
    /// Journal zstd compression level.
    pub usage_journal_zstd_level: i64,
    /// Worker lease age before claimed journals are recovered.
    pub usage_journal_consumer_lease_ms: i64,
    /// Whether corrupt journals are deleted rather than quarantined.
    pub usage_journal_delete_bad_files: bool,
    /// Worker query HTTP bind address.
    pub usage_query_bind_addr: String,
    /// Worker query base URL used by API-side compatibility routes.
    pub usage_query_base_url: String,
    /// Whether usage maintenance is enabled.
    pub usage_event_maintenance_enabled: bool,
    /// Usage maintenance interval.
    pub usage_event_maintenance_interval_seconds: i64,
    /// Heavy usage detail retention in days.
    pub usage_event_detail_retention_days: i64,
    /// Kiro cache k-models JSON.
    pub kiro_cache_kmodels_json: String,
    /// Kiro billable model multipliers JSON.
    pub kiro_billable_model_multipliers_json: String,
    /// Kiro cache policy JSON.
    pub kiro_cache_policy_json: String,
    /// Minimum request-side input tokens before trusting Kiro contextUsage.
    #[serde(default = "default_kiro_context_usage_min_request_tokens_i64")]
    pub kiro_context_usage_min_request_tokens: i64,
    /// Proactive auto-compaction trigger in counted input tokens; `0` disables.
    #[serde(default = "default_kiro_compact_trigger_tokens_i64")]
    pub kiro_compact_trigger_tokens: i64,
    /// Kiro prefix cache mode.
    pub kiro_prefix_cache_mode: String,
    /// Kiro prefix cache max tokens.
    pub kiro_prefix_cache_max_tokens: i64,
    /// Kiro prefix cache entry TTL.
    pub kiro_prefix_cache_entry_ttl_seconds: i64,
    /// Kiro conversation anchor max entries.
    pub kiro_conversation_anchor_max_entries: i64,
    /// Kiro conversation anchor TTL.
    pub kiro_conversation_anchor_ttl_seconds: i64,
    /// Whether the Kiro cache simulator persists snapshots to Valkey.
    #[serde(default = "default_kiro_cache_snapshot_enabled")]
    pub kiro_cache_snapshot_enabled: bool,
    /// Interval between Kiro cache snapshot flushes, in seconds.
    #[serde(default = "default_kiro_cache_snapshot_interval_seconds_i64")]
    pub kiro_cache_snapshot_interval_seconds: i64,
    /// Retention TTL applied to persisted Kiro cache snapshots, in seconds.
    #[serde(default = "default_kiro_cache_snapshot_ttl_seconds_i64")]
    pub kiro_cache_snapshot_ttl_seconds: i64,
    /// Snapshot prefix-token cap (0 = follow the live prefix-cache budget).
    #[serde(default = "default_kiro_cache_snapshot_max_tokens_i64")]
    pub kiro_cache_snapshot_max_tokens: i64,
    /// Snapshot anchor-entry cap (0 = follow the live anchor budget).
    #[serde(default = "default_kiro_cache_snapshot_max_anchor_entries_i64")]
    pub kiro_cache_snapshot_max_anchor_entries: i64,
    /// Dedicated Codex key id for Kiro thinking-guard review.
    #[serde(default)]
    pub kiro_thinking_guard_codex_key_id: Option<String>,
    /// Cursor-compatible service origin used after a reviewed moderation block.
    #[serde(default = "core_store::default_moderation_fallback_base_url")]
    pub moderation_fallback_base_url: String,
    /// API key sent only to the moderation fallback service.
    #[serde(default)]
    pub moderation_fallback_api_key: String,
    /// Model sent to the moderation fallback service.
    #[serde(default = "core_store::default_moderation_fallback_model")]
    pub moderation_fallback_model: String,
    /// Ordered follow-up targets, including their service credentials.
    #[serde(default)]
    pub moderation_fallback_additional_targets: Vec<core_store::ModerationFallbackTarget>,
    /// Classified Kiro thinking-guard phrases as JSON.
    #[serde(default = "default_kiro_thinking_guard_keywords_json")]
    pub kiro_thinking_guard_keywords_json: String,
    /// Kiro thinking-guard review timeout in milliseconds.
    #[serde(default = "default_kiro_thinking_guard_timeout_ms_i64")]
    pub kiro_thinking_guard_timeout_ms: i64,
    /// Chinese identity response template.
    #[serde(default = "core_store::default_kiro_thinking_guard_identity_response_zh")]
    pub kiro_thinking_guard_identity_response_zh: String,
    /// English identity response template.
    #[serde(default = "core_store::default_kiro_thinking_guard_identity_response_en")]
    pub kiro_thinking_guard_identity_response_en: String,
    /// Chinese prompt-exfiltration refusal.
    #[serde(default = "core_store::default_kiro_thinking_guard_refusal_response_zh")]
    pub kiro_thinking_guard_refusal_response_zh: String,
    /// English prompt-exfiltration refusal.
    #[serde(default = "core_store::default_kiro_thinking_guard_refusal_response_en")]
    pub kiro_thinking_guard_refusal_response_en: String,
    /// In-process dispatch replica budget in bytes.
    #[serde(default = "default_dispatch_cache_max_bytes_i64")]
    pub dispatch_cache_max_bytes: i64,
    /// Whether eligible Codex usage responses subtract the prompt allowance.
    #[serde(default = "default_codex_usage_pre_subtraction_enabled")]
    pub codex_usage_pre_subtraction_enabled: bool,
    /// Number of input tokens to subtract from eligible Codex usage responses.
    #[serde(default = "default_codex_usage_pre_subtraction_tokens_i64")]
    pub codex_usage_pre_subtraction_tokens: i64,
    /// Update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Codex account control-plane row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexAccountRecord {
    /// Account display name.
    pub account_name: String,
    /// Stable gateway-managed Codex installation identity.
    pub installation_id: String,
    /// Upstream account id when known.
    pub account_id: Option<String>,
    /// Account email when known.
    pub email: Option<String>,
    /// Runtime status.
    pub status: String,
    /// Persisted auth payload JSON.
    pub auth_json: String,
    /// Persisted settings JSON.
    pub settings_json: String,
    /// Last refresh timestamp.
    pub last_refresh_at_ms: Option<i64>,
    /// Last refresh or runtime error.
    pub last_error: Option<String>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

/// Kiro account control-plane row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KiroAccountRecord {
    /// Account display name.
    pub account_name: String,
    /// Kiro auth method.
    pub auth_method: String,
    /// Upstream account id when known.
    pub account_id: Option<String>,
    /// Kiro profile ARN when known.
    pub profile_arn: Option<String>,
    /// Upstream user id from usage limits when known.
    pub user_id: Option<String>,
    /// Runtime status.
    pub status: String,
    /// Persisted auth payload JSON.
    pub auth_json: String,
    /// Per-account concurrency cap.
    pub max_concurrency: Option<i64>,
    /// Rolling request starts allowed per minute.
    pub rpm_limit: i64,
    /// Per-account pacing interval.
    pub min_start_interval_ms: Option<i64>,
    /// Optional proxy config id.
    pub proxy_config_id: Option<String>,
    /// Last refresh timestamp.
    pub last_refresh_at_ms: Option<i64>,
    /// Last refresh or runtime error.
    pub last_error: Option<String>,
    /// Creation timestamp.
    pub created_at_ms: i64,
    /// Update timestamp.
    pub updated_at_ms: i64,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn default_kiro_context_usage_min_request_tokens_i64() -> i64 {
    core_store::DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS as i64
}

fn default_kiro_compact_trigger_tokens_i64() -> i64 {
    core_store::DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS as i64
}

fn default_kiro_upstream_headers_timeout_ms_i64() -> i64 {
    core_store::DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS as i64
}

fn default_kiro_rate_limit_cooldown_seconds_i64() -> i64 {
    core_store::default_kiro_rate_limit_cooldown_seconds() as i64
}

fn default_kiro_stream_idle_timeout_ms_i64() -> i64 {
    core_store::DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS as i64
}

fn default_kiro_auth_refresh_max_concurrency_i64() -> i64 {
    core_store::DEFAULT_KIRO_AUTH_REFRESH_MAX_CONCURRENCY as i64
}

fn default_kiro_auth_refresh_per_proxy_max_concurrency_i64() -> i64 {
    core_store::DEFAULT_KIRO_AUTH_REFRESH_PER_PROXY_MAX_CONCURRENCY as i64
}

fn default_dispatch_cache_max_bytes_i64() -> i64 {
    core_store::DEFAULT_DISPATCH_CACHE_MAX_BYTES as i64
}

fn default_codex_usage_pre_subtraction_enabled() -> bool {
    core_store::DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_ENABLED
}

fn default_codex_usage_pre_subtraction_tokens_i64() -> i64 {
    core_store::DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_TOKENS as i64
}

fn default_kiro_cache_snapshot_enabled() -> bool {
    core_store::DEFAULT_KIRO_CACHE_SNAPSHOT_ENABLED
}

fn default_kiro_cache_snapshot_interval_seconds_i64() -> i64 {
    core_store::DEFAULT_KIRO_CACHE_SNAPSHOT_INTERVAL_SECONDS as i64
}

fn default_kiro_cache_snapshot_ttl_seconds_i64() -> i64 {
    core_store::DEFAULT_KIRO_CACHE_SNAPSHOT_TTL_SECONDS as i64
}

fn default_kiro_cache_snapshot_max_tokens_i64() -> i64 {
    core_store::DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_TOKENS as i64
}

fn default_kiro_cache_snapshot_max_anchor_entries_i64() -> i64 {
    core_store::DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_ANCHOR_ENTRIES as i64
}

fn default_kiro_thinking_guard_keywords_json() -> String {
    serde_json::to_string(&core_store::default_kiro_thinking_guard_keywords())
        .expect("default Kiro thinking-guard keywords should serialize")
}

fn default_kiro_thinking_guard_timeout_ms_i64() -> i64 {
    core_store::default_kiro_thinking_guard_timeout_ms() as i64
}

fn default_codex_session_affinity_enabled() -> bool {
    core_store::DEFAULT_CODEX_SESSION_AFFINITY_ENABLED
}

fn default_codex_session_affinity_max_entries_i64() -> i64 {
    core_store::DEFAULT_CODEX_SESSION_AFFINITY_MAX_ENTRIES as i64
}

fn default_codex_session_affinity_ttl_seconds_i64() -> i64 {
    core_store::DEFAULT_CODEX_SESSION_AFFINITY_TTL_SECONDS as i64
}

fn default_codex_fallback_affinity_enabled() -> bool {
    core_store::DEFAULT_CODEX_FALLBACK_AFFINITY_ENABLED
}

fn default_codex_fallback_affinity_ttl_seconds_i64() -> i64 {
    core_store::DEFAULT_CODEX_FALLBACK_AFFINITY_TTL_SECONDS as i64
}

fn default_codex_fallback_affinity_prefix_bytes_i64() -> i64 {
    core_store::DEFAULT_CODEX_FALLBACK_AFFINITY_PREFIX_BYTES as i64
}

fn default_codex_fallback_affinity_min_body_bytes_i64() -> i64 {
    core_store::DEFAULT_CODEX_FALLBACK_AFFINITY_MIN_BODY_BYTES as i64
}

fn default_codex_upstream_error_cooldown_seconds_i64() -> i64 {
    core_store::DEFAULT_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS as i64
}

fn default_global_request_rpm_limit_record() -> i64 {
    core_store::default_global_request_rpm_limit() as i64
}

fn serialize_fallback_services<S: serde::Serializer>(
    services: &[core_store::FallbackService],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serde::Serialize::serialize(
        &services
            .iter()
            .map(core_store::FallbackService::storage_value)
            .collect::<Vec<_>>(),
        serializer,
    )
}

impl Default for RuntimeConfigRecord {
    fn default() -> Self {
        Self {
            fallback_services: Vec::new(),
            id: "default".to_string(),
            auth_cache_ttl_seconds: core_store::DEFAULT_AUTH_CACHE_TTL_SECONDS as i64,
            max_request_body_bytes: core_store::DEFAULT_MAX_REQUEST_BODY_BYTES as i64,
            global_request_rpm_limit: default_global_request_rpm_limit_record(),
            account_failure_retry_limit: core_store::DEFAULT_ACCOUNT_FAILURE_RETRY_LIMIT as i64,
            codex_client_version: core_store::DEFAULT_CODEX_CLIENT_VERSION.to_string(),
            codex_upstream_error_cooldown_seconds:
                default_codex_upstream_error_cooldown_seconds_i64(),
            kiro_channel_max_concurrency: core_store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY as i64,
            kiro_channel_min_start_interval_ms:
                core_store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS as i64,
            codex_status_refresh_min_interval_seconds:
                core_store::DEFAULT_CODEX_STATUS_REFRESH_MIN_INTERVAL_SECONDS as i64,
            codex_status_refresh_max_interval_seconds:
                core_store::DEFAULT_CODEX_STATUS_REFRESH_MAX_INTERVAL_SECONDS as i64,
            codex_status_account_jitter_max_seconds:
                core_store::DEFAULT_CODEX_STATUS_ACCOUNT_JITTER_MAX_SECONDS as i64,
            codex_weight_free: core_store::DEFAULT_CODEX_WEIGHT_FREE as i64,
            codex_weight_plus: core_store::DEFAULT_CODEX_WEIGHT_PLUS as i64,
            codex_weight_pro5x: core_store::DEFAULT_CODEX_WEIGHT_PRO5X as i64,
            codex_weight_pro20x: core_store::DEFAULT_CODEX_WEIGHT_PRO20X as i64,
            codex_session_affinity_enabled: default_codex_session_affinity_enabled(),
            codex_session_affinity_max_entries: default_codex_session_affinity_max_entries_i64(),
            codex_session_affinity_ttl_seconds: default_codex_session_affinity_ttl_seconds_i64(),
            codex_fallback_affinity_enabled: default_codex_fallback_affinity_enabled(),
            codex_fallback_affinity_ttl_seconds: default_codex_fallback_affinity_ttl_seconds_i64(),
            codex_fallback_affinity_prefix_bytes: default_codex_fallback_affinity_prefix_bytes_i64(
            ),
            codex_fallback_affinity_min_body_bytes:
                default_codex_fallback_affinity_min_body_bytes_i64(),
            kiro_status_refresh_min_interval_seconds:
                core_store::DEFAULT_KIRO_STATUS_REFRESH_MIN_INTERVAL_SECONDS as i64,
            kiro_status_refresh_max_interval_seconds:
                core_store::DEFAULT_KIRO_STATUS_REFRESH_MAX_INTERVAL_SECONDS as i64,
            kiro_status_account_jitter_max_seconds:
                core_store::DEFAULT_KIRO_STATUS_ACCOUNT_JITTER_MAX_SECONDS as i64,
            kiro_auth_refresh_max_concurrency: default_kiro_auth_refresh_max_concurrency_i64(),
            kiro_auth_refresh_per_proxy_max_concurrency:
                default_kiro_auth_refresh_per_proxy_max_concurrency_i64(),
            kiro_upstream_headers_timeout_ms: default_kiro_upstream_headers_timeout_ms_i64(),
            kiro_stream_idle_timeout_ms: default_kiro_stream_idle_timeout_ms_i64(),
            kiro_rate_limit_cooldown_seconds: default_kiro_rate_limit_cooldown_seconds_i64(),
            usage_event_flush_batch_size: core_store::DEFAULT_USAGE_EVENT_FLUSH_BATCH_SIZE as i64,
            usage_event_flush_interval_seconds:
                core_store::DEFAULT_USAGE_EVENT_FLUSH_INTERVAL_SECONDS as i64,
            usage_event_flush_max_buffer_bytes:
                core_store::DEFAULT_USAGE_EVENT_FLUSH_MAX_BUFFER_BYTES as i64,
            duckdb_usage_memory_limit_mib: core_store::DEFAULT_DUCKDB_USAGE_MEMORY_LIMIT_MIB as i64,
            duckdb_usage_checkpoint_threshold_mib:
                core_store::DEFAULT_DUCKDB_USAGE_CHECKPOINT_THRESHOLD_MIB as i64,
            usage_analytics_retention_days: core_store::DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS
                as i64,
            usage_journal_enabled: core_store::DEFAULT_USAGE_JOURNAL_ENABLED,
            usage_journal_max_file_bytes: core_store::DEFAULT_USAGE_JOURNAL_MAX_FILE_BYTES as i64,
            usage_journal_max_file_age_ms: core_store::DEFAULT_USAGE_JOURNAL_MAX_FILE_AGE_MS as i64,
            usage_journal_max_files: core_store::DEFAULT_USAGE_JOURNAL_MAX_FILES as i64,
            usage_journal_block_target_uncompressed_bytes:
                core_store::DEFAULT_USAGE_JOURNAL_BLOCK_TARGET_UNCOMPRESSED_BYTES as i64,
            usage_journal_block_max_events: core_store::DEFAULT_USAGE_JOURNAL_BLOCK_MAX_EVENTS
                as i64,
            usage_journal_fsync_interval_ms: core_store::DEFAULT_USAGE_JOURNAL_FSYNC_INTERVAL_MS
                as i64,
            usage_journal_zstd_level: core_store::DEFAULT_USAGE_JOURNAL_ZSTD_LEVEL,
            usage_journal_consumer_lease_ms: core_store::DEFAULT_USAGE_JOURNAL_CONSUMER_LEASE_MS
                as i64,
            usage_journal_delete_bad_files: core_store::DEFAULT_USAGE_JOURNAL_DELETE_BAD_FILES,
            usage_query_bind_addr: core_store::DEFAULT_USAGE_QUERY_BIND_ADDR.to_string(),
            usage_query_base_url: core_store::DEFAULT_USAGE_QUERY_BASE_URL.to_string(),
            usage_event_maintenance_enabled: core_store::DEFAULT_USAGE_EVENT_MAINTENANCE_ENABLED,
            usage_event_maintenance_interval_seconds:
                core_store::DEFAULT_USAGE_EVENT_MAINTENANCE_INTERVAL_SECONDS as i64,
            usage_event_detail_retention_days:
                core_store::DEFAULT_USAGE_EVENT_DETAIL_RETENTION_DAYS,
            kiro_cache_kmodels_json: core_store::default_kiro_cache_kmodels_json(),
            kiro_billable_model_multipliers_json:
                core_store::default_kiro_billable_model_multipliers_json(),
            kiro_cache_policy_json: core_store::default_kiro_cache_policy_json(),
            kiro_context_usage_min_request_tokens:
                default_kiro_context_usage_min_request_tokens_i64(),
            kiro_compact_trigger_tokens: default_kiro_compact_trigger_tokens_i64(),
            kiro_prefix_cache_mode: core_store::DEFAULT_KIRO_PREFIX_CACHE_MODE.to_string(),
            kiro_prefix_cache_max_tokens: core_store::DEFAULT_KIRO_PREFIX_CACHE_MAX_TOKENS as i64,
            kiro_prefix_cache_entry_ttl_seconds:
                core_store::DEFAULT_KIRO_PREFIX_CACHE_ENTRY_TTL_SECONDS as i64,
            kiro_conversation_anchor_max_entries:
                core_store::DEFAULT_KIRO_CONVERSATION_ANCHOR_MAX_ENTRIES as i64,
            kiro_conversation_anchor_ttl_seconds:
                core_store::DEFAULT_KIRO_CONVERSATION_ANCHOR_TTL_SECONDS as i64,
            kiro_cache_snapshot_enabled: default_kiro_cache_snapshot_enabled(),
            kiro_cache_snapshot_interval_seconds: default_kiro_cache_snapshot_interval_seconds_i64(
            ),
            kiro_cache_snapshot_ttl_seconds: default_kiro_cache_snapshot_ttl_seconds_i64(),
            kiro_cache_snapshot_max_tokens: default_kiro_cache_snapshot_max_tokens_i64(),
            kiro_cache_snapshot_max_anchor_entries:
                default_kiro_cache_snapshot_max_anchor_entries_i64(),
            kiro_thinking_guard_codex_key_id: None,
            moderation_fallback_base_url: core_store::default_moderation_fallback_base_url(),
            moderation_fallback_api_key: String::new(),
            moderation_fallback_model: core_store::default_moderation_fallback_model(),
            moderation_fallback_additional_targets: Vec::new(),
            kiro_thinking_guard_keywords_json: default_kiro_thinking_guard_keywords_json(),
            kiro_thinking_guard_timeout_ms: default_kiro_thinking_guard_timeout_ms_i64(),
            kiro_thinking_guard_identity_response_zh:
                core_store::default_kiro_thinking_guard_identity_response_zh(),
            kiro_thinking_guard_identity_response_en:
                core_store::default_kiro_thinking_guard_identity_response_en(),
            kiro_thinking_guard_refusal_response_zh:
                core_store::default_kiro_thinking_guard_refusal_response_zh(),
            kiro_thinking_guard_refusal_response_en:
                core_store::default_kiro_thinking_guard_refusal_response_en(),
            dispatch_cache_max_bytes: default_dispatch_cache_max_bytes_i64(),
            codex_usage_pre_subtraction_enabled: default_codex_usage_pre_subtraction_enabled(),
            codex_usage_pre_subtraction_tokens: default_codex_usage_pre_subtraction_tokens_i64(),
            updated_at_ms: now_ms(),
        }
    }
}

impl RuntimeConfigRecord {
    /// Convert the storage row into the admin response view.
    pub fn to_admin_runtime_config(&self) -> AdminRuntimeConfig {
        AdminRuntimeConfig {
            fallback_services: self.fallback_services.clone(),
            auth_cache_ttl_seconds: self.auth_cache_ttl_seconds as u64,
            max_request_body_bytes: self.max_request_body_bytes as u64,
            global_request_rpm_limit: self.global_request_rpm_limit as u64,
            account_failure_retry_limit: self.account_failure_retry_limit as u64,
            codex_client_version: self.codex_client_version.clone(),
            codex_upstream_error_cooldown_seconds: self.codex_upstream_error_cooldown_seconds
                as u64,
            codex_status_refresh_min_interval_seconds: self
                .codex_status_refresh_min_interval_seconds
                as u64,
            codex_status_refresh_max_interval_seconds: self
                .codex_status_refresh_max_interval_seconds
                as u64,
            codex_status_account_jitter_max_seconds: self.codex_status_account_jitter_max_seconds
                as u64,
            codex_weight_free: self.codex_weight_free as u64,
            codex_weight_plus: self.codex_weight_plus as u64,
            codex_weight_pro5x: self.codex_weight_pro5x as u64,
            codex_weight_pro20x: self.codex_weight_pro20x as u64,
            codex_session_affinity_enabled: self.codex_session_affinity_enabled,
            codex_session_affinity_max_entries: self.codex_session_affinity_max_entries as u64,
            codex_session_affinity_ttl_seconds: self.codex_session_affinity_ttl_seconds as u64,
            codex_fallback_affinity_enabled: self.codex_fallback_affinity_enabled,
            codex_fallback_affinity_ttl_seconds: self.codex_fallback_affinity_ttl_seconds as u64,
            codex_fallback_affinity_prefix_bytes: self.codex_fallback_affinity_prefix_bytes as u64,
            codex_fallback_affinity_min_body_bytes: self.codex_fallback_affinity_min_body_bytes
                as u64,
            kiro_status_refresh_min_interval_seconds: self.kiro_status_refresh_min_interval_seconds
                as u64,
            kiro_status_refresh_max_interval_seconds: self.kiro_status_refresh_max_interval_seconds
                as u64,
            kiro_status_account_jitter_max_seconds: self.kiro_status_account_jitter_max_seconds
                as u64,
            kiro_auth_refresh_max_concurrency: self.kiro_auth_refresh_max_concurrency as u64,
            kiro_auth_refresh_per_proxy_max_concurrency: self
                .kiro_auth_refresh_per_proxy_max_concurrency
                as u64,
            kiro_upstream_headers_timeout_ms: self.kiro_upstream_headers_timeout_ms as u64,
            kiro_stream_idle_timeout_ms: self.kiro_stream_idle_timeout_ms as u64,
            kiro_rate_limit_cooldown_seconds: self.kiro_rate_limit_cooldown_seconds as u64,
            usage_event_flush_batch_size: self.usage_event_flush_batch_size as u64,
            usage_event_flush_interval_seconds: self.usage_event_flush_interval_seconds as u64,
            usage_event_flush_max_buffer_bytes: self.usage_event_flush_max_buffer_bytes as u64,
            duckdb_usage_memory_limit_mib: self.duckdb_usage_memory_limit_mib as u64,
            duckdb_usage_checkpoint_threshold_mib: self.duckdb_usage_checkpoint_threshold_mib
                as u64,
            usage_analytics_retention_days: self.usage_analytics_retention_days as u64,
            usage_journal_enabled: self.usage_journal_enabled,
            usage_journal_max_file_bytes: self.usage_journal_max_file_bytes as u64,
            usage_journal_max_file_age_ms: self.usage_journal_max_file_age_ms as u64,
            usage_journal_max_files: self.usage_journal_max_files as u64,
            usage_journal_block_target_uncompressed_bytes: self
                .usage_journal_block_target_uncompressed_bytes
                as u64,
            usage_journal_block_max_events: self.usage_journal_block_max_events as u64,
            usage_journal_fsync_interval_ms: self.usage_journal_fsync_interval_ms as u64,
            usage_journal_zstd_level: self.usage_journal_zstd_level,
            usage_journal_consumer_lease_ms: self.usage_journal_consumer_lease_ms as u64,
            usage_journal_delete_bad_files: self.usage_journal_delete_bad_files,
            usage_query_bind_addr: self.usage_query_bind_addr.clone(),
            usage_query_base_url: self.usage_query_base_url.clone(),
            kiro_cache_kmodels_json: self.kiro_cache_kmodels_json.clone(),
            kiro_billable_model_multipliers_json: self.kiro_billable_model_multipliers_json.clone(),
            kiro_cache_policy_json: self.kiro_cache_policy_json.clone(),
            kiro_context_usage_min_request_tokens: self.kiro_context_usage_min_request_tokens
                as u64,
            kiro_compact_trigger_tokens: self.kiro_compact_trigger_tokens as u64,
            kiro_prefix_cache_mode: self.kiro_prefix_cache_mode.clone(),
            kiro_prefix_cache_max_tokens: self.kiro_prefix_cache_max_tokens as u64,
            kiro_prefix_cache_entry_ttl_seconds: self.kiro_prefix_cache_entry_ttl_seconds as u64,
            kiro_conversation_anchor_max_entries: self.kiro_conversation_anchor_max_entries as u64,
            kiro_conversation_anchor_ttl_seconds: self.kiro_conversation_anchor_ttl_seconds as u64,
            kiro_cache_snapshot_enabled: self.kiro_cache_snapshot_enabled,
            kiro_cache_snapshot_interval_seconds: self.kiro_cache_snapshot_interval_seconds as u64,
            kiro_cache_snapshot_ttl_seconds: self.kiro_cache_snapshot_ttl_seconds as u64,
            kiro_cache_snapshot_max_tokens: self.kiro_cache_snapshot_max_tokens as u64,
            kiro_cache_snapshot_max_anchor_entries: self.kiro_cache_snapshot_max_anchor_entries
                as u64,
            kiro_thinking_guard_codex_key_id: self.kiro_thinking_guard_codex_key_id.clone(),
            moderation_fallback_base_url: self.moderation_fallback_base_url.clone(),
            moderation_fallback_api_key: self.moderation_fallback_api_key.clone(),
            moderation_fallback_api_key_configured: !self.moderation_fallback_api_key.is_empty(),
            moderation_fallback_model: self.moderation_fallback_model.clone(),
            moderation_fallback_additional_targets: self
                .moderation_fallback_additional_targets
                .clone(),
            kiro_thinking_guard_keywords: serde_json::from_str(
                &self.kiro_thinking_guard_keywords_json,
            )
            .unwrap_or_else(|_| core_store::default_kiro_thinking_guard_keywords()),
            kiro_thinking_guard_timeout_ms: self.kiro_thinking_guard_timeout_ms as u64,
            kiro_thinking_guard_identity_response_zh: self
                .kiro_thinking_guard_identity_response_zh
                .clone(),
            kiro_thinking_guard_identity_response_en: self
                .kiro_thinking_guard_identity_response_en
                .clone(),
            kiro_thinking_guard_refusal_response_zh: self
                .kiro_thinking_guard_refusal_response_zh
                .clone(),
            kiro_thinking_guard_refusal_response_en: self
                .kiro_thinking_guard_refusal_response_en
                .clone(),
            dispatch_cache_max_bytes: self.dispatch_cache_max_bytes.max(0) as u64,
            codex_usage_pre_subtraction_enabled: self.codex_usage_pre_subtraction_enabled,
            codex_usage_pre_subtraction_tokens: self.codex_usage_pre_subtraction_tokens.max(0)
                as u64,
        }
    }

    /// Apply the admin-visible config fields and preserve internal-only fields.
    pub fn apply_admin_runtime_config(&mut self, config: &AdminRuntimeConfig) {
        self.fallback_services = config.fallback_services.clone();
        self.id = "default".to_string();
        self.auth_cache_ttl_seconds = config.auth_cache_ttl_seconds as i64;
        self.max_request_body_bytes = config.max_request_body_bytes as i64;
        self.global_request_rpm_limit = config.global_request_rpm_limit as i64;
        self.account_failure_retry_limit = config.account_failure_retry_limit as i64;
        self.codex_client_version = config.codex_client_version.clone();
        self.codex_upstream_error_cooldown_seconds =
            config.codex_upstream_error_cooldown_seconds as i64;
        self.codex_status_refresh_min_interval_seconds =
            config.codex_status_refresh_min_interval_seconds as i64;
        self.codex_status_refresh_max_interval_seconds =
            config.codex_status_refresh_max_interval_seconds as i64;
        self.codex_status_account_jitter_max_seconds =
            config.codex_status_account_jitter_max_seconds as i64;
        self.codex_weight_free = config.codex_weight_free as i64;
        self.codex_weight_plus = config.codex_weight_plus as i64;
        self.codex_weight_pro5x = config.codex_weight_pro5x as i64;
        self.codex_weight_pro20x = config.codex_weight_pro20x as i64;
        self.codex_session_affinity_enabled = config.codex_session_affinity_enabled;
        self.codex_session_affinity_max_entries = config.codex_session_affinity_max_entries as i64;
        self.codex_session_affinity_ttl_seconds = config.codex_session_affinity_ttl_seconds as i64;
        self.codex_fallback_affinity_enabled = config.codex_fallback_affinity_enabled;
        self.codex_fallback_affinity_ttl_seconds =
            config.codex_fallback_affinity_ttl_seconds as i64;
        self.codex_fallback_affinity_prefix_bytes =
            config.codex_fallback_affinity_prefix_bytes as i64;
        self.codex_fallback_affinity_min_body_bytes =
            config.codex_fallback_affinity_min_body_bytes as i64;
        self.kiro_status_refresh_min_interval_seconds =
            config.kiro_status_refresh_min_interval_seconds as i64;
        self.kiro_status_refresh_max_interval_seconds =
            config.kiro_status_refresh_max_interval_seconds as i64;
        self.kiro_status_account_jitter_max_seconds =
            config.kiro_status_account_jitter_max_seconds as i64;
        self.kiro_auth_refresh_max_concurrency = config.kiro_auth_refresh_max_concurrency as i64;
        self.kiro_auth_refresh_per_proxy_max_concurrency =
            config.kiro_auth_refresh_per_proxy_max_concurrency as i64;
        self.kiro_upstream_headers_timeout_ms = config.kiro_upstream_headers_timeout_ms as i64;
        self.kiro_stream_idle_timeout_ms = config.kiro_stream_idle_timeout_ms as i64;
        self.kiro_rate_limit_cooldown_seconds = config.kiro_rate_limit_cooldown_seconds as i64;
        self.usage_event_flush_batch_size = config.usage_event_flush_batch_size as i64;
        self.usage_event_flush_interval_seconds = config.usage_event_flush_interval_seconds as i64;
        self.usage_event_flush_max_buffer_bytes = config.usage_event_flush_max_buffer_bytes as i64;
        self.duckdb_usage_memory_limit_mib = config.duckdb_usage_memory_limit_mib as i64;
        self.duckdb_usage_checkpoint_threshold_mib =
            config.duckdb_usage_checkpoint_threshold_mib as i64;
        self.usage_analytics_retention_days = config.usage_analytics_retention_days as i64;
        self.usage_journal_enabled = config.usage_journal_enabled;
        self.usage_journal_max_file_bytes = config.usage_journal_max_file_bytes as i64;
        self.usage_journal_max_file_age_ms = config.usage_journal_max_file_age_ms as i64;
        self.usage_journal_max_files = config.usage_journal_max_files as i64;
        self.usage_journal_block_target_uncompressed_bytes =
            config.usage_journal_block_target_uncompressed_bytes as i64;
        self.usage_journal_block_max_events = config.usage_journal_block_max_events as i64;
        self.usage_journal_fsync_interval_ms = config.usage_journal_fsync_interval_ms as i64;
        self.usage_journal_zstd_level = config.usage_journal_zstd_level;
        self.usage_journal_consumer_lease_ms = config.usage_journal_consumer_lease_ms as i64;
        self.usage_journal_delete_bad_files = config.usage_journal_delete_bad_files;
        self.usage_query_bind_addr = config.usage_query_bind_addr.clone();
        self.usage_query_base_url = config.usage_query_base_url.clone();
        self.kiro_cache_kmodels_json = config.kiro_cache_kmodels_json.clone();
        self.kiro_billable_model_multipliers_json =
            config.kiro_billable_model_multipliers_json.clone();
        self.kiro_cache_policy_json = config.kiro_cache_policy_json.clone();
        self.kiro_context_usage_min_request_tokens =
            config.kiro_context_usage_min_request_tokens as i64;
        self.kiro_compact_trigger_tokens = config.kiro_compact_trigger_tokens as i64;
        self.kiro_prefix_cache_mode = config.kiro_prefix_cache_mode.clone();
        self.kiro_prefix_cache_max_tokens = config.kiro_prefix_cache_max_tokens as i64;
        self.kiro_prefix_cache_entry_ttl_seconds =
            config.kiro_prefix_cache_entry_ttl_seconds as i64;
        self.kiro_conversation_anchor_max_entries =
            config.kiro_conversation_anchor_max_entries as i64;
        self.kiro_conversation_anchor_ttl_seconds =
            config.kiro_conversation_anchor_ttl_seconds as i64;
        self.kiro_cache_snapshot_enabled = config.kiro_cache_snapshot_enabled;
        self.kiro_cache_snapshot_interval_seconds =
            config.kiro_cache_snapshot_interval_seconds as i64;
        self.kiro_cache_snapshot_ttl_seconds = config.kiro_cache_snapshot_ttl_seconds as i64;
        self.kiro_cache_snapshot_max_tokens = config.kiro_cache_snapshot_max_tokens as i64;
        self.kiro_cache_snapshot_max_anchor_entries =
            config.kiro_cache_snapshot_max_anchor_entries as i64;
        self.kiro_thinking_guard_codex_key_id = config.kiro_thinking_guard_codex_key_id.clone();
        self.moderation_fallback_base_url = config.moderation_fallback_base_url.clone();
        self.moderation_fallback_api_key = config.moderation_fallback_api_key.clone();
        self.moderation_fallback_model = config.moderation_fallback_model.clone();
        self.moderation_fallback_additional_targets =
            config.moderation_fallback_additional_targets.clone();
        self.kiro_thinking_guard_keywords_json =
            serde_json::to_string(&config.kiro_thinking_guard_keywords)
                .expect("Kiro thinking-guard keywords should serialize");
        self.kiro_thinking_guard_timeout_ms = config.kiro_thinking_guard_timeout_ms as i64;
        self.kiro_thinking_guard_identity_response_zh =
            config.kiro_thinking_guard_identity_response_zh.clone();
        self.kiro_thinking_guard_identity_response_en =
            config.kiro_thinking_guard_identity_response_en.clone();
        self.kiro_thinking_guard_refusal_response_zh =
            config.kiro_thinking_guard_refusal_response_zh.clone();
        self.kiro_thinking_guard_refusal_response_en =
            config.kiro_thinking_guard_refusal_response_en.clone();
        self.dispatch_cache_max_bytes = config.dispatch_cache_max_bytes as i64;
        self.codex_usage_pre_subtraction_enabled = config.codex_usage_pre_subtraction_enabled;
        self.codex_usage_pre_subtraction_tokens = config.codex_usage_pre_subtraction_tokens as i64;
        self.updated_at_ms = now_ms();
    }
}
