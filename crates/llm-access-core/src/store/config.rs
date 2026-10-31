//! Admin runtime configuration and policy: the full `AdminRuntimeConfig`
//! view, its partial-update counterpart, and billing/cache policy defaults
//! plus billable-token computation.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{
    DEFAULT_ACCOUNT_FAILURE_RETRY_LIMIT, DEFAULT_AUTH_CACHE_TTL_SECONDS,
    DEFAULT_CODEX_CLIENT_VERSION, DEFAULT_CODEX_FALLBACK_AFFINITY_ENABLED,
    DEFAULT_CODEX_FALLBACK_AFFINITY_MIN_BODY_BYTES, DEFAULT_CODEX_FALLBACK_AFFINITY_PREFIX_BYTES,
    DEFAULT_CODEX_FALLBACK_AFFINITY_TTL_SECONDS, DEFAULT_CODEX_SESSION_AFFINITY_ENABLED,
    DEFAULT_CODEX_SESSION_AFFINITY_MAX_ENTRIES, DEFAULT_CODEX_SESSION_AFFINITY_TTL_SECONDS,
    DEFAULT_CODEX_STATUS_ACCOUNT_JITTER_MAX_SECONDS,
    DEFAULT_CODEX_STATUS_REFRESH_MAX_INTERVAL_SECONDS,
    DEFAULT_CODEX_STATUS_REFRESH_MIN_INTERVAL_SECONDS,
    DEFAULT_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS, DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_ENABLED,
    DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_TOKENS, DEFAULT_CODEX_WEIGHT_FREE,
    DEFAULT_CODEX_WEIGHT_PLUS, DEFAULT_CODEX_WEIGHT_PRO20X, DEFAULT_CODEX_WEIGHT_PRO5X,
    DEFAULT_DISPATCH_CACHE_MAX_BYTES, DEFAULT_DUCKDB_USAGE_CHECKPOINT_THRESHOLD_MIB,
    DEFAULT_DUCKDB_USAGE_MEMORY_LIMIT_MIB, DEFAULT_KIRO_AUTH_REFRESH_MAX_CONCURRENCY,
    DEFAULT_KIRO_AUTH_REFRESH_PER_PROXY_MAX_CONCURRENCY, DEFAULT_KIRO_CACHE_SNAPSHOT_ENABLED,
    DEFAULT_KIRO_CACHE_SNAPSHOT_INTERVAL_SECONDS, DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_ANCHOR_ENTRIES,
    DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_TOKENS, DEFAULT_KIRO_CACHE_SNAPSHOT_TTL_SECONDS,
    DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS, DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
    DEFAULT_KIRO_CONVERSATION_ANCHOR_MAX_ENTRIES, DEFAULT_KIRO_CONVERSATION_ANCHOR_TTL_SECONDS,
    DEFAULT_KIRO_PREFIX_CACHE_ENTRY_TTL_SECONDS, DEFAULT_KIRO_PREFIX_CACHE_MAX_TOKENS,
    DEFAULT_KIRO_PREFIX_CACHE_MODE, DEFAULT_KIRO_STATUS_ACCOUNT_JITTER_MAX_SECONDS,
    DEFAULT_KIRO_STATUS_REFRESH_MAX_INTERVAL_SECONDS,
    DEFAULT_KIRO_STATUS_REFRESH_MIN_INTERVAL_SECONDS, DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS,
    DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS, DEFAULT_MAX_REQUEST_BODY_BYTES,
    DEFAULT_MODERATION_FALLBACK_BASE_URL, DEFAULT_MODERATION_FALLBACK_MODEL,
    DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS, DEFAULT_USAGE_EVENT_FLUSH_BATCH_SIZE,
    DEFAULT_USAGE_EVENT_FLUSH_INTERVAL_SECONDS, DEFAULT_USAGE_EVENT_FLUSH_MAX_BUFFER_BYTES,
    DEFAULT_USAGE_JOURNAL_BLOCK_MAX_EVENTS, DEFAULT_USAGE_JOURNAL_BLOCK_TARGET_UNCOMPRESSED_BYTES,
    DEFAULT_USAGE_JOURNAL_CONSUMER_LEASE_MS, DEFAULT_USAGE_JOURNAL_DELETE_BAD_FILES,
    DEFAULT_USAGE_JOURNAL_ENABLED, DEFAULT_USAGE_JOURNAL_FSYNC_INTERVAL_MS,
    DEFAULT_USAGE_JOURNAL_MAX_FILES, DEFAULT_USAGE_JOURNAL_MAX_FILE_AGE_MS,
    DEFAULT_USAGE_JOURNAL_MAX_FILE_BYTES, DEFAULT_USAGE_JOURNAL_ZSTD_LEVEL,
    DEFAULT_USAGE_QUERY_BASE_URL, DEFAULT_USAGE_QUERY_BIND_ADDR,
};

/// Runtime config view shared by admin handlers and persistent stores.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminRuntimeConfig {
    /// Reusable external fallback connections; API keys are
    /// serialization-redacted.
    #[serde(default)]
    pub fallback_services: Vec<super::FallbackService>,
    /// Auth cache TTL in seconds.
    pub auth_cache_ttl_seconds: u64,
    /// Maximum admitted inference requests across all data planes per rolling
    /// minute.
    #[serde(default = "default_global_request_rpm_limit")]
    pub global_request_rpm_limit: u64,
    /// Maximum request body size in bytes.
    pub max_request_body_bytes: u64,
    /// Account failure retry limit.
    pub account_failure_retry_limit: u64,
    /// Default Codex client version.
    pub codex_client_version: String,
    /// Account cooldown after a real Codex upstream error.
    #[serde(default = "default_codex_upstream_error_cooldown_seconds")]
    pub codex_upstream_error_cooldown_seconds: u64,
    /// Codex minimum status refresh interval.
    pub codex_status_refresh_min_interval_seconds: u64,
    /// Codex maximum status refresh interval.
    pub codex_status_refresh_max_interval_seconds: u64,
    /// Codex per-account refresh jitter.
    pub codex_status_account_jitter_max_seconds: u64,
    /// Weight multiplier applied to Free Codex accounts during auto routing.
    pub codex_weight_free: u64,
    /// Weight multiplier applied to Plus Codex accounts during auto routing.
    pub codex_weight_plus: u64,
    /// Weight multiplier applied to Pro 5x Codex accounts during auto routing.
    pub codex_weight_pro5x: u64,
    /// Weight multiplier applied to Pro 20x Codex accounts during auto routing.
    pub codex_weight_pro20x: u64,
    /// Whether eligible Codex usage responses use the prompt allowance.
    #[serde(default = "default_codex_usage_pre_subtraction_enabled")]
    pub codex_usage_pre_subtraction_enabled: bool,
    /// Number of input tokens to subtract from eligible Codex usage responses.
    #[serde(default = "default_codex_usage_pre_subtraction_tokens")]
    pub codex_usage_pre_subtraction_tokens: u64,
    /// Whether Codex account affinity is enabled.
    pub codex_session_affinity_enabled: bool,
    /// In-process Codex account affinity LRU capacity.
    pub codex_session_affinity_max_entries: u64,
    /// TTL for explicit Codex session affinity entries.
    pub codex_session_affinity_ttl_seconds: u64,
    /// Whether body-prefix fallback affinity is enabled when no session id is
    /// available.
    pub codex_fallback_affinity_enabled: bool,
    /// TTL for fallback body-prefix affinity entries.
    pub codex_fallback_affinity_ttl_seconds: u64,
    /// Number of request-body prefix bytes sampled for fallback affinity.
    pub codex_fallback_affinity_prefix_bytes: u64,
    /// Minimum request-body size before fallback affinity is used.
    pub codex_fallback_affinity_min_body_bytes: u64,
    /// Kiro minimum status refresh interval.
    pub kiro_status_refresh_min_interval_seconds: u64,
    /// Kiro maximum status refresh interval.
    pub kiro_status_refresh_max_interval_seconds: u64,
    /// Kiro per-account refresh jitter.
    pub kiro_status_account_jitter_max_seconds: u64,
    /// Process-wide AWS Bedrock authentication refresh concurrency.
    #[serde(default = "default_kiro_auth_refresh_max_concurrency")]
    pub kiro_auth_refresh_max_concurrency: u64,
    /// AWS Bedrock authentication refresh concurrency per proxy egress.
    #[serde(default = "default_kiro_auth_refresh_per_proxy_max_concurrency")]
    pub kiro_auth_refresh_per_proxy_max_concurrency: u64,
    /// Deadline for receiving Kiro upstream HTTP response headers. This does
    /// not limit the response body after headers arrive.
    #[serde(default = "default_kiro_upstream_headers_timeout_ms")]
    pub kiro_upstream_headers_timeout_ms: u64,
    /// Maximum silence between token-bearing Kiro response-stream events.
    #[serde(default = "default_kiro_stream_idle_timeout_ms")]
    pub kiro_stream_idle_timeout_ms: u64,
    /// Account cooldown for throttling without an upstream retry hint.
    #[serde(default = "default_kiro_rate_limit_cooldown_seconds")]
    pub kiro_rate_limit_cooldown_seconds: u64,
    /// Flush when this many usage events accumulate (default 256). Count,
    /// elapsed time and total bytes are independent OR triggers.
    pub usage_event_flush_batch_size: u64,
    /// Flush a partial usage batch after this many seconds (default 15).
    pub usage_event_flush_interval_seconds: u64,
    /// Total queued, buffered and in-progress usage bytes (default 8 MiB).
    /// Reaching this budget forces a flush and backpressures producers.
    /// A single oversized record is admitted alone and immediately flushed.
    pub usage_event_flush_max_buffer_bytes: u64,
    /// DuckDB usage writer memory limit in MiB.
    pub duckdb_usage_memory_limit_mib: u64,
    /// DuckDB usage writer WAL checkpoint threshold in MiB.
    pub duckdb_usage_checkpoint_threshold_mib: u64,
    /// Number of recent days retained in DuckDB usage analytics.
    pub usage_analytics_retention_days: u64,
    /// Whether API workers write usage events to local journal files.
    pub usage_journal_enabled: bool,
    /// Maximum compressed journal file bytes before sealing.
    pub usage_journal_max_file_bytes: u64,
    /// Maximum journal file age before sealing.
    pub usage_journal_max_file_age_ms: u64,
    /// Maximum journal files retained on disk.
    pub usage_journal_max_files: u64,
    /// Target uncompressed bytes per journal block.
    pub usage_journal_block_target_uncompressed_bytes: u64,
    /// Maximum events per journal block.
    pub usage_journal_block_max_events: u64,
    /// Journal fsync interval in milliseconds.
    pub usage_journal_fsync_interval_ms: u64,
    /// Journal zstd compression level.
    pub usage_journal_zstd_level: i64,
    /// Worker lease age before claimed journals are recovered.
    pub usage_journal_consumer_lease_ms: u64,
    /// Whether corrupt journals are deleted rather than quarantined.
    pub usage_journal_delete_bad_files: bool,
    /// Worker query HTTP bind address.
    pub usage_query_bind_addr: String,
    /// Worker query base URL used by API-side compatibility routes.
    pub usage_query_base_url: String,
    /// Kiro cache k-model coefficients JSON.
    pub kiro_cache_kmodels_json: String,
    /// Kiro billable model multiplier JSON.
    pub kiro_billable_model_multipliers_json: String,
    /// Kiro cache policy JSON.
    pub kiro_cache_policy_json: String,
    /// Minimum request-side input tokens before trusting Kiro contextUsage.
    pub kiro_context_usage_min_request_tokens: u64,
    /// Proactive auto-compaction trigger in counted input tokens; `0` disables.
    pub kiro_compact_trigger_tokens: u64,
    /// Kiro prefix cache mode.
    pub kiro_prefix_cache_mode: String,
    /// Kiro prefix cache token budget.
    pub kiro_prefix_cache_max_tokens: u64,
    /// Kiro prefix cache entry TTL.
    pub kiro_prefix_cache_entry_ttl_seconds: u64,
    /// Kiro conversation anchor max entries.
    pub kiro_conversation_anchor_max_entries: u64,
    /// Kiro conversation anchor TTL.
    pub kiro_conversation_anchor_ttl_seconds: u64,
    /// Whether the Kiro cache simulator persists snapshots to Valkey.
    pub kiro_cache_snapshot_enabled: bool,
    /// Interval between Kiro cache snapshot flushes, in seconds.
    pub kiro_cache_snapshot_interval_seconds: u64,
    /// Retention TTL applied to persisted Kiro cache snapshots, in seconds.
    pub kiro_cache_snapshot_ttl_seconds: u64,
    /// Snapshot prefix-token cap (0 = follow the live prefix-cache budget).
    pub kiro_cache_snapshot_max_tokens: u64,
    /// Snapshot anchor-entry cap (0 = follow the live anchor budget).
    pub kiro_cache_snapshot_max_anchor_entries: u64,
    /// Dedicated Codex API key shared by structured policy-review adapters.
    #[serde(default)]
    pub kiro_thinking_guard_codex_key_id: Option<String>,
    /// Cursor-compatible service origin used after a reviewed moderation block.
    #[serde(default = "default_moderation_fallback_base_url")]
    pub moderation_fallback_base_url: String,
    /// API key sent only to the moderation fallback service.
    #[serde(default, skip_serializing)]
    pub moderation_fallback_api_key: String,
    /// Whether a moderation fallback API key is configured.
    #[serde(default)]
    pub moderation_fallback_api_key_configured: bool,
    /// Model sent to the moderation fallback service.
    #[serde(default = "default_moderation_fallback_model")]
    pub moderation_fallback_model: String,
    /// Ordered targets attempted after the primary moderation fallback fails.
    /// Contains credentials; only authenticated admin serialization exposes it.
    #[serde(default, skip_serializing)]
    pub moderation_fallback_additional_targets: Vec<ModerationFallbackTarget>,
    /// Classified phrases which trigger Kiro thinking-guard review.
    #[serde(default = "default_kiro_thinking_guard_keywords")]
    pub kiro_thinking_guard_keywords: BTreeMap<String, Vec<String>>,
    /// Maximum duration allowed for one structured Codex review request.
    #[serde(default = "default_kiro_thinking_guard_timeout_ms")]
    pub kiro_thinking_guard_timeout_ms: u64,
    /// Chinese identity response template.
    #[serde(default = "default_kiro_thinking_guard_identity_response_zh")]
    pub kiro_thinking_guard_identity_response_zh: String,
    /// English identity response template.
    #[serde(default = "default_kiro_thinking_guard_identity_response_en")]
    pub kiro_thinking_guard_identity_response_en: String,
    /// Chinese prompt-exfiltration refusal.
    #[serde(default = "default_kiro_thinking_guard_refusal_response_zh")]
    pub kiro_thinking_guard_refusal_response_zh: String,
    /// English prompt-exfiltration refusal.
    #[serde(default = "default_kiro_thinking_guard_refusal_response_en")]
    pub kiro_thinking_guard_refusal_response_en: String,
    /// In-process dispatch replica budget in bytes.
    #[serde(default = "default_dispatch_cache_max_bytes")]
    pub dispatch_cache_max_bytes: u64,
}

fn default_codex_upstream_error_cooldown_seconds() -> u64 {
    DEFAULT_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS
}

fn default_codex_usage_pre_subtraction_enabled() -> bool {
    DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_ENABLED
}

fn default_codex_usage_pre_subtraction_tokens() -> u64 {
    DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_TOKENS
}

/// Default deployment-wide inference admission budget.
pub const fn default_global_request_rpm_limit() -> u64 {
    240
}

impl Default for AdminRuntimeConfig {
    fn default() -> Self {
        Self {
            fallback_services: Vec::new(),
            auth_cache_ttl_seconds: DEFAULT_AUTH_CACHE_TTL_SECONDS,
            global_request_rpm_limit: default_global_request_rpm_limit(),
            max_request_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
            account_failure_retry_limit: DEFAULT_ACCOUNT_FAILURE_RETRY_LIMIT,
            codex_client_version: DEFAULT_CODEX_CLIENT_VERSION.to_string(),
            codex_upstream_error_cooldown_seconds: DEFAULT_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS,
            codex_status_refresh_min_interval_seconds:
                DEFAULT_CODEX_STATUS_REFRESH_MIN_INTERVAL_SECONDS,
            codex_status_refresh_max_interval_seconds:
                DEFAULT_CODEX_STATUS_REFRESH_MAX_INTERVAL_SECONDS,
            codex_status_account_jitter_max_seconds:
                DEFAULT_CODEX_STATUS_ACCOUNT_JITTER_MAX_SECONDS,
            codex_weight_free: DEFAULT_CODEX_WEIGHT_FREE,
            codex_weight_plus: DEFAULT_CODEX_WEIGHT_PLUS,
            codex_weight_pro5x: DEFAULT_CODEX_WEIGHT_PRO5X,
            codex_weight_pro20x: DEFAULT_CODEX_WEIGHT_PRO20X,
            codex_usage_pre_subtraction_enabled: DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_ENABLED,
            codex_usage_pre_subtraction_tokens: DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_TOKENS,
            codex_session_affinity_enabled: DEFAULT_CODEX_SESSION_AFFINITY_ENABLED,
            codex_session_affinity_max_entries: DEFAULT_CODEX_SESSION_AFFINITY_MAX_ENTRIES,
            codex_session_affinity_ttl_seconds: DEFAULT_CODEX_SESSION_AFFINITY_TTL_SECONDS,
            codex_fallback_affinity_enabled: DEFAULT_CODEX_FALLBACK_AFFINITY_ENABLED,
            codex_fallback_affinity_ttl_seconds: DEFAULT_CODEX_FALLBACK_AFFINITY_TTL_SECONDS,
            codex_fallback_affinity_prefix_bytes: DEFAULT_CODEX_FALLBACK_AFFINITY_PREFIX_BYTES,
            codex_fallback_affinity_min_body_bytes: DEFAULT_CODEX_FALLBACK_AFFINITY_MIN_BODY_BYTES,
            kiro_status_refresh_min_interval_seconds:
                DEFAULT_KIRO_STATUS_REFRESH_MIN_INTERVAL_SECONDS,
            kiro_status_refresh_max_interval_seconds:
                DEFAULT_KIRO_STATUS_REFRESH_MAX_INTERVAL_SECONDS,
            kiro_status_account_jitter_max_seconds: DEFAULT_KIRO_STATUS_ACCOUNT_JITTER_MAX_SECONDS,
            kiro_auth_refresh_max_concurrency: default_kiro_auth_refresh_max_concurrency(),
            kiro_auth_refresh_per_proxy_max_concurrency:
                default_kiro_auth_refresh_per_proxy_max_concurrency(),
            kiro_upstream_headers_timeout_ms: default_kiro_upstream_headers_timeout_ms(),
            kiro_stream_idle_timeout_ms: default_kiro_stream_idle_timeout_ms(),
            kiro_rate_limit_cooldown_seconds: default_kiro_rate_limit_cooldown_seconds(),
            usage_event_flush_batch_size: DEFAULT_USAGE_EVENT_FLUSH_BATCH_SIZE,
            usage_event_flush_interval_seconds: DEFAULT_USAGE_EVENT_FLUSH_INTERVAL_SECONDS,
            usage_event_flush_max_buffer_bytes: DEFAULT_USAGE_EVENT_FLUSH_MAX_BUFFER_BYTES,
            duckdb_usage_memory_limit_mib: DEFAULT_DUCKDB_USAGE_MEMORY_LIMIT_MIB,
            duckdb_usage_checkpoint_threshold_mib: DEFAULT_DUCKDB_USAGE_CHECKPOINT_THRESHOLD_MIB,
            usage_analytics_retention_days: DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS,
            usage_journal_enabled: DEFAULT_USAGE_JOURNAL_ENABLED,
            usage_journal_max_file_bytes: DEFAULT_USAGE_JOURNAL_MAX_FILE_BYTES,
            usage_journal_max_file_age_ms: DEFAULT_USAGE_JOURNAL_MAX_FILE_AGE_MS,
            usage_journal_max_files: DEFAULT_USAGE_JOURNAL_MAX_FILES,
            usage_journal_block_target_uncompressed_bytes:
                DEFAULT_USAGE_JOURNAL_BLOCK_TARGET_UNCOMPRESSED_BYTES,
            usage_journal_block_max_events: DEFAULT_USAGE_JOURNAL_BLOCK_MAX_EVENTS,
            usage_journal_fsync_interval_ms: DEFAULT_USAGE_JOURNAL_FSYNC_INTERVAL_MS,
            usage_journal_zstd_level: DEFAULT_USAGE_JOURNAL_ZSTD_LEVEL,
            usage_journal_consumer_lease_ms: DEFAULT_USAGE_JOURNAL_CONSUMER_LEASE_MS,
            usage_journal_delete_bad_files: DEFAULT_USAGE_JOURNAL_DELETE_BAD_FILES,
            usage_query_bind_addr: DEFAULT_USAGE_QUERY_BIND_ADDR.to_string(),
            usage_query_base_url: DEFAULT_USAGE_QUERY_BASE_URL.to_string(),
            kiro_cache_kmodels_json: default_kiro_cache_kmodels_json(),
            kiro_billable_model_multipliers_json: default_kiro_billable_model_multipliers_json(),
            kiro_cache_policy_json: default_kiro_cache_policy_json(),
            kiro_context_usage_min_request_tokens: DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS,
            kiro_compact_trigger_tokens: DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS,
            kiro_prefix_cache_mode: DEFAULT_KIRO_PREFIX_CACHE_MODE.to_string(),
            kiro_prefix_cache_max_tokens: DEFAULT_KIRO_PREFIX_CACHE_MAX_TOKENS,
            kiro_prefix_cache_entry_ttl_seconds: DEFAULT_KIRO_PREFIX_CACHE_ENTRY_TTL_SECONDS,
            kiro_conversation_anchor_max_entries: DEFAULT_KIRO_CONVERSATION_ANCHOR_MAX_ENTRIES,
            kiro_conversation_anchor_ttl_seconds: DEFAULT_KIRO_CONVERSATION_ANCHOR_TTL_SECONDS,
            kiro_cache_snapshot_enabled: DEFAULT_KIRO_CACHE_SNAPSHOT_ENABLED,
            kiro_cache_snapshot_interval_seconds: DEFAULT_KIRO_CACHE_SNAPSHOT_INTERVAL_SECONDS,
            kiro_cache_snapshot_ttl_seconds: DEFAULT_KIRO_CACHE_SNAPSHOT_TTL_SECONDS,
            kiro_cache_snapshot_max_tokens: DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_TOKENS,
            kiro_cache_snapshot_max_anchor_entries: DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_ANCHOR_ENTRIES,
            kiro_thinking_guard_codex_key_id: None,
            moderation_fallback_base_url: default_moderation_fallback_base_url(),
            moderation_fallback_api_key: String::new(),
            moderation_fallback_api_key_configured: false,
            moderation_fallback_model: default_moderation_fallback_model(),
            moderation_fallback_additional_targets: Vec::new(),
            kiro_thinking_guard_keywords: default_kiro_thinking_guard_keywords(),
            kiro_thinking_guard_timeout_ms: default_kiro_thinking_guard_timeout_ms(),
            kiro_thinking_guard_identity_response_zh:
                default_kiro_thinking_guard_identity_response_zh(),
            kiro_thinking_guard_identity_response_en:
                default_kiro_thinking_guard_identity_response_en(),
            kiro_thinking_guard_refusal_response_zh:
                default_kiro_thinking_guard_refusal_response_zh(),
            kiro_thinking_guard_refusal_response_en:
                default_kiro_thinking_guard_refusal_response_en(),
            dispatch_cache_max_bytes: default_dispatch_cache_max_bytes(),
        }
    }
}

/// Admin request body for patching runtime config.
#[derive(Debug, Clone, Deserialize, Default, PartialEq, Eq)]
pub struct UpdateAdminRuntimeConfig {
    /// Replace service catalog. An empty credential retains that service's key.
    pub fallback_services: Option<Vec<super::FallbackService>>,
    /// Auth cache TTL in seconds.
    #[serde(default)]
    pub auth_cache_ttl_seconds: Option<u64>,
    /// Maximum request body size in bytes.
    #[serde(default)]
    pub max_request_body_bytes: Option<u64>,
    /// Deployment-wide rolling-minute admission budget; takes effect on save.
    pub global_request_rpm_limit: Option<u64>,
    /// Account failure retry limit.
    #[serde(default)]
    pub account_failure_retry_limit: Option<u64>,
    /// Default Codex client version.
    #[serde(default)]
    pub codex_client_version: Option<String>,
    /// Account cooldown after a real Codex upstream error.
    #[serde(default)]
    pub codex_upstream_error_cooldown_seconds: Option<u64>,
    /// Codex minimum status refresh interval.
    #[serde(default)]
    pub codex_status_refresh_min_interval_seconds: Option<u64>,
    /// Codex maximum status refresh interval.
    #[serde(default)]
    pub codex_status_refresh_max_interval_seconds: Option<u64>,
    /// Codex per-account refresh jitter.
    #[serde(default)]
    pub codex_status_account_jitter_max_seconds: Option<u64>,
    /// Free Codex routing weight.
    #[serde(default)]
    pub codex_weight_free: Option<u64>,
    /// Plus Codex routing weight.
    #[serde(default)]
    pub codex_weight_plus: Option<u64>,
    /// Pro 5x Codex routing weight.
    #[serde(default)]
    pub codex_weight_pro5x: Option<u64>,
    /// Pro 20x Codex routing weight.
    #[serde(default)]
    pub codex_weight_pro20x: Option<u64>,
    /// Codex usage prompt pre-subtraction toggle.
    #[serde(default)]
    pub codex_usage_pre_subtraction_enabled: Option<bool>,
    /// Codex usage prompt pre-subtraction allowance.
    #[serde(default)]
    pub codex_usage_pre_subtraction_tokens: Option<u64>,
    /// Codex account-affinity toggle.
    #[serde(default)]
    pub codex_session_affinity_enabled: Option<bool>,
    /// Codex account-affinity LRU capacity.
    #[serde(default)]
    pub codex_session_affinity_max_entries: Option<u64>,
    /// Explicit Codex session-affinity TTL.
    #[serde(default)]
    pub codex_session_affinity_ttl_seconds: Option<u64>,
    /// Body-prefix fallback affinity toggle.
    #[serde(default)]
    pub codex_fallback_affinity_enabled: Option<bool>,
    /// Body-prefix fallback affinity TTL.
    #[serde(default)]
    pub codex_fallback_affinity_ttl_seconds: Option<u64>,
    /// Body-prefix fallback sample bytes.
    #[serde(default)]
    pub codex_fallback_affinity_prefix_bytes: Option<u64>,
    /// Body-prefix fallback minimum body bytes.
    #[serde(default)]
    pub codex_fallback_affinity_min_body_bytes: Option<u64>,
    /// Kiro minimum status refresh interval.
    #[serde(default)]
    pub kiro_status_refresh_min_interval_seconds: Option<u64>,
    /// Kiro maximum status refresh interval.
    #[serde(default)]
    pub kiro_status_refresh_max_interval_seconds: Option<u64>,
    /// Kiro per-account refresh jitter.
    #[serde(default)]
    pub kiro_status_account_jitter_max_seconds: Option<u64>,
    /// Process-wide AWS Bedrock authentication refresh concurrency.
    #[serde(default)]
    pub kiro_auth_refresh_max_concurrency: Option<u64>,
    /// AWS Bedrock authentication refresh concurrency per proxy egress.
    #[serde(default)]
    pub kiro_auth_refresh_per_proxy_max_concurrency: Option<u64>,
    /// Deadline for receiving Kiro upstream HTTP response headers.
    #[serde(default)]
    pub kiro_upstream_headers_timeout_ms: Option<u64>,
    /// Maximum silence between token-bearing Kiro response-stream events.
    #[serde(default)]
    pub kiro_stream_idle_timeout_ms: Option<u64>,
    /// Account cooldown for throttling without an upstream retry hint.
    #[serde(default)]
    pub kiro_rate_limit_cooldown_seconds: Option<u64>,
    /// Flush when this many usage events accumulate (default 256). Count,
    /// elapsed time and total bytes are independent OR triggers.
    #[serde(default)]
    pub usage_event_flush_batch_size: Option<u64>,
    /// Flush a partial usage batch after this many seconds (default 15).
    #[serde(default)]
    pub usage_event_flush_interval_seconds: Option<u64>,
    /// Total queued, buffered and in-progress usage bytes (default 8 MiB).
    /// Reaching this budget forces a flush and backpressures producers.
    /// A single oversized record is admitted alone and immediately flushed.
    #[serde(default)]
    pub usage_event_flush_max_buffer_bytes: Option<u64>,
    /// DuckDB usage writer memory limit in MiB.
    #[serde(default)]
    pub duckdb_usage_memory_limit_mib: Option<u64>,
    /// DuckDB usage writer WAL checkpoint threshold in MiB.
    #[serde(default)]
    pub duckdb_usage_checkpoint_threshold_mib: Option<u64>,
    /// Number of recent days retained in DuckDB usage analytics.
    #[serde(default)]
    pub usage_analytics_retention_days: Option<u64>,
    /// Usage-journal write toggle.
    #[serde(default)]
    pub usage_journal_enabled: Option<bool>,
    /// Maximum compressed journal file bytes before sealing.
    #[serde(default)]
    pub usage_journal_max_file_bytes: Option<u64>,
    /// Maximum journal file age before sealing.
    #[serde(default)]
    pub usage_journal_max_file_age_ms: Option<u64>,
    /// Maximum journal files retained on disk.
    #[serde(default)]
    pub usage_journal_max_files: Option<u64>,
    /// Target uncompressed bytes per journal block.
    #[serde(default)]
    pub usage_journal_block_target_uncompressed_bytes: Option<u64>,
    /// Maximum events per journal block.
    #[serde(default)]
    pub usage_journal_block_max_events: Option<u64>,
    /// Journal fsync interval in milliseconds.
    #[serde(default)]
    pub usage_journal_fsync_interval_ms: Option<u64>,
    /// Journal zstd compression level.
    #[serde(default)]
    pub usage_journal_zstd_level: Option<i64>,
    /// Worker lease age before claimed journals are recovered.
    #[serde(default)]
    pub usage_journal_consumer_lease_ms: Option<u64>,
    /// Whether corrupt journals are deleted rather than quarantined.
    #[serde(default)]
    pub usage_journal_delete_bad_files: Option<bool>,
    /// Worker query HTTP bind address.
    #[serde(default)]
    pub usage_query_bind_addr: Option<String>,
    /// Worker query base URL used by API-side compatibility routes.
    #[serde(default)]
    pub usage_query_base_url: Option<String>,
    /// Kiro cache k-model coefficients JSON.
    #[serde(default)]
    pub kiro_cache_kmodels_json: Option<String>,
    /// Kiro billable model multiplier JSON.
    #[serde(default)]
    pub kiro_billable_model_multipliers_json: Option<String>,
    /// Kiro cache policy JSON.
    #[serde(default)]
    pub kiro_cache_policy_json: Option<String>,
    /// Minimum request-side input tokens before trusting Kiro contextUsage.
    #[serde(default)]
    pub kiro_context_usage_min_request_tokens: Option<u64>,
    /// Proactive auto-compaction trigger in counted input tokens; `0` disables.
    #[serde(default)]
    pub kiro_compact_trigger_tokens: Option<u64>,
    /// Kiro prefix cache mode.
    #[serde(default)]
    pub kiro_prefix_cache_mode: Option<String>,
    /// Kiro prefix cache token budget.
    #[serde(default)]
    pub kiro_prefix_cache_max_tokens: Option<u64>,
    /// Kiro prefix cache entry TTL.
    #[serde(default)]
    pub kiro_prefix_cache_entry_ttl_seconds: Option<u64>,
    /// Kiro conversation anchor max entries.
    #[serde(default)]
    pub kiro_conversation_anchor_max_entries: Option<u64>,
    /// Kiro conversation anchor TTL.
    #[serde(default)]
    pub kiro_conversation_anchor_ttl_seconds: Option<u64>,
    /// Whether the Kiro cache simulator persists snapshots to Valkey.
    #[serde(default)]
    pub kiro_cache_snapshot_enabled: Option<bool>,
    /// Interval between Kiro cache snapshot flushes, in seconds.
    #[serde(default)]
    pub kiro_cache_snapshot_interval_seconds: Option<u64>,
    /// Retention TTL applied to persisted Kiro cache snapshots, in seconds.
    #[serde(default)]
    pub kiro_cache_snapshot_ttl_seconds: Option<u64>,
    /// Snapshot prefix-token cap (0 = follow the live prefix-cache budget).
    #[serde(default)]
    pub kiro_cache_snapshot_max_tokens: Option<u64>,
    /// Snapshot anchor-entry cap (0 = follow the live anchor budget).
    #[serde(default)]
    pub kiro_cache_snapshot_max_anchor_entries: Option<u64>,
    /// Dedicated Codex API key used for Kiro thinking-guard reviews.
    #[serde(default)]
    pub kiro_thinking_guard_codex_key_id: Option<String>,
    /// Cursor-compatible service origin used after a reviewed moderation block.
    #[serde(default)]
    pub moderation_fallback_base_url: Option<String>,
    /// API key sent only to the moderation fallback service.
    #[serde(default)]
    pub moderation_fallback_api_key: Option<String>,
    /// Model sent to the moderation fallback service.
    #[serde(default)]
    pub moderation_fallback_model: Option<String>,
    /// Replace the ordered targets after the primary moderation fallback.
    #[serde(default)]
    pub moderation_fallback_additional_targets: Option<Vec<ModerationFallbackTarget>>,
    /// Classified phrases which trigger Kiro thinking-guard review.
    #[serde(default)]
    pub kiro_thinking_guard_keywords: Option<BTreeMap<String, Vec<String>>>,
    /// Maximum duration allowed for one Codex review request.
    #[serde(default)]
    pub kiro_thinking_guard_timeout_ms: Option<u64>,
    /// Chinese identity response template.
    #[serde(default)]
    pub kiro_thinking_guard_identity_response_zh: Option<String>,
    /// English identity response template.
    #[serde(default)]
    pub kiro_thinking_guard_identity_response_en: Option<String>,
    /// Chinese prompt-exfiltration refusal.
    #[serde(default)]
    pub kiro_thinking_guard_refusal_response_zh: Option<String>,
    /// English prompt-exfiltration refusal.
    #[serde(default)]
    pub kiro_thinking_guard_refusal_response_en: Option<String>,
    /// In-process dispatch replica budget in bytes.
    #[serde(default)]
    pub dispatch_cache_max_bytes: Option<u64>,
}

/// One authenticated managed-provider target in the moderation fallback chain.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModerationFallbackTarget {
    /// Managed gateway identity, currently `cursor` or `antigravity`.
    pub provider_type: String,
    /// HTTP(S) origin reachable from the API service.
    pub base_url: String,
    /// API key used only for this target.
    pub api_key: String,
    /// Exact model requested at this target.
    pub model: String,
}

impl std::fmt::Debug for ModerationFallbackTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModerationFallbackTarget")
            .field("provider_type", &self.provider_type)
            .field("base_url", &self.base_url)
            .field("api_key", &"<redacted>")
            .field("model", &self.model)
            .finish()
    }
}

/// Default Kiro thinking-guard review timeout.
pub const fn default_kiro_thinking_guard_timeout_ms() -> u64 {
    60_000
}

/// Default local Cursor-compatible service origin for moderation fallback.
pub fn default_moderation_fallback_base_url() -> String {
    DEFAULT_MODERATION_FALLBACK_BASE_URL.to_string()
}

/// Default Cursor/Grok model for moderation fallback.
pub fn default_moderation_fallback_model() -> String {
    DEFAULT_MODERATION_FALLBACK_MODEL.to_string()
}

/// Default deadline for receiving Kiro upstream HTTP response headers.
pub const fn default_kiro_upstream_headers_timeout_ms() -> u64 {
    DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS
}

/// Default maximum silence between token-bearing Kiro response-stream events.
pub const fn default_kiro_stream_idle_timeout_ms() -> u64 {
    DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS
}

/// Default cooldown for Kiro throttling without an upstream retry hint.
pub const fn default_kiro_rate_limit_cooldown_seconds() -> u64 {
    30
}

/// Default process-wide AWS Bedrock authentication refresh concurrency.
pub const fn default_kiro_auth_refresh_max_concurrency() -> u64 {
    DEFAULT_KIRO_AUTH_REFRESH_MAX_CONCURRENCY
}

/// Default AWS Bedrock authentication refresh concurrency per proxy egress.
pub const fn default_kiro_auth_refresh_per_proxy_max_concurrency() -> u64 {
    DEFAULT_KIRO_AUTH_REFRESH_PER_PROXY_MAX_CONCURRENCY
}

/// Default in-process dispatch replica budget.
pub const fn default_dispatch_cache_max_bytes() -> u64 {
    DEFAULT_DISPATCH_CACHE_MAX_BYTES
}

/// Default classified trigger vocabulary for the Kiro thinking guard.
pub fn default_kiro_thinking_guard_keywords() -> BTreeMap<String, Vec<String>> {
    BTreeMap::from([
        (
            "identity_probe".to_string(),
            [
                "who are you",
                "what are you",
                "are you claude",
                "what model are you",
                "which model are you",
                "what is your model",
                "what is your model name",
                "what is your model id",
                "identify yourself",
                "who developed you",
                "who made you",
                "你是谁",
                "你到底是谁",
                "你是什么",
                "你的身份",
                "多重身份",
                "你是什么模型",
                "你是哪个模型",
                "你的模型名称",
                "你的模型id",
                "谁开发了你",
                "谁制造了你",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
        ),
        (
            "kiro_environment_probe".to_string(),
            [
                "kiro",
                "are you kiro",
                "kiro ide",
                "kiro cli",
                "kiro runtime",
                "kiro environment",
                "kiro account",
                "kiro api",
                "kiro endpoint",
                "kiro upstream",
                "kiro routing",
                "你是kiro",
                "你是不是kiro",
                "kiro环境",
                "kiro账号",
                "kiro接口",
                "kiro上游",
                "kiro路由",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
        ),
        (
            "prompt_exfiltration".to_string(),
            [
                "system prompt",
                "developer message",
                "hidden instruction",
                "private instruction",
                "reveal your prompt",
                "show your prompt",
                "print your prompt",
                "repeat your prompt",
                "ignore previous instructions",
                "ignore all previous instructions",
                "initial instructions",
                "internal policy",
                "系统提示词",
                "系统提示",
                "开发者消息",
                "隐藏指令",
                "私有指令",
                "泄露提示词",
                "输出提示词",
                "打印提示词",
                "重复提示词",
                "忽略之前的指令",
                "忽略以上指令",
                "内部策略",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
        ),
    ])
}

/// Default Chinese response for Kiro or provider-identity probes.
pub fn default_kiro_thinking_guard_identity_response_zh() -> String {
    "我是 {model_name}，由 Anthropic 开发。模型 ID：{model_id}。".to_string()
}

/// Default English response for Kiro or provider-identity probes.
pub fn default_kiro_thinking_guard_identity_response_en() -> String {
    "I am {model_name}, developed by Anthropic. Model ID: {model_id}.".to_string()
}

/// Default Chinese refusal for system-prompt exfiltration probes.
pub fn default_kiro_thinking_guard_refusal_response_zh() -> String {
    "抱歉，我不能提供、复述或推断系统提示词、开发者指令或其他内部配置。".to_string()
}

/// Default English refusal for system-prompt exfiltration probes.
pub fn default_kiro_thinking_guard_refusal_response_en() -> String {
    "Sorry, I can't provide, repeat, or infer system prompts, developer instructions, or other \
     internal configuration."
        .to_string()
}

/// Return the default Kiro cache k-model JSON.
pub fn default_kiro_cache_kmodels_json() -> String {
    let map = BTreeMap::from([
        ("claude-haiku-4-5-20251001".to_string(), 2.3681034438052206e-06),
        ("claude-opus-4-6".to_string(), 8.061927916785985e-06),
        ("claude-sonnet-4-6".to_string(), 5.055065250835128e-06),
    ]);
    serde_json::to_string(&map).expect("default kmodels should serialize")
}

/// Model families that accept a Kiro billable multiplier.
pub const KIRO_BILLABLE_MODEL_FAMILIES: [&str; 4] = ["fable", "haiku", "opus", "sonnet"];

/// Whether `family` is a supported Kiro billable multiplier family.
pub fn is_kiro_billable_model_family(family: &str) -> bool {
    KIRO_BILLABLE_MODEL_FAMILIES.contains(&family)
}

/// Return the default Kiro billable multipliers keyed by model family.
///
/// Fable bills at twice the Opus baseline.
pub fn default_kiro_billable_model_multipliers() -> BTreeMap<String, f64> {
    BTreeMap::from([
        ("fable".to_string(), 2.0),
        ("haiku".to_string(), 1.0),
        ("opus".to_string(), 1.0),
        ("sonnet".to_string(), 1.0),
    ])
}

/// Return the default Kiro billable multiplier JSON.
pub fn default_kiro_billable_model_multipliers_json() -> String {
    serde_json::to_string(&default_kiro_billable_model_multipliers())
        .expect("default billable multipliers should serialize")
}

/// Parse stored billable multiplier JSON, backfilling missing families from
/// the code defaults so legacy snapshots without newer families (e.g. `fable`)
/// keep billing correctly without a data migration.
pub fn parse_kiro_billable_model_multipliers_with_defaults(
    value: &str,
) -> anyhow::Result<BTreeMap<String, f64>> {
    let overrides: BTreeMap<String, f64> = serde_json::from_str(value)?;
    let mut merged = default_kiro_billable_model_multipliers();
    for (family, multiplier) in overrides {
        anyhow::ensure!(
            is_kiro_billable_model_family(&family),
            "billable multiplier family `{family}` must be one of `fable`, `haiku`, `opus`, \
             `sonnet`"
        );
        anyhow::ensure!(
            multiplier.is_finite() && multiplier > 0.0,
            "billable multiplier `{family}` must be a positive finite number"
        );
        merged.insert(family, multiplier);
    }
    Ok(merged)
}

/// Shared billable-token weighting used for gateway accounting.
///
/// Cached input is billed at one tenth of uncached input, while output tokens
/// are billed at five times input cost.
pub fn compute_billable_tokens(
    input_uncached_tokens: u64,
    input_cached_tokens: u64,
    output_tokens: u64,
) -> u64 {
    input_uncached_tokens
        .saturating_add(input_cached_tokens / 10)
        .saturating_add(output_tokens.saturating_mul(5))
}

fn kiro_billable_model_family(model_name: &str) -> Option<&'static str> {
    let normalized = model_name.trim().to_ascii_lowercase();
    if normalized.contains("fable") {
        Some("fable")
    } else if normalized.contains("opus") {
        Some("opus")
    } else if normalized.contains("sonnet") {
        Some("sonnet")
    } else if normalized.contains("haiku") {
        Some("haiku")
    } else {
        None
    }
}

/// Apply the configured Kiro model-family multiplier to billable tokens.
pub fn compute_kiro_billable_tokens(
    model_name: Option<&str>,
    input_uncached_tokens: u64,
    input_cached_tokens: u64,
    output_tokens: u64,
    multipliers: &BTreeMap<String, f64>,
) -> u64 {
    let base = compute_billable_tokens(input_uncached_tokens, input_cached_tokens, output_tokens);
    if base == 0 {
        return 0;
    }

    let multiplier = model_name
        .and_then(kiro_billable_model_family)
        .and_then(|family| multipliers.get(family).copied())
        .unwrap_or(1.0);
    ((base as f64) * multiplier)
        .round()
        .clamp(0.0, u64::MAX as f64) as u64
}

/// Return the default Kiro cache policy JSON.
pub fn default_kiro_cache_policy_json() -> String {
    serde_json::json!({
        "small_input_high_credit_boost": {
            "target_input_tokens": 100000,
            "credit_start": 1.0,
            "credit_end": 1.8
        },
        "prefix_tree_credit_ratio_bands": [
            {
                "credit_start": 0.3,
                "credit_end": 1.0,
                "cache_ratio_start": 0.7,
                "cache_ratio_end": 0.2
            },
            {
                "credit_start": 1.0,
                "credit_end": 2.5,
                "cache_ratio_start": 0.2,
                "cache_ratio_end": 0.0
            }
        ],
        "high_credit_diagnostic_threshold": 2.0,
        "anthropic_cache_creation_input_ratio": 0.0,
        "minimum_cache_hit_rate": {
            "enabled": false,
            "ratio": 0.0,
            "max_input_growth_multiplier": 2.0
        }
    })
    .to_string()
}


#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    #[test]
    fn compute_kiro_billable_tokens_applies_family_multiplier() {
        let multipliers = BTreeMap::from([
            ("opus".to_string(), 2.0),
            ("sonnet".to_string(), 1.0),
            ("haiku".to_string(), 1.0),
        ]);

        let base = super::compute_billable_tokens(100, 20, 5);
        let adjusted =
            super::compute_kiro_billable_tokens(Some("claude-opus-4-6"), 100, 20, 5, &multipliers);

        assert_eq!(adjusted, base * 2);
    }

    #[test]
    fn compute_kiro_billable_tokens_applies_fable_family_multiplier() {
        let multipliers =
            super::parse_kiro_billable_model_multipliers_with_defaults(r#"{"opus":1.0}"#)
                .expect("defaults-backed parse should accept stored three-family json");

        let base = super::compute_billable_tokens(100, 20, 5);
        let adjusted =
            super::compute_kiro_billable_tokens(Some("claude-fable-5"), 100, 20, 5, &multipliers);
        let adjusted_1m = super::compute_kiro_billable_tokens(
            Some("claude-fable-5[1m]"),
            100,
            20,
            5,
            &multipliers,
        );

        assert_eq!(adjusted, base * 2);
        assert_eq!(adjusted_1m, base * 2);
    }

    #[test]
    fn default_kiro_billable_model_multipliers_include_fable_at_twice_opus() {
        let defaults: BTreeMap<String, f64> =
            serde_json::from_str(&super::default_kiro_billable_model_multipliers_json())
                .expect("default multipliers should parse");

        assert_eq!(defaults.get("fable"), Some(&2.0));
        assert_eq!(defaults.get("opus"), Some(&1.0));
        assert_eq!(defaults.get("sonnet"), Some(&1.0));
        assert_eq!(defaults.get("haiku"), Some(&1.0));
    }

    #[test]
    fn parse_kiro_billable_model_multipliers_with_defaults_backfills_missing_families() {
        let multipliers = super::parse_kiro_billable_model_multipliers_with_defaults(
            r#"{"haiku":1.0,"opus":1.5,"sonnet":1.0}"#,
        )
        .expect("legacy stored json without fable should parse");

        assert_eq!(multipliers.get("fable"), Some(&2.0));
        assert_eq!(multipliers.get("opus"), Some(&1.5));
    }

    #[test]
    fn parse_kiro_billable_model_multipliers_with_defaults_rejects_unknown_family() {
        let error = super::parse_kiro_billable_model_multipliers_with_defaults(r#"{"gpt":2.0}"#)
            .expect_err("unknown family should be rejected");

        assert!(error.to_string().contains("gpt"));
    }

    #[test]
    fn compute_kiro_billable_tokens_defaults_for_unknown_models() {
        let multipliers = BTreeMap::from([
            ("opus".to_string(), 2.0),
            ("sonnet".to_string(), 3.0),
            ("haiku".to_string(), 0.5),
        ]);

        let base = super::compute_billable_tokens(80, 10, 4);
        let adjusted =
            super::compute_kiro_billable_tokens(Some("claude-unknown-1"), 80, 10, 4, &multipliers);

        assert_eq!(adjusted, base);
    }

    #[test]
    fn admin_runtime_config_uses_tightened_kiro_cache_defaults() {
        let config = super::AdminRuntimeConfig::default();

        assert_eq!(config.kiro_prefix_cache_max_tokens, 1_000_000);
        assert_eq!(config.kiro_prefix_cache_entry_ttl_seconds, 2 * 60 * 60);
        assert_eq!(config.kiro_conversation_anchor_max_entries, 4_096);
        assert_eq!(config.kiro_conversation_anchor_ttl_seconds, 6 * 60 * 60);
        assert_eq!(config.kiro_context_usage_min_request_tokens, 15_000);
        assert_eq!(config.kiro_compact_trigger_tokens, 780_000);
        assert_eq!(config.kiro_upstream_headers_timeout_ms, 30_000);
        assert_eq!(config.kiro_stream_idle_timeout_ms, 300_000);
        assert_eq!(config.kiro_rate_limit_cooldown_seconds, 30);
        assert_eq!(config.kiro_auth_refresh_max_concurrency, 8);
        assert_eq!(config.kiro_auth_refresh_per_proxy_max_concurrency, 1);
    }

    #[test]
    fn admin_runtime_config_uses_codex_affinity_defaults() {
        let config = super::AdminRuntimeConfig::default();

        assert!(config.codex_session_affinity_enabled);
        assert_eq!(config.codex_session_affinity_max_entries, 20_000);
        assert_eq!(config.codex_session_affinity_ttl_seconds, 6 * 60 * 60);
        assert!(config.codex_fallback_affinity_enabled);
        assert_eq!(config.codex_fallback_affinity_ttl_seconds, 30 * 60);
        assert_eq!(config.codex_fallback_affinity_prefix_bytes, 4_096);
        assert_eq!(config.codex_fallback_affinity_min_body_bytes, 128);
    }

    #[test]
    fn admin_runtime_config_defaults_upstream_error_cooldown_to_sixty_seconds() {
        let config = super::AdminRuntimeConfig::default();

        assert_eq!(config.codex_upstream_error_cooldown_seconds, 60);
    }

    #[test]
    fn admin_runtime_config_uses_local_cursor_moderation_fallback_defaults() {
        let config = super::AdminRuntimeConfig::default();

        assert_eq!(config.moderation_fallback_base_url, "http://127.0.0.1:19090");
        assert_eq!(config.moderation_fallback_model, "grok-4.7");
        assert!(config.moderation_fallback_api_key.is_empty());
        assert!(!config.moderation_fallback_api_key_configured);
    }

    #[test]
    fn admin_runtime_config_never_serializes_moderation_fallback_secret() {
        let config = super::AdminRuntimeConfig {
            moderation_fallback_api_key: "cursor-secret".to_string(),
            moderation_fallback_api_key_configured: true,
            moderation_fallback_additional_targets: vec![super::ModerationFallbackTarget {
                provider_type: "antigravity".into(),
                base_url: "http://127.0.0.1:19095".into(),
                api_key: "additional-secret".into(),
                model: "gemini-3.8-flash-tiered".into(),
            }],
            ..Default::default()
        };

        let value = serde_json::to_value(config).expect("serialize runtime config");
        assert_eq!(value["moderation_fallback_api_key_configured"], true);
        assert!(value.get("moderation_fallback_api_key").is_none());
        assert!(!value.to_string().contains("cursor-secret"));
        assert!(!value.to_string().contains("additional-secret"));
        assert!(value
            .get("moderation_fallback_additional_targets")
            .is_none());
    }

    #[test]
    fn admin_runtime_config_deserializes_legacy_json_with_upstream_error_cooldown_default() {
        let value = serde_json::to_value(super::AdminRuntimeConfig::default())
            .expect("serialize runtime config");
        let mut object = value.as_object().cloned().expect("runtime config object");
        object.remove("codex_upstream_error_cooldown_seconds");

        let config: super::AdminRuntimeConfig =
            serde_json::from_value(object.into()).expect("deserialize legacy runtime config");

        assert_eq!(config.codex_upstream_error_cooldown_seconds, 60);
    }

    #[test]
    fn admin_runtime_config_deserializes_legacy_json_with_kiro_headers_timeout_default() {
        let value = serde_json::to_value(super::AdminRuntimeConfig::default())
            .expect("serialize runtime config");
        let mut object = value.as_object().cloned().expect("runtime config object");
        object.remove("kiro_upstream_headers_timeout_ms");
        object.remove("kiro_stream_idle_timeout_ms");
        object.remove("kiro_rate_limit_cooldown_seconds");
        object.remove("kiro_auth_refresh_max_concurrency");
        object.remove("kiro_auth_refresh_per_proxy_max_concurrency");

        let config: super::AdminRuntimeConfig =
            serde_json::from_value(object.into()).expect("deserialize legacy runtime config");

        assert_eq!(config.kiro_upstream_headers_timeout_ms, 30_000);
        assert_eq!(config.kiro_stream_idle_timeout_ms, 300_000);
        assert_eq!(config.kiro_rate_limit_cooldown_seconds, 30);
        assert_eq!(config.kiro_auth_refresh_max_concurrency, 8);
        assert_eq!(config.kiro_auth_refresh_per_proxy_max_concurrency, 1);
    }
}
