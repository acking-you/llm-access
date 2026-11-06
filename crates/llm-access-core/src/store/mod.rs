//! Storage traits consumed by provider runtimes.
//!
//! ## Module map
//!
//! `store/` keeps the shared default consts in this `mod.rs` facade and
//! splits the data model + `*Store` trait interfaces + their `Empty*`
//! no-op impls into focused submodules, re-exported by name.

mod account_usage;
mod anthropic_upstream;
mod codex_account;
mod codex_session_capacity;
pub use codex_session_capacity::CodexSessionCapacityConfig;
mod codex_session_snapshot;
pub use codex_session_snapshot::{
    CodexIdentityAlias, CodexSessionSnapshot, CodexSessionSnapshotKind,
};
mod codex_fallback;
mod fallback_graph;
pub use fallback_graph::{
    normalize_fallback_services, FallbackGraph, FallbackManagedRoute, FallbackManagedRouting,
    FallbackModelRule, FallbackNode, FallbackNodePolicy, FallbackRoutingStrategy, FallbackService,
    FallbackServiceProtocol, FallbackStage,
};
mod codex_reset_credit;
mod codex_status;
mod config;
mod empty;
mod grok_reset_credit;
mod groups;
mod keys;
pub use codex_fallback::{CodexFallbackConfig, CodexFallbackTarget};
mod kiro_account;
mod kiro_model_profile;
mod kiro_model_routing;
mod managed_account;
mod moderation;
mod proxy;
mod public;
mod reasoning;
mod routes;
pub use reasoning::{KeyReasoningEffort, KeyReasoningMode};
mod traits;
mod upstream_model_catalog;
mod usage;

/// Return the default public model for Kiro policy-refusal fallback.
pub fn default_kiro_policy_fallback_model() -> String {
    DEFAULT_KIRO_POLICY_FALLBACK_MODEL.to_string()
}

pub use account_usage::{
    AccountPricingTokens, AdminAccountModelUsage, AdminAccountUsageSummary, AdminModelTokenPrice,
    AdminUsageCost, UpsertAdminModelTokenPrice,
};
pub use anthropic_upstream::{
    canonical_anthropic_upstream_pool_mode, cap_anthropic_cache_read_tokens,
    default_anthropic_upstream_pool_mode, normalize_anthropic_upstream_pool_mode,
    validate_anthropic_cache_hit_rate_limits, AdminAnthropicUpstreamChannel,
    AdminAnthropicUpstreamChannelPatch, AdminAnthropicUpstreamChannelsPage,
    AdminAnthropicUpstreamModelsStatusUpdate, AdminAnthropicUpstreamProbeTarget,
    AdminAnthropicUpstreamTestStatusUpdate, AdminAnthropicUpstreamUsageRollup,
    AnthropicCacheHitRateLimit, AnthropicUpstreamChannelUsageDelta,
    NewAdminAnthropicUpstreamChannel, ProviderAnthropicUpstreamResolution,
    ProviderAnthropicUpstreamRoute, ANTHROPIC_CACHE_HIT_RATE_BASIS_POINTS,
    ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED, ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC,
    ANTHROPIC_UPSTREAM_POOL_MODE_ONLY, ANTHROPIC_UPSTREAM_POOL_MODE_PREFERRED_BEFORE_KIRO,
    DEFAULT_ANTHROPIC_UPSTREAM_BASE_URL, DEFAULT_ANTHROPIC_UPSTREAM_MAX_CONCURRENCY,
    DEFAULT_ANTHROPIC_UPSTREAM_MIN_START_INTERVAL_MS, DEFAULT_ANTHROPIC_UPSTREAM_RPM_LIMIT,
    DEFAULT_ANTHROPIC_UPSTREAM_WEIGHT, MAX_ANTHROPIC_CACHE_HIT_RATE_LIMITS,
};
pub use codex_account::{
    AdminAccountsSummary, AdminCodexAccount, AdminCodexAccountPageQuery, AdminCodexAccountPatch,
    AdminCodexAccountSortMode, AdminCodexAccountsPage, AdminCodexImportJobDetail,
    AdminCodexImportJobItem, AdminCodexImportJobItemResult, AdminCodexImportJobSummary,
    CodexDefaultEnvironment, CodexStatusRefreshTarget, CodexSubscription, NewAdminCodexAccount,
    NewAdminCodexImportJob, NewAdminCodexImportJobItem, CODEX_DEFAULT_ENVIRONMENT_VERSION,
};
pub use codex_reset_credit::{
    CodexResetCreditAttemptResult, CodexResetCreditAttemptState, CodexResetCreditClaimOutcome,
    CodexResetCreditClaimRequest, CodexResetCreditFinishOutcome, CodexResetCreditFinishRequest,
    CODEX_RESET_CREDIT_CREDIT_ID_MAX_BYTES, CODEX_RESET_CREDIT_IDEMPOTENCY_KEY_MAX_BYTES,
    MAX_CODEX_RESET_CREDIT_LEASE_MS,
};
pub use codex_status::{
    CodexCredits, CodexPublicAccountStatus, CodexRateLimitBucket, CodexRateLimitStatus,
    CodexRateLimitWindow,
};
pub use config::{
    compute_billable_tokens, compute_kiro_billable_tokens, default_global_request_rpm_limit,
    default_kiro_billable_model_multipliers, default_kiro_billable_model_multipliers_json,
    default_kiro_cache_kmodels_json, default_kiro_cache_policy_json,
    default_kiro_rate_limit_cooldown_seconds, default_kiro_stream_idle_timeout_ms,
    default_kiro_thinking_guard_identity_response_en,
    default_kiro_thinking_guard_identity_response_zh, default_kiro_thinking_guard_keywords,
    default_kiro_thinking_guard_refusal_response_en,
    default_kiro_thinking_guard_refusal_response_zh, default_kiro_thinking_guard_timeout_ms,
    default_kiro_upstream_headers_timeout_ms, default_moderation_fallback_base_url,
    default_moderation_fallback_model, is_kiro_billable_model_family,
    parse_kiro_billable_model_multipliers_with_defaults, AdminRuntimeConfig,
    ModerationFallbackTarget, UpdateAdminRuntimeConfig, KIRO_BILLABLE_MODEL_FAMILIES,
};
pub use empty::{
    EmptyAdminAccountGroupStore, EmptyAdminAccountUsageStore, EmptyAdminAnthropicUpstreamStore,
    EmptyAdminCodexAccountStore, EmptyAdminConfigStore, EmptyAdminKeyStore,
    EmptyAdminKiroAccountStore, EmptyAdminKiroModelStore, EmptyAdminModelCatalogStore,
    EmptyAdminModerationStore, EmptyAdminProxyStore, EmptyAdminReviewQueueStore,
    EmptyCodexResetCreditStore, EmptyManagedAccountStore, EmptyProviderRouteStore,
    EmptyPublicAccessStore, EmptyPublicCommunityStore, EmptyPublicStatusStore,
    EmptyPublicSubmissionStore, EmptyPublicUsageStore, EmptyUsageAnalyticsStore,
    NoopUsageEventSink, NoopUsageRollupBatchSink,
};
pub use grok_reset_credit::*;
pub use groups::{
    AdminAccountGroup, AdminAccountGroupOption, AdminAccountGroupPatch, AdminAccountGroupsPage,
    NewAdminAccountGroup,
};
pub use keys::{
    AdminKey, AdminKeyPageQuery, AdminKeyPatch, AdminKeySortMode, AdminKeysPage, AdminKeysSummary,
    AdminKiroKeyCandidateCreditSummary, AdminPageRequest, NewAdminKey,
};
pub use kiro_account::{
    classify_admin_kiro_account_issue, kiro_error_is_auth_401, AdminKiroAccount,
    AdminKiroAccountIssue, AdminKiroAccountPageQuery, AdminKiroAccountPatch, AdminKiroAccountsPage,
    AdminKiroBalanceView, AdminKiroCacheView, AdminKiroStatusCacheUpdate, KiroStatusRefreshTarget,
    NewAdminKiroAccount, ADMIN_KIRO_ACCOUNT_ISSUE_ABNORMAL, ADMIN_KIRO_ACCOUNT_ISSUE_AUTH_401,
    ADMIN_KIRO_ACCOUNT_ISSUE_DISABLED, ADMIN_KIRO_ACCOUNT_ISSUE_ERROR,
};
pub use kiro_model_profile::{
    AdminKiroModelProfile, KiroSystemPromptTokenOffset, UpsertAdminKiroModelProfile,
    DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET, KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE,
    KIRO_MODEL_PROFILE_KIND_CUSTOM, MIN_KIRO_INPUT_TOKENS_AFTER_SYSTEM_PROMPT_OFFSET,
};
pub use kiro_model_routing::{
    kiro_model_channel_preference, kiro_model_group_preference,
    normalize_kiro_model_channel_preferences, normalize_kiro_model_group_preferences,
    KiroModelChannelPreferences, KiroModelGroupPreferences,
};
pub use managed_account::{
    default_grok_auto_reset_threshold_percent, AccountScope, ManagedAccount,
    ManagedAccountCredential, ManagedAccountIdentity, ManagedAccountModel,
    ManagedAccountModelQuota, ManagedAccountPatch, ManagedAccountPlan, ManagedAccountProvider,
    ManagedAccountRoute, ManagedAccountSnapshot, ManagedAccountUsage, ManagedModelBilledUsage,
    NewManagedAccount, DEFAULT_CURSOR_REQUEST_RPM_LIMIT,
};
pub use moderation::{
    page_moderation_allowlist_keywords, page_moderation_keywords,
    AdminModerationBannedSessionPageQuery, AdminModerationKeywordPageQuery,
    ModerationAllowlistKeyword, ModerationAllowlistKeywordsPage, ModerationBannedSession,
    ModerationBannedSessionDetail, ModerationBannedSessionRef, ModerationBannedSessionsPage,
    ModerationCategory, ModerationKeyword, ModerationKeywordImportOutcome, ModerationKeywordsPage,
    ModerationRuntimeSnapshot, ModerationSuppressedHit, NewModerationAllowlistKeyword,
    NewModerationBannedSession, NewModerationCategory, NewModerationKeyword,
    MODERATION_CATEGORY_SEVERITY_CRITICAL, MODERATION_CATEGORY_SEVERITY_MEDIUM,
    MODERATION_KEYWORD_SOURCE_JSON, MODERATION_KEYWORD_SOURCE_TXT,
    MODERATION_SESSION_STATUS_BANNED, MODERATION_SESSION_STATUS_UNBANNED,
    MODERATION_UPSTREAM_POLICY_HASH_PREFIX,
};
pub use proxy::{
    default_proxy_bindings, AdminProxyBinding, AdminProxyConfig, AdminProxyConfigPatch,
    AdminProxyEndpointCheck, AdminProxyEndpointCheckUpdate, AdminProxyTrafficSnapshot,
    NewAdminProxyConfig,
};
pub use public::{
    AdminAccountContributionRequest, AdminAccountContributionRequestsPage, AdminReviewQueueAction,
    AdminReviewQueueQuery, AdminSponsorRequest, AdminSponsorRequestsPage, AdminTokenRequest,
    AdminTokenRequestsPage, NewPublicAccountContributionRequest, NewPublicSponsorRequest,
    NewPublicTokenRequest, PublicAccessKey, PublicAccountContribution, PublicSponsor,
    PublicUsageLookupKey,
};
pub use routes::{
    codex_access_token_expires_at_ms, codex_auth_access_token_expires_at_ms,
    codex_auth_principal_id, codex_auth_subscription, codex_id_token_subscription,
    is_terminal_codex_auth_error, jwt_expiry_unix_ms, AuthenticatedKey, CodexFastMode,
    CodexFileOwner, CodexRouteResolveReport, CodexRouteResolveTiming, DispatchLayerSample,
    DispatchResolvePass, KiroRouteResolveReport, KiroRouteResolveTiming, ProviderCodexAuthUpdate,
    ProviderCodexRoute, ProviderKiroAuthUpdate, ProviderKiroRoute, ProviderProxyConfig,
};
pub use traits::{
    AdminAccountGroupStore, AdminAccountUsageStore, AdminAnthropicUpstreamStore,
    AdminCodexAccountStore, AdminConfigStore, AdminKeyStore, AdminKiroAccountStore,
    AdminKiroModelStore, AdminModelCatalogStore, AdminModerationStore, AdminProxyStore,
    AdminReviewQueueStore, CodexResetCreditStore, ControlStore, ManagedAccountStore,
    ProviderRouteStore, PublicAccessStore, PublicCommunityStore, PublicStatusStore,
    PublicSubmissionStore, PublicUsageStore, UsageAnalyticsStore, UsageEventSink,
    UsageRequestLease, UsageRollupBatchSink,
};
pub use upstream_model_catalog::UpstreamModelCatalog;
pub use usage::{
    AccountModelUsageRollupDelta, AdminLegacyKiroProxyMigration, KeyUsageRollupDelta,
    KeyUsageRollupLastUsedCount, KiroLatencyRankingQuery, KiroLatencyRankingRow,
    KiroLatencyRankingSnapshot, ProxyTrafficPoint, ProxyTrafficProxySummary, ProxyTrafficQuery,
    ProxyTrafficSnapshot, ProxyTrafficTotals, RequestUsageAccounting, UsageChartPoint,
    UsageEventPage, UsageEventQuery, UsageEventSource, UsageEventStatusKind, UsageEventTotals,
    UsageFilterOptions, UsageMetricsDimensionView, UsageMetricsQuery, UsageMetricsReasonView,
    UsageMetricsSnapshot, UsageMetricsStatusCodeView, UsageMetricsSummary, UsageRollupApplyReport,
    UsageRollupBatch, UsageRollupDigestMismatch,
};

/// Default public Kiro model used after a model-level upstream policy refusal.
pub const DEFAULT_KIRO_POLICY_FALLBACK_MODEL: &str = "claude-opus-4-6";
/// Default cache-hit ratio used when managed providers omit cache counters.
///
/// The estimate is only applied to missing upstream fields. A provider value
/// that is explicitly reported as zero remains zero.
pub const DEFAULT_MANAGED_CACHE_HIT_RATE_BPS: u16 = 8_000;

/// Return the default managed-provider cache-hit ratio for serde defaults.
pub const fn default_managed_cache_hit_rate_bps() -> u16 {
    DEFAULT_MANAGED_CACHE_HIT_RATE_BPS
}
/// Default local Cursor-compatible service origin for moderation fallback.
pub const DEFAULT_MODERATION_FALLBACK_BASE_URL: &str = "http://127.0.0.1:19090";
/// Default fallback model exposed by the local Cursor/Grok service.
pub const DEFAULT_MODERATION_FALLBACK_MODEL: &str = "grok-4.7";

/// Default public auth-cache TTL used when no runtime config row exists yet.
pub const DEFAULT_AUTH_CACHE_TTL_SECONDS: u64 = 60;
/// Default Codex status refresh interval used before runtime config is
/// imported.
pub const DEFAULT_CODEX_STATUS_REFRESH_SECONDS: u64 = 300;
/// Default maximum request body size enforced by provider request handlers.
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: u64 = 8 * 1024 * 1024;
/// Default consecutive upstream failure threshold before an account is skipped.
pub const DEFAULT_ACCOUNT_FAILURE_RETRY_LIMIT: u64 = 10;
/// Default rolling request starts per minute for one Codex account.
pub const DEFAULT_CODEX_ACCOUNT_RPM_LIMIT: u64 = 20;
/// Default remaining rate-limit percentage that triggers automatic reset-credit
/// use.
pub const DEFAULT_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT: u64 = 3;
/// Largest accepted automatic reset-credit threshold percentage.
pub const MAX_CODEX_AUTO_RESET_RATE_LIMIT_THRESHOLD_PERCENT: u64 = 100;
/// Default Codex client version sent to upstream requests. Keep this aligned
/// with the newest released `codex-cli` tag; the upstream development branch
/// intentionally uses `0.0.0` and is not a wire version.
pub const DEFAULT_CODEX_CLIENT_VERSION: &str = "0.162.0";
/// Default account cooldown after a real Codex upstream error.
pub const DEFAULT_CODEX_UPSTREAM_ERROR_COOLDOWN_SECONDS: u64 = 60;
/// Default lower bound for randomized Codex status refresh.
pub const DEFAULT_CODEX_STATUS_REFRESH_MIN_INTERVAL_SECONDS: u64 = 30;
/// Default upper bound for randomized Codex status refresh.
pub const DEFAULT_CODEX_STATUS_REFRESH_MAX_INTERVAL_SECONDS: u64 = 240;
/// Default maximum Codex account refresh jitter.
pub const DEFAULT_CODEX_STATUS_ACCOUNT_JITTER_MAX_SECONDS: u64 = 10;
/// Default weighted auto-routing multiplier for Free Codex accounts.
pub const DEFAULT_CODEX_WEIGHT_FREE: u64 = 1;
/// Default weighted auto-routing multiplier for Plus Codex accounts.
pub const DEFAULT_CODEX_WEIGHT_PLUS: u64 = 10;
/// Default weighted auto-routing multiplier for Pro 5x Codex accounts.
pub const DEFAULT_CODEX_WEIGHT_PRO5X: u64 = 50;
/// Default weighted auto-routing multiplier for Pro 20x Codex accounts.
pub const DEFAULT_CODEX_WEIGHT_PRO20X: u64 = 200;
/// Whether eligible Codex usage responses subtract the managed prompt
/// allowance.
pub const DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_ENABLED: bool = true;
/// Default managed Codex prompt allowance exposed to downstream OpenAI usage.
pub const DEFAULT_CODEX_USAGE_PRE_SUBTRACTION_TOKENS: u64 = 3_560;
/// Whether Codex account affinity is enabled by default.
pub const DEFAULT_CODEX_SESSION_AFFINITY_ENABLED: bool = true;
/// Default in-process Codex account affinity LRU capacity.
pub const DEFAULT_CODEX_SESSION_AFFINITY_MAX_ENTRIES: u64 = 20_000;
/// Default TTL for explicit Codex session affinity entries.
pub const DEFAULT_CODEX_SESSION_AFFINITY_TTL_SECONDS: u64 = 6 * 60 * 60;
/// Whether body-prefix fallback affinity is enabled by default.
pub const DEFAULT_CODEX_FALLBACK_AFFINITY_ENABLED: bool = true;
/// Default TTL for body-prefix fallback Codex affinity entries.
pub const DEFAULT_CODEX_FALLBACK_AFFINITY_TTL_SECONDS: u64 = 30 * 60;
/// Default byte count sampled from request bodies for fallback affinity.
pub const DEFAULT_CODEX_FALLBACK_AFFINITY_PREFIX_BYTES: u64 = 4_096;
/// Default minimum request body size before fallback affinity is used.
pub const DEFAULT_CODEX_FALLBACK_AFFINITY_MIN_BODY_BYTES: u64 = 128;
/// Default per-account concurrency for Codex image generation/edit requests.
pub const DEFAULT_CODEX_IMAGE_GENERATION_MAX_CONCURRENCY: u64 = 3;
/// Default lower bound for randomized Kiro status refresh.
pub const DEFAULT_KIRO_STATUS_REFRESH_MIN_INTERVAL_SECONDS: u64 = 30;
/// Default upper bound for randomized Kiro status refresh.
pub const DEFAULT_KIRO_STATUS_REFRESH_MAX_INTERVAL_SECONDS: u64 = 240;
/// Default maximum Kiro account refresh jitter.
pub const DEFAULT_KIRO_STATUS_ACCOUNT_JITTER_MAX_SECONDS: u64 = 10;
/// Default process-wide AWS Bedrock authentication refresh concurrency.
pub const DEFAULT_KIRO_AUTH_REFRESH_MAX_CONCURRENCY: u64 = 8;
/// Default in-process dispatch replica budget.
pub const DEFAULT_DISPATCH_CACHE_MAX_BYTES: u64 = 64 * 1024 * 1024;
/// Minimum live dispatch replica budget.
pub const MIN_DISPATCH_CACHE_MAX_BYTES: u64 = 8 * 1024 * 1024;
/// Maximum live dispatch replica budget.
pub const MAX_DISPATCH_CACHE_MAX_BYTES: u64 = 1024 * 1024 * 1024;
/// Default authentication refresh concurrency for one proxy egress.
pub const DEFAULT_KIRO_AUTH_REFRESH_PER_PROXY_MAX_CONCURRENCY: u64 = 1;
/// Default deadline for receiving Kiro upstream HTTP response headers.
pub const DEFAULT_KIRO_UPSTREAM_HEADERS_TIMEOUT_MS: u64 = 30_000;
/// Default maximum wait for the first complete event and between later
/// token-bearing Kiro stream events.
pub const DEFAULT_KIRO_STREAM_IDLE_TIMEOUT_MS: u64 = 300_000;
/// Default usage-event flush batch size.
pub const DEFAULT_USAGE_EVENT_FLUSH_BATCH_SIZE: u64 = 256;
/// Default usage-event timed flush interval.
pub const DEFAULT_USAGE_EVENT_FLUSH_INTERVAL_SECONDS: u64 = 15;
/// Default usage-event buffered payload cap.
pub const DEFAULT_USAGE_EVENT_FLUSH_MAX_BUFFER_BYTES: u64 = 8 * 1024 * 1024;
/// Default DuckDB usage writer memory limit in MiB.
pub const DEFAULT_DUCKDB_USAGE_MEMORY_LIMIT_MIB: u64 = 1024;
/// Default DuckDB usage writer WAL checkpoint threshold in MiB.
pub const DEFAULT_DUCKDB_USAGE_CHECKPOINT_THRESHOLD_MIB: u64 = 16;
/// Default retained usage analytics horizon in days.
pub const DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS: u64 = 7;
/// Default usage-journal write toggle.
pub const DEFAULT_USAGE_JOURNAL_ENABLED: bool = true;
/// Default compressed journal file rollover size.
pub const DEFAULT_USAGE_JOURNAL_MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
/// Default journal file age rollover threshold.
pub const DEFAULT_USAGE_JOURNAL_MAX_FILE_AGE_MS: u64 = 300_000;
/// Default maximum journal files kept on disk.
pub const DEFAULT_USAGE_JOURNAL_MAX_FILES: u64 = 128;
/// Default journal block target before compression.
pub const DEFAULT_USAGE_JOURNAL_BLOCK_TARGET_UNCOMPRESSED_BYTES: u64 = 1024 * 1024;
/// Default maximum usage events per journal block.
pub const DEFAULT_USAGE_JOURNAL_BLOCK_MAX_EVENTS: u64 = 1024;
/// Default journal fsync interval.
pub const DEFAULT_USAGE_JOURNAL_FSYNC_INTERVAL_MS: u64 = 250;
/// Default journal zstd compression level.
pub const DEFAULT_USAGE_JOURNAL_ZSTD_LEVEL: i64 = 3;
/// Default worker lease age before a claimed journal is recovered.
pub const DEFAULT_USAGE_JOURNAL_CONSUMER_LEASE_MS: u64 = 300_000;
/// Default corrupt-file policy.
pub const DEFAULT_USAGE_JOURNAL_DELETE_BAD_FILES: bool = false;
/// Default worker query bind address.
pub const DEFAULT_USAGE_QUERY_BIND_ADDR: &str = "127.0.0.1:19081";
/// Default worker query base URL used by the API process.
pub const DEFAULT_USAGE_QUERY_BASE_URL: &str = "http://127.0.0.1:19081";
/// Default usage maintenance toggle.
pub const DEFAULT_USAGE_EVENT_MAINTENANCE_ENABLED: bool = true;
/// Default usage maintenance interval.
pub const DEFAULT_USAGE_EVENT_MAINTENANCE_INTERVAL_SECONDS: u64 = 60 * 60;
/// Default detailed usage retention.
pub const DEFAULT_USAGE_EVENT_DETAIL_RETENTION_DAYS: i64 = 7;
/// Default request-token threshold below which Kiro contextUsage is ignored.
pub const DEFAULT_KIRO_CONTEXT_USAGE_MIN_REQUEST_TOKENS: u64 = 15_000;
/// Default proactive auto-compaction trigger, in counted input tokens. When a
/// Kiro request's estimated input reaches this many tokens the gateway returns
/// a `Prompt is too long` error before dispatching upstream, so the client
/// compacts the conversation while there is still real context-window headroom.
/// `0` disables the proactive gate (the model's real window still applies).
pub const DEFAULT_KIRO_COMPACT_TRIGGER_TOKENS: u64 = 780_000;
/// Default Kiro prefix cache mode.
pub const DEFAULT_KIRO_PREFIX_CACHE_MODE: &str = "prefix_tree";
/// Alternate Kiro prefix cache mode retained for admin compatibility.
pub const KIRO_PREFIX_CACHE_MODE_FORMULA: &str = "formula";
/// Default Kiro prefix-cache budget.
pub const DEFAULT_KIRO_PREFIX_CACHE_MAX_TOKENS: u64 = 1_000_000;
/// Default Kiro prefix-cache entry TTL.
pub const DEFAULT_KIRO_PREFIX_CACHE_ENTRY_TTL_SECONDS: u64 = 2 * 60 * 60;
/// Default Kiro conversation anchor capacity.
pub const DEFAULT_KIRO_CONVERSATION_ANCHOR_MAX_ENTRIES: u64 = 4_096;
/// Default Kiro conversation anchor TTL.
pub const DEFAULT_KIRO_CONVERSATION_ANCHOR_TTL_SECONDS: u64 = 6 * 60 * 60;
/// Whether Kiro cache snapshot persistence to Valkey is enabled by default.
pub const DEFAULT_KIRO_CACHE_SNAPSHOT_ENABLED: bool = false;
/// Default Kiro cache snapshot flush interval.
pub const DEFAULT_KIRO_CACHE_SNAPSHOT_INTERVAL_SECONDS: u64 = 300;
/// Default Kiro cache snapshot retention TTL.
pub const DEFAULT_KIRO_CACHE_SNAPSHOT_TTL_SECONDS: u64 = 24 * 60 * 60;
/// Default Kiro cache snapshot prefix-token cap (0 = follow the live budget).
pub const DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_TOKENS: u64 = 0;
/// Default Kiro cache snapshot anchor-entry cap (0 = follow the live budget).
pub const DEFAULT_KIRO_CACHE_SNAPSHOT_MAX_ANCHOR_ENTRIES: u64 = 0;
/// Default Kiro account channel concurrency retained in storage.
pub const DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY: u64 = 1;
/// Default Kiro account request pacing interval retained in storage.
pub const DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS: u64 = 0;
/// Default rolling request starts per minute for one Kiro upstream identity.
pub const DEFAULT_KIRO_CHANNEL_RPM_LIMIT: u64 = 5;
/// Default Kiro account-pool strategy used by both accounts and keys.
pub const KIRO_POOL_STRATEGY_BALANCED: &str = "balanced";
/// Kiro account-pool strategy that prefers larger remaining-credit accounts.
pub const KIRO_POOL_STRATEGY_CREDIT_FIRST: &str = "credit_first";
/// Supported Kiro account-pool strategies in deterministic fallback order.
pub const KIRO_POOL_STRATEGIES: [&str; 2] =
    [KIRO_POOL_STRATEGY_BALANCED, KIRO_POOL_STRATEGY_CREDIT_FIRST];
/// Pending status used by public token/account contribution requests.
pub const PUBLIC_TOKEN_REQUEST_STATUS_PENDING: &str = "pending";
/// Validated status used by account contribution requests after auth refresh
/// checks.
pub const PUBLIC_ACCOUNT_CONTRIBUTION_STATUS_VALIDATED: &str = "validated";
/// Submitted status used by public sponsor requests before payment email.
pub const PUBLIC_SPONSOR_REQUEST_STATUS_SUBMITTED: &str = "submitted";
/// Sponsor status used after payment instructions were sent.
pub const PUBLIC_SPONSOR_REQUEST_STATUS_PAYMENT_EMAIL_SENT: &str = "payment_email_sent";
/// Active managed key status.
pub const KEY_STATUS_ACTIVE: &str = "active";
/// Disabled managed key status.
pub const KEY_STATUS_DISABLED: &str = "disabled";
/// Codex provider string used by current admin key records.
pub const PROVIDER_CODEX: &str = "codex";
/// Kiro provider string used by current admin key records.
pub const PROVIDER_KIRO: &str = "kiro";
/// Cursor provider string used by managed key and account records.
pub const PROVIDER_CURSOR: &str = "cursor";
/// Google Antigravity control-plane provider.
pub const PROVIDER_ANTIGRAVITY: &str = "antigravity";
/// OpenCode Console control-plane provider.
pub const PROVIDER_OPENCODE: &str = "opencode";
/// OpenAI-compatible protocol family.
pub const PROTOCOL_OPENAI: &str = "openai";
/// Anthropic-compatible protocol family.
pub const PROTOCOL_ANTHROPIC: &str = "anthropic";

/// Default serialized Kiro account-pool strategy.
pub fn default_kiro_pool_strategy() -> String {
    KIRO_POOL_STRATEGY_BALANCED.to_string()
}

/// Parse one Kiro account-pool strategy into its canonical storage form.
pub fn normalize_kiro_pool_strategy(raw: &str) -> Option<&'static str> {
    match raw.trim() {
        KIRO_POOL_STRATEGY_BALANCED => Some(KIRO_POOL_STRATEGY_BALANCED),
        KIRO_POOL_STRATEGY_CREDIT_FIRST => Some(KIRO_POOL_STRATEGY_CREDIT_FIRST),
        _ => None,
    }
}

/// Normalize an optional Kiro account-pool strategy, defaulting old rows and
/// stale cache payloads to the historic balanced behavior.
pub fn canonical_kiro_pool_strategy(raw: Option<&str>) -> String {
    raw.and_then(normalize_kiro_pool_strategy)
        .unwrap_or(KIRO_POOL_STRATEGY_BALANCED)
        .to_string()
}

mod oauth;
pub use oauth::*;
