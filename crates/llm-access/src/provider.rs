//! Provider-facing HTTP entrypoints for `llm-access`.

mod anthropic_upstream_diagnostics;
mod anthropic_upstream_dispatch;
mod anthropic_upstream_payload;
mod client;
mod codex_admission;
mod codex_admission_queue;
mod codex_auth;
mod codex_capacity;
mod codex_capacity_routing;
mod codex_capacity_runtime;
mod codex_content_review;
mod codex_dispatch;
mod codex_environment;
mod codex_error_disposition;
mod codex_fast_policy;
mod codex_files;
mod codex_models;
mod codex_observability;
mod codex_session_affinity;
mod codex_session_rejection;
mod codex_sse;
mod codex_stream_error;
mod codex_upstream_error;
mod codex_websocket;
mod codex_websocket_interrupt;
mod entry;
mod errors;
mod hosted_tools;
mod instructions;
pub(crate) mod request_usage;
use llm_access_managed_protocol::server::stream_relay as fallback_stream;
mod kiro_cache_routing;
mod kiro_capabilities;
mod kiro_claude_auto;
mod kiro_credit_floor_burst;
mod kiro_decision;
mod kiro_dispatch;
mod kiro_error;
mod kiro_error_disposition;
mod kiro_feature_config;
mod kiro_hosted_search;
mod kiro_media;
mod kiro_model;
mod kiro_policy;
mod kiro_progress;
mod kiro_protocol;
mod kiro_responses;
mod kiro_safeguards;
mod kiro_session_affinity;
mod kiro_stream_retry;
mod kiro_summary;
mod kiro_thinking_guard;
mod kiro_timeout;
mod kiro_usage;
mod limiter;
mod moderation_fallback;
mod request_fallback;
mod response_model;
mod route_selection;
mod state;
mod stream_guards;
mod structured_review;
mod structured_review_kiro;
mod structured_review_opencode;
mod structured_review_session;
mod usage_meta;
mod util;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
#[cfg(test)]
use axum::http::Method;
use axum::{
    body::{Body, Bytes},
    http::{header, HeaderMap, Request, StatusCode},
    response::Response,
};
pub(crate) use client::{anthropic_upstream_client, provider_client};
use client::{
    build_anthropic_upstream_client, build_provider_client, provider_client_cache_capacity,
    provider_client_pool_idle_timeout, provider_client_pool_max_idle_per_host,
};
pub(crate) use codex_auth::{
    codex_upstream_base_url, compute_codex_upstream_url, resolve_codex_client_version,
};
#[cfg(test)]
use codex_auth::{header_value, normalized_codex_gateway_path};
pub(crate) use codex_models::{
    codex_public_model_catalog_response, default_codex_public_model_catalog_response,
    fetch_codex_model_catalog,
};
#[cfg(test)]
use codex_session_affinity::CodexAffinitySource;
pub(crate) use codex_session_affinity::{
    build_codex_affinity_id, CodexAffinityId, CodexAffinityRuntimeConfig, CodexSessionAffinity,
};
use codex_session_rejection::CodexSessionRejection;
pub use codex_websocket::codex_websocket_entry;
pub use entry::{provider_entry, provider_entry_handler};
pub(crate) use errors::retry_after_header_duration;
use errors::{anthropic_json_error, summarize_error_bytes};
#[cfg(test)]
use errors::{
    codex_http_retry_delay, daily_request_limit_cooldown, kiro_rate_limit_cooldown,
    kiro_retry_after_hint_duration, kiro_text_is_content_length_exceeded,
    randomized_same_account_retry_delay, transient_invalid_model_cooldown, SameAccountRetryReason,
};
pub(crate) use kiro_capabilities::{
    fetch_kiro_model_catalog_for_sync, ListAvailableModelsResponse,
};
pub(crate) use kiro_dispatch::call_kiro_generate_for_route;
#[cfg(test)]
use kiro_dispatch::{account_names_for_kiro_routing_identity, call_kiro_mcp_for_route};
#[cfg(test)]
use kiro_media::{resolve_kiro_remote_media_sources_with_fetcher, strip_kiro_remote_media_sources};
pub(crate) use kiro_model::decode_kiro_events_from_bytes;
#[cfg(test)]
use kiro_model::{build_kiro_cache_context, override_kiro_thinking_from_model_name};
#[cfg(test)]
use kiro_protocol::normalized_kiro_messages_path;
#[cfg(test)]
use kiro_usage::{
    anthropic_usage_json_with_policy, kiro_billable_tokens_with_multipliers,
    normalize_kiro_kmodel_name, record_kiro_usage, record_kiro_websearch_usage,
};
use llm_access_codex::{
    response::SseUsageCollector,
    types::{PreparedGatewayRequest, UsageBreakdown},
};
pub(crate) use llm_access_core::rpm_limiter::{RpmLimitRejection, RpmLimiter, RpmReservation};
use llm_access_core::{
    store::{
        AdminConfigStore, AdminKeyStore, AuthenticatedKey, ControlStore, ProviderCodexRoute,
        ProviderKiroRoute, ProviderProxyConfig, ProviderRouteStore,
    },
    usage::UsageRetryDetails,
};
use llm_access_kiro::{
    anthropic::{
        converter::{KiroRequestProfile, ResolvedConversationId},
        stream::StreamContext,
        types::MessagesRequest,
        websearch::{self},
    },
    cache_policy::KiroCachePolicy,
    cache_sim::{KiroCacheSimulationConfig, KiroCacheSimulator, RuntimePromptProjection},
    scheduler::{KiroRequestLease, KiroRequestScheduler},
};
use lru::LruCache;
#[cfg(test)]
use route_selection::{
    select_codex_route_with_account_permit, select_kiro_route_with_account_permit,
    selection_ordered_kiro_routes, CodexRouteSelectionContext,
};
use serde_json::Value;

use self::kiro_session_affinity::KiroSessionAffinity;
use crate::{
    activity::RequestActivityTracker, geoip::GeoIpResolver, kiro_latency::KiroLatencyRanker,
};

const MAX_PROVIDER_PROXY_BODY_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_WIRE_ORIGINATOR: &str = "codex_cli_rs";
const KIRO_PROVIDER_AWS_SDK_VERSION: &str = "1.0.0";
const KIRO_REMOTE_IMAGE_MAX_BYTES: usize = 1_000_000;
const KIRO_REMOTE_DOCUMENT_MAX_BYTES: usize = 8 * 1024 * 1024;
const KIRO_REMOTE_MEDIA_TIMEOUT: Duration = Duration::from_secs(15);
const KIRO_LAST_MESSAGE_PART_PREVIEW_CHARS: usize = 320;
const KIRO_LAST_MESSAGE_TOTAL_PREVIEW_CHARS: usize = 1_024;
const CODEX_QUOTA_EXHAUSTION_COOLDOWN: Duration = Duration::from_secs(5 * 60);
// Codex exposes a weekly secondary quota window. Bound request-path state to
// that longest trusted window so malformed Retry-After/reset values cannot
// overflow `Instant` or suppress an account indefinitely.
const CODEX_MAX_REQUEST_PATH_COOLDOWN: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const DEFAULT_PROVIDER_CLIENT_CACHE_CAPACITY: usize = 50;
const MAX_PROVIDER_CLIENT_CACHE_CAPACITY: usize = 128;
const DEFAULT_PROVIDER_CLIENT_POOL_IDLE_TIMEOUT_SECONDS: u64 = 600;
const MIN_PROVIDER_CLIENT_POOL_IDLE_TIMEOUT_SECONDS: u64 = 30;
const MAX_PROVIDER_CLIENT_POOL_IDLE_TIMEOUT_SECONDS: u64 = 3600;
const DEFAULT_PROVIDER_CLIENT_POOL_MAX_IDLE_PER_HOST: usize = 4;
const MAX_PROVIDER_CLIENT_POOL_MAX_IDLE_PER_HOST: usize = 16;

#[derive(Clone)]
struct CodexDispatchRuntimeConfig {
    client_version: String,
    account_attempt_limit: usize,
    upstream_error_cooldown: Duration,
    max_request_body_bytes: usize,
    usage_pre_subtraction_enabled: bool,
    usage_pre_subtraction_tokens: u64,
    affinity: CodexAffinityRuntimeConfig,
    moderation_fallback: moderation_fallback::ModerationFallbackConfig,
}

fn declared_http_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .and_then(|value| value.parse().ok())
}

fn resolve_max_request_body_bytes(configured: u64) -> usize {
    usize::try_from(configured).unwrap_or(usize::MAX).max(1)
}

#[derive(Clone)]
struct CodexCallerCredential(String);

#[derive(Debug, Clone)]
struct ProviderUsageMetadata {
    started_at: Instant,
    request_method: String,
    request_url: String,
    request_body_bytes: Option<i64>,
    request_body_read_ms: Option<i64>,
    request_json_parse_ms: Option<i64>,
    pre_handler_ms: Option<i64>,
    route_resolve_ms: Option<i64>,
    route_snapshot_ms: Option<i64>,
    route_account_views_ms: Option<i64>,
    rpm_normalize_ms: Option<i64>,
    routing_wait_ms: Option<i64>,
    upstream_headers_ms: Option<i64>,
    post_headers_body_ms: Option<i64>,
    first_sse_write_ms: Option<i64>,
    stream_finish_ms: Option<i64>,
    stream_completed_cleanly: Option<bool>,
    downstream_disconnect: Option<bool>,
    final_event_type: Option<String>,
    bytes_streamed: Option<i64>,
    quota_failover_count: u64,
    retry: UsageRetryDetails,
    kiro_level_retries: Arc<kiro_dispatch::KiroLevelRetries>,
    routing_diagnostics_json: Option<String>,
    kiro_stream_progress: Option<kiro_progress::KiroStreamProgress>,
    client_ip: String,
    ip_region: String,
    request_headers_json: String,
    upstream_request: llm_access_core::usage::UsageUpstreamRequest,
    last_message_content: Option<String>,
    client_request_body_json: Option<Bytes>,
    upstream_request_body_json: Option<Bytes>,
    full_request_json: Option<Bytes>,
    error_message: Option<String>,
    error_class: Option<String>,
    session_blocked: bool,
    error_body: Option<String>,
    response_body: Option<String>,
    request_activity: Option<Arc<RequestActivityTracker>>,
    activity_key_id: Option<String>,
    structured_review_context: Option<StructuredReviewContext>,
    kiro_safeguard_usage: Vec<kiro_safeguards::ReviewUsage>,
    kiro_safeguard_synthetic_usage: Option<kiro_safeguards::SyntheticUsage>,
    kiro_classifier_request: bool,
    kiro_model_fallback_header: Option<String>,
    session_lease: Option<Arc<codex_capacity::SessionLease>>,
}

#[derive(Debug, Clone)]
struct KiroThinkingGuardDiagnostics {
    json: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StructuredReviewKind {
    KiroThinkingGuard,
    CodexContent,
}

impl StructuredReviewKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::KiroThinkingGuard => "kiro_thinking_guard",
            Self::CodexContent => "codex_content",
        }
    }

    fn special_request_type(self) -> &'static str {
        match self {
            Self::KiroThinkingGuard => "kiro_thinking_guard_review",
            Self::CodexContent => "codex_content_review",
        }
    }
}

#[derive(Debug, Clone)]
struct StructuredReviewContext {
    kind: StructuredReviewKind,
    review_id: String,
    source_key_id: String,
    source_session_id: String,
    source_parent_thread_id: String,
    reviewer_thread_id: String,
    prompt_cache_key: String,
    matched_keywords: Vec<String>,
    matched_categories: Vec<String>,
    matched_context: Option<String>,
    excluded_codex_account_name: Option<String>,
    // Internal-only whole-node budget, shared by account/route retries.
    node_timeout: Option<Duration>,
    usage_recorded: Arc<AtomicBool>,
}

impl StructuredReviewContext {
    fn mark_usage_recorded(&self) {
        self.usage_recorded.store(true, Ordering::Release);
    }

    fn usage_recorded(&self) -> bool {
        self.usage_recorded.load(Ordering::Acquire)
    }
}

/// Shared provider request state.
#[derive(Clone)]
pub struct ProviderState {
    control_store: Arc<dyn ControlStore>,
    route_store: Arc<dyn ProviderRouteStore>,
    geoip: GeoIpResolver,
    admin_config_store: Arc<dyn AdminConfigStore>,
    dispatcher: Arc<dyn ProviderDispatcher>,
    kiro_cache_simulator: Arc<KiroCacheSimulator>,
    kiro_credit_floor_bursts: Arc<kiro_credit_floor_burst::BurstTracker>,
    request_limiter: Arc<RequestLimiter>,
    rpm_limiter: Arc<RpmLimiter>,
    global_request_limiter: Arc<crate::global_request_limiter::GlobalRequestLimiter>,
    codex_session_capacity: Arc<codex_capacity::CodexSessionCapacity>,
    gc_wheel: Arc<llm_access_support::gc::GcWheel>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    anthropic_channel_cooldowns: Arc<AnthropicChannelCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    codex_session_rejection: Arc<CodexSessionRejection>,
    structured_review_sessions: Arc<structured_review_session::StructuredReviewSessionManager>,
    kiro_request_scheduler: Arc<KiroRequestScheduler>,
    kiro_session_affinity: Arc<KiroSessionAffinity>,
    kiro_latency_ranker: Arc<KiroLatencyRanker>,
    request_activity: Arc<RequestActivityTracker>,
    admin_key_store: Arc<dyn AdminKeyStore>,
    moderation_gate: Arc<crate::moderation::ModerationGate>,
    kiro_model_registry: Arc<crate::kiro_models::KiroModelRegistry>,
}

/// Runtime dependencies passed from the authenticated provider entrypoint into
/// the provider dispatcher.
#[derive(Clone)]
pub struct ProviderDispatchDeps {
    route_store: Arc<dyn ProviderRouteStore>,
    control_store: Arc<dyn ControlStore>,
    // Nested review usage belongs to its own key and must not consume the
    // outer request's usage reservation or overwrite its terminal record.
    independent_control_store: Arc<dyn ControlStore>,
    geoip: GeoIpResolver,
    admin_config_store: Arc<dyn AdminConfigStore>,
    kiro_cache_simulator: Arc<KiroCacheSimulator>,
    kiro_credit_floor_bursts: Arc<kiro_credit_floor_burst::BurstTracker>,
    request_limiter: Arc<RequestLimiter>,
    rpm_limiter: Arc<RpmLimiter>,
    global_request_limiter: Arc<crate::global_request_limiter::GlobalRequestLimiter>,
    codex_session_capacity: Arc<codex_capacity::CodexSessionCapacity>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    anthropic_channel_cooldowns: Arc<AnthropicChannelCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    codex_session_rejection: Arc<CodexSessionRejection>,
    structured_review_sessions: Arc<structured_review_session::StructuredReviewSessionManager>,
    kiro_request_scheduler: Arc<KiroRequestScheduler>,
    kiro_session_affinity: Arc<KiroSessionAffinity>,
    kiro_latency_ranker: Arc<KiroLatencyRanker>,
    request_activity: Arc<RequestActivityTracker>,
    admin_key_store: Arc<dyn AdminKeyStore>,
    moderation_gate: Arc<crate::moderation::ModerationGate>,
    kiro_model_registry: Arc<crate::kiro_models::KiroModelRegistry>,
}

struct ForcedProxyRouteStore {
    inner: Arc<dyn ProviderRouteStore>,
    proxy: ProviderProxyConfig,
}

/// In-process request limiter for authenticated provider requests.
pub struct RequestLimiter {
    scopes: Mutex<HashMap<String, LimitScope>>,
    codex_queue: Arc<codex_admission_queue::CodexAdmissionQueue>,
}

impl Default for RequestLimiter {
    fn default() -> Self {
        Self {
            scopes: Mutex::default(),
            codex_queue: Arc::new(
                codex_admission_queue::CodexAdmissionQueue::with_capacity_signal(Arc::new(
                    tokio::sync::Notify::new(),
                )),
            ),
        }
    }
}

#[derive(Default)]
struct LimitScope {
    in_flight: u64,
    last_start: Option<Instant>,
}

/// Drop guard for one admitted key or account request.
pub struct LimitPermit {
    codex_rpm: Option<RpmReservation>,
    limiter: Arc<RequestLimiter>,
    scope: String,
}

/// Structured reason a shared key/account request limit rejected admission.
#[derive(Debug, Clone)]
pub struct LimitRejection {
    /// Stable rejection category.
    pub reason: &'static str,
    /// Current in-flight request count for the scope.
    pub in_flight: u64,
    /// Configured concurrency limit, when any.
    pub max_concurrency: Option<u64>,
    /// Configured minimum start interval, when any.
    pub min_start_interval_ms: Option<u64>,
    /// Recommended wait before retrying admission.
    pub wait: Option<Duration>,
    /// Time since the previous admitted start.
    pub elapsed_since_last_start_ms: Option<u64>,
}

#[derive(Default)]
struct CodexAccountCooldowns {
    blocked_until: Mutex<HashMap<String, Instant>>,
    limit_blocked_until: Mutex<HashMap<(String, String), Instant>>,
    overload_blocked_until: Mutex<HashMap<(String, String), Instant>>,
    limits_by_account_model: Mutex<HashMap<(String, String), String>>,
}

/// Request-path cooldowns for direct Anthropic upstream channels, keyed by
/// channel name. Same local/ephemeral semantics as [`CodexAccountCooldowns`].
#[derive(Default)]
struct AnthropicChannelCooldowns {
    blocked_until: Mutex<HashMap<String, Instant>>,
}

#[derive(Debug, Clone, Copy)]
struct ActiveCooldown {
    remaining: Duration,
}

/// Provider runtime dispatch after key authentication succeeds.
#[async_trait]
pub trait ProviderDispatcher: Send + Sync {
    /// Dispatch an authenticated request to the selected provider runtime.
    async fn dispatch(
        &self,
        key: AuthenticatedKey,
        request: Request<Body>,
        deps: ProviderDispatchDeps,
    ) -> Response;
}

struct DefaultProviderDispatcher;

struct CodexUpstreamResponseContext {
    prepared: PreparedGatewayRequest,
    key: AuthenticatedKey,
    route: ProviderCodexRoute,
    control_store: Arc<dyn ControlStore>,
    codex_session_rejection: Arc<CodexSessionRejection>,
    moderation_gate: Arc<crate::moderation::ModerationGate>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    affinity_config: CodexAffinityRuntimeConfig,
    upstream_error_cooldown: Duration,
    codex_affinity_id: Option<CodexAffinityId>,
    permits: Vec<LimitPermit>,
    usage_meta: ProviderUsageMetadata,
}

struct CodexUpstreamResponseParts {
    status: StatusCode,
    upstream_headers: reqwest::header::HeaderMap,
    content_type: String,
    bytes: Bytes,
}

struct CodexCompletedResponseContext {
    prepared: PreparedGatewayRequest,
    key: AuthenticatedKey,
    route: ProviderCodexRoute,
    control_store: Arc<dyn ControlStore>,
    codex_session_rejection: Arc<CodexSessionRejection>,
    moderation_gate: Arc<crate::moderation::ModerationGate>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    affinity_config: CodexAffinityRuntimeConfig,
    upstream_error_cooldown: Duration,
    codex_affinity_id: Option<CodexAffinityId>,
    permits: Vec<LimitPermit>,
    usage_meta: ProviderUsageMetadata,
}

struct CodexStreamContext {
    prepared: PreparedGatewayRequest,
    key: AuthenticatedKey,
    route: ProviderCodexRoute,
    control_store: Arc<dyn ControlStore>,
    codex_session_rejection: Arc<CodexSessionRejection>,
    moderation_gate: Arc<crate::moderation::ModerationGate>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    affinity_config: CodexAffinityRuntimeConfig,
    upstream_error_cooldown: Duration,
    codex_affinity_id: Option<CodexAffinityId>,
    permits: Vec<LimitPermit>,
    usage_meta: ProviderUsageMetadata,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KiroRemoteMediaKind {
    Image,
    Document,
}

#[derive(Debug, Clone, Copy)]
struct KiroRemoteMediaRequest<'a> {
    url: &'a str,
    kind: KiroRemoteMediaKind,
}

#[derive(Debug)]
struct ResolvedKiroRemoteMedia {
    media_type: Option<String>,
    bytes: Bytes,
}

#[derive(Debug)]
struct KiroRemoteMediaResolutionError {
    message: String,
}

#[async_trait]
trait KiroRemoteMediaFetcher: Sync {
    async fn fetch(
        &self,
        request: KiroRemoteMediaRequest<'_>,
    ) -> Result<ResolvedKiroRemoteMedia, KiroRemoteMediaResolutionError>;
}

struct ReqwestKiroRemoteMediaFetcher {
    client: reqwest::Client,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct StrippedKiroRemoteMediaSource {
    message_index: usize,
    block_index: usize,
    block_type: String,
    url_summary: String,
}

struct PendingKiroRemoteMediaSource {
    kind: KiroRemoteMediaKind,
    block_type: &'static str,
    url: String,
    source_media_type: Option<String>,
}

struct KiroResponseContext {
    decision_pool: kiro_decision::pool::DecisionPool,
    key: AuthenticatedKey,
    route: ProviderKiroRoute,
    public_path: String,
    model: String,
    /// Immutable client identity, independent of routing and usage accounting.
    response_model: String,
    request_input_tokens: i32,
    thinking_enabled: bool,
    hidden_thinking_enabled: bool,
    tool_name_map: std::collections::HashMap<String, String>,
    structured_output_tool_name: Option<String>,
    empty_response_retry_enabled: bool,
    truncated_response_retry_enabled: bool,
    stream_error_retry_enabled: bool,
    moderation_gate: Arc<crate::moderation::ModerationGate>,
    moderation_session_id: Option<String>,
    refusal_attempt: Option<kiro_policy::KiroRefusalAttempt>,
    client_request_body: Bytes,
    route_store: Arc<dyn ProviderRouteStore>,
    rpm_limiter: Arc<RpmLimiter>,
    upstream_url: String,
    upstream_request_body: Bytes,
    cache_ctx: KiroCacheContext,
    policy_fallback: Option<KiroPolicyFallbackPlan>,
    control_store: Arc<dyn ControlStore>,
    kiro_cache_simulator: Arc<KiroCacheSimulator>,
    usage_meta: ProviderUsageMetadata,
    affinity_update: Option<KiroResponseAffinityUpdate>,
    kiro_request_scheduler: Arc<KiroRequestScheduler>,
    _key_permit: Arc<LimitPermit>,
    _account_permit: KiroRequestLease,
}

#[derive(Clone)]
struct KiroPolicyFallbackPlan {
    context_compaction_enabled: bool,
    implicit_model_effort: Option<String>,
    source_model: String,
    source_upstream_model: String,
    configured_model: String,
    payload: MessagesRequest,
    resolved_session: ResolvedConversationId,
    request_profile: Option<KiroRequestProfile>,
    model_registry: Arc<crate::kiro_models::KiroModelRegistry>,
}

struct KiroPolicyFallbackRequest {
    compacted_input_tokens: Option<i32>,
    source_model: String,
    source_upstream_model: String,
    configured_model: String,
    model: String,
    upstream_request_body: Bytes,
    cache_ctx: KiroCacheContext,
    thinking_enabled: bool,
    hidden_thinking_enabled: bool,
    tool_name_map: std::collections::HashMap<String, String>,
    structured_output_tool_name: Option<String>,
    empty_response_retry_enabled: bool,
    truncated_response_retry_enabled: bool,
    stream_error_retry_enabled: bool,
}

struct KiroResponseAffinityUpdate {
    affinity: Arc<KiroSessionAffinity>,
    identity: kiro_session_affinity::HistoryIdentity,
}

struct KiroWebsearchDispatch {
    key: AuthenticatedKey,
    payload: MessagesRequest,
    query: String,
    routes: Vec<ProviderKiroRoute>,
    control_store: Arc<dyn ControlStore>,
    route_store: Arc<dyn ProviderRouteStore>,
    rpm_limiter: Arc<RpmLimiter>,
    kiro_request_scheduler: Arc<KiroRequestScheduler>,
    kiro_session_affinity: Arc<KiroSessionAffinity>,
    kiro_latency_ranker: Arc<KiroLatencyRanker>,
    affinity_session_id: Option<String>,
    model_group_preferred_account_names: Option<HashSet<String>>,
    request_input_tokens: i32,
    account_attempt_limit: usize,
    usage_meta: ProviderUsageMetadata,
    key_permit: Arc<LimitPermit>,
}

struct WebsearchResponseInput {
    key: AuthenticatedKey,
    route: ProviderKiroRoute,
    payload: MessagesRequest,
    query: String,
    tool_use_id: String,
    search_results: Option<websearch::WebSearchResults>,
    request_input_tokens: i32,
    status: StatusCode,
    control_store: Arc<dyn ControlStore>,
    usage_meta: ProviderUsageMetadata,
    capture_request_details: bool,
    _key_permit: Arc<LimitPermit>,
    _account_permit: KiroRequestLease,
}

const KIRO_EMPTY_STREAM_MAX_RETRIES: usize = 2;
/// All timeout/transport retry causes share this request-wide budget. Once two
/// same-account retries have been used, route establishment must fail over to
/// another account instead of resetting a fresh budget in each protocol phase.
/// Cyber/policy model fallback is not charged against this budget: a CYBER
/// refusal must still try the configured fallback model before the session is
/// banned.
const KIRO_SAME_ACCOUNT_RETRY_LIMIT: u64 = 2;

struct KiroPeekedStream {
    status: StatusCode,
    buffered_prefix: Bytes,
    remaining: futures_util::stream::BoxStream<'static, Result<Bytes, reqwest::Error>>,
    /// Time already spent waiting for a token-bearing frame before the
    /// downstream response body was created. This keeps the 90-second Kiro
    /// token-idle budget independent from the short prelude used to inspect
    /// refusal/error frames.
    idle_wait_remaining: std::time::Duration,
    /// Whether the buffered prefix contains at least one complete event
    /// stream frame. Partial prefixes must be decoded by the relay after the
    /// response headers have been sent.
    prefetched_complete_frame: bool,
}

enum KiroStreamPeekError {
    Empty,
    Incomplete,
    TokenIdleTimeout,
    Decode(String),
    Read(reqwest::Error),
}

#[derive(Clone)]
struct KiroCacheContext {
    credit_floor_burst: Option<Arc<kiro_credit_floor_burst::BurstRequest>>,
    policy: KiroCachePolicy,
    simulation_config: KiroCacheSimulationConfig,
    projection: RuntimePromptProjection,
    prefix_cache_match: llm_access_kiro::cache_sim::PrefixCacheMatch,
    conversation_id: String,
    cache_kmodels: BTreeMap<String, f64>,
    billable_model_multipliers: BTreeMap<String, f64>,
    system_prompt_token_offset: llm_access_core::store::KiroSystemPromptTokenOffset,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamRecordState {
    Pending,
    Completed,
    InternalFailure,
}

struct CodexStreamRecordGuard {
    prepared: PreparedGatewayRequest,
    key: AuthenticatedKey,
    route: ProviderCodexRoute,
    control_store: Arc<dyn ControlStore>,
    affinity_config: CodexAffinityRuntimeConfig,
    status: StatusCode,
    usage_meta: ProviderUsageMetadata,
    usage_collector: SseUsageCollector,
    state: StreamRecordState,
    record_committed: bool,
}

struct KiroStreamRecordGuard {
    control_store: Arc<dyn ControlStore>,
    key: AuthenticatedKey,
    route: ProviderKiroRoute,
    endpoint: String,
    model: String,
    status: StatusCode,
    cache_ctx: KiroCacheContext,
    usage_meta: ProviderUsageMetadata,
    stream_ctx: StreamContext,
    state: StreamRecordState,
    record_committed: bool,
    recorded: Option<tokio::sync::oneshot::Sender<()>>,
}

const KIRO_REQUEST_SESSION_ID_HEADERS: [&str; 13] = [
    "x-kiro-conversation-id",
    "x-kiro-session-id",
    "x-opencode-session-id",
    "x-opencode-session",
    "x-session-affinity",
    "x-claude-code-session-id",
    "x-codex-session-id",
    "x-openclaw-session-id",
    "conversation_id",
    "conversation-id",
    "session_id",
    "session-id",
    "x-session-id",
];

#[derive(Debug, Clone, Copy)]
struct KiroCacheUsageAdjustment {
    real_input_uncached_tokens: i32,
    real_input_cached_tokens: i32,
}

#[derive(Debug, Clone, Copy)]
struct KiroUsageSummary {
    input_uncached_tokens: i32,
    input_cached_tokens: i32,
    output_tokens: i32,
    credit_usage: Option<f64>,
    credit_usage_missing: bool,
    cache_adjustment: Option<KiroCacheUsageAdjustment>,
    credit_input_floor_adjustment:
        Option<llm_access_kiro::cache_policy::KiroCreditInputFloorAdjustment>,
    upstream_token_usage: Option<llm_access_kiro::wire::TokenUsage>,
}

#[derive(Debug, Clone, Copy)]
struct KiroUsageInputs {
    request_input_tokens: i32,
    context_input_tokens: Option<i32>,
    context_usage_min_request_tokens: u64,
    output_tokens: i32,
    credit_usage: Option<f64>,
    credit_usage_missing: bool,
    cache_estimation_enabled: bool,
    upstream_token_usage: Option<llm_access_kiro::wire::TokenUsage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ProviderClientCacheKey {
    proxy_url: String,
    proxy_username: Option<String>,
    proxy_password: Option<String>,
}

static DEFAULT_PROVIDER_CLIENT: std::sync::LazyLock<reqwest::Client> =
    std::sync::LazyLock::new(|| {
        build_provider_client(None).expect("default provider client should build")
    });
static PROVIDER_CLIENT_CACHE: std::sync::LazyLock<
    Mutex<LruCache<ProviderClientCacheKey, reqwest::Client>>,
> = std::sync::LazyLock::new(|| Mutex::new(LruCache::new(provider_client_cache_capacity())));
static DEFAULT_ANTHROPIC_UPSTREAM_CLIENT: std::sync::LazyLock<reqwest::Client> =
    std::sync::LazyLock::new(|| {
        build_anthropic_upstream_client(None)
            .expect("default anthropic upstream client should build")
    });
static ANTHROPIC_UPSTREAM_CLIENT_CACHE: std::sync::LazyLock<
    Mutex<LruCache<ProviderClientCacheKey, reqwest::Client>>,
> = std::sync::LazyLock::new(|| Mutex::new(LruCache::new(provider_client_cache_capacity())));
static KIRO_REMOTE_MEDIA_CLIENT: std::sync::LazyLock<reqwest::Client> =
    std::sync::LazyLock::new(|| {
        reqwest::Client::builder()
            .timeout(KIRO_REMOTE_MEDIA_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(kiro_media::PrivateFilteringDnsResolver))
            .pool_idle_timeout(provider_client_pool_idle_timeout())
            .pool_max_idle_per_host(provider_client_pool_max_idle_per_host())
            .tcp_keepalive(Duration::from_secs(30))
            .build()
            .expect("kiro remote media client should build")
    });
struct KiroUsageRecord<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    route: &'a ProviderKiroRoute,
    endpoint: &'a str,
    model: &'a str,
    status: StatusCode,
    usage: KiroUsageSummary,
    cache_ctx: &'a KiroCacheContext,
    meta: &'a ProviderUsageMetadata,
}

struct KiroPreflightFailureRecord<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    route: &'a ProviderKiroRoute,
    endpoint: &'a str,
    model: &'a str,
    status: StatusCode,
    meta: &'a mut ProviderUsageMetadata,
    cache_simulator: &'a KiroCacheSimulator,
}

struct KiroThinkingGuardUsageRecord<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    model: &'a str,
    status: StatusCode,
    meta: &'a ProviderUsageMetadata,
}

struct KiroSelectionFailureRecord<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    model: Option<&'a str>,
    status: StatusCode,
    meta: &'a ProviderUsageMetadata,
}

struct KiroWebsearchUsageRecord<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    route: &'a ProviderKiroRoute,
    model: &'a str,
    status: StatusCode,
    usage: KiroUsageSummary,
    meta: &'a ProviderUsageMetadata,
    capture_request_details: bool,
}

#[derive(Debug, Clone)]
struct CodexAuthSnapshot {
    access_token: String,
    account_id: Option<String>,
    installation_id: String,
    is_fedramp_account: bool,
}

#[derive(Debug, Default)]
struct CodexTurnMetadataHeader {
    session_id: Option<String>,
    thread_id: Option<String>,
}

#[derive(Debug, Default)]
struct CodexUpstreamSessionHeaders {
    session_id: Option<String>,
    thread_id: Option<String>,
    client_request_id: Option<String>,
}

struct CompletedCodexSse {
    response: Value,
    usage: Option<UsageBreakdown>,
}

struct CompletedCodexSseError {
    status: StatusCode,
    message: String,
    body: Option<String>,
}

#[derive(Default)]
struct CompletedCodexSseAccumulator {
    response: Option<Value>,
    incomplete: Option<Value>,
    usage: Option<UsageBreakdown>,
    output_items: BTreeMap<u64, Value>,
    delta_text: String,
    done_text: Option<String>,
    fallback_item_id: Option<String>,
    failure: Option<Value>,
}

struct SsePayload {
    event: Option<String>,
    data: String,
}

struct CodexPreflightFailureRecord<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    model: Option<String>,
    status: StatusCode,
    meta: &'a mut ProviderUsageMetadata,
}

#[cfg(test)]
#[allow(
    clippy::await_holding_lock,
    reason = "provider tests serialize process-wide upstream env var overrides across awaited \
              requests"
)]
mod tests;

/// Session snapshot lifecycle retained by the HTTP serve loop.
pub(crate) struct CodexSessionPersistence {
    kiro: Arc<KiroSessionAffinity>,
    capacity: Arc<codex_capacity::CodexSessionCapacity>,
    store: Arc<dyn ControlStore>,
}

impl CodexSessionPersistence {
    pub(crate) fn configure_kiro(
        &self,
        config: &llm_access_store::request_cache::RequestCacheConfig,
    ) -> anyhow::Result<()> {
        self.kiro.configure(config)
    }

    pub(crate) fn start(&self) {
        self.capacity.spawn_persistence(Arc::clone(&self.store));
    }
    pub(crate) async fn flush(&self) -> anyhow::Result<()> {
        self.capacity.persist(self.store.as_ref()).await
    }
}
