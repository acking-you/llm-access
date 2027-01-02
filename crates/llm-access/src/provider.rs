//! Provider-facing HTTP entrypoints for `llm-access`.

mod anthropic_upstream_diagnostics;
mod anthropic_upstream_dispatch;
mod anthropic_upstream_payload;
mod client;
mod content_review;
mod entry;
mod errors;
mod hosted_tools;
mod instructions;
pub(crate) mod managed_review;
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
pub(crate) mod kiro_suspension;
mod kiro_thinking_guard;
mod kiro_timeout;
mod kiro_usage;
pub(crate) mod liftgate;
mod limiter;
mod local_probe;
mod moderation_fallback;
mod request_fallback;
mod response_model;
pub(crate) mod review_pool;
mod route_selection;
mod state;
mod stream_guards;
mod structured_review;
mod structured_review_kiro;
mod structured_review_opencode;
mod upstream_protocol;
mod usage_meta;
mod util;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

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
pub use entry::{provider_entry, provider_entry_handler};

/// In-process binding. Never accepted from a client header.
#[derive(Clone)]
pub(crate) struct ConsoleKey(pub(crate) String);
pub(crate) use errors::retry_after_header_duration;
use errors::{anthropic_json_error, summarize_error_bytes};
#[cfg(test)]
use errors::{
    daily_request_limit_cooldown, kiro_rate_limit_cooldown, kiro_retry_after_hint_duration,
    kiro_text_is_content_length_exceeded, randomized_same_account_retry_delay,
    transient_invalid_model_cooldown, SameAccountRetryReason,
};
pub(crate) use kiro_capabilities::{
    claude_access, fetch_kiro_model_catalog_for_sync, ListAvailableModelsResponse,
};
pub(crate) use kiro_dispatch::call_kiro_generate_for_route;
#[cfg(test)]
use kiro_dispatch::{account_names_for_kiro_routing_identity, call_kiro_mcp_for_route};
#[cfg(test)]
use kiro_media::{resolve_kiro_remote_media_sources_with_fetcher, strip_kiro_remote_media_sources};
#[cfg(test)]
use kiro_model::{build_kiro_cache_context, override_kiro_thinking_from_model_name};
#[cfg(test)]
use kiro_protocol::normalized_kiro_messages_path;
#[cfg(test)]
use kiro_usage::{
    anthropic_usage_json_with_policy, kiro_billable_tokens_with_multipliers,
    normalize_kiro_kmodel_name, record_kiro_usage, record_kiro_websearch_usage,
};
pub(crate) use llm_access_core::rpm_limiter::{RpmLimitRejection, RpmLimiter, RpmReservation};
use llm_access_core::{
    store::{
        AdminConfigStore, AdminKeyStore, AuthenticatedKey, ControlStore, ProviderKiroRoute,
        ProviderProxyConfig, ProviderRouteStore,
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
use route_selection::{select_kiro_route_with_account_permit, selection_ordered_kiro_routes};

pub(crate) use self::kiro_session_affinity::KiroSessionAffinity;
use crate::{
    activity::RequestActivityTracker, geoip::GeoIpResolver, kiro_latency::KiroLatencyRanker,
};

const MAX_PROVIDER_PROXY_BODY_BYTES: usize = 32 * 1024 * 1024;
const KIRO_PROVIDER_AWS_SDK_VERSION: &str = "1.0.0";
const KIRO_REMOTE_IMAGE_MAX_BYTES: usize = 1_000_000;
const KIRO_REMOTE_DOCUMENT_MAX_BYTES: usize = 8 * 1024 * 1024;
const KIRO_REMOTE_MEDIA_TIMEOUT: Duration = Duration::from_secs(15);
const KIRO_LAST_MESSAGE_PART_PREVIEW_CHARS: usize = 320;
const KIRO_LAST_MESSAGE_TOTAL_PREVIEW_CHARS: usize = 1_024;
const DEFAULT_PROVIDER_CLIENT_CACHE_CAPACITY: usize = 50;
const MAX_PROVIDER_CLIENT_CACHE_CAPACITY: usize = 128;
const DEFAULT_PROVIDER_CLIENT_POOL_IDLE_TIMEOUT_SECONDS: u64 = 600;
const MIN_PROVIDER_CLIENT_POOL_IDLE_TIMEOUT_SECONDS: u64 = 30;
const MAX_PROVIDER_CLIENT_POOL_IDLE_TIMEOUT_SECONDS: u64 = 3600;
const DEFAULT_PROVIDER_CLIENT_POOL_MAX_IDLE_PER_HOST: usize = 4;
const MAX_PROVIDER_CLIENT_POOL_MAX_IDLE_PER_HOST: usize = 16;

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
    protocol_trace: upstream_protocol::Trace,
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
    kiro_safeguard_usage: Vec<kiro_safeguards::ReviewUsage>,
    kiro_safeguard_synthetic_usage: Option<kiro_safeguards::SyntheticUsage>,
    kiro_refusal_turn: Option<Arc<kiro_policy::protection::Turn>>,
    kiro_classifier_request: bool,
    kiro_model_fallback_header: Option<String>,
    kiro_upstream_request_id: Option<String>,
}

#[derive(Debug, Clone)]
struct KiroThinkingGuardDiagnostics {
    json: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StructuredReviewKind {
    KiroThinkingGuard,
    Content,
}

impl StructuredReviewKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::KiroThinkingGuard => "kiro_thinking_guard",
            Self::Content => "content",
        }
    }

    fn special_request_type(self) -> &'static str {
        match self {
            Self::KiroThinkingGuard => "kiro_thinking_guard_review",
            Self::Content => "content_review",
        }
    }
}



/// Shared provider request state.
#[derive(Clone)]
pub struct ProviderState {
    pub(crate) recent_refusals: Arc<crate::usage_query::recent::RecentRefusals>,
    block_unknown_with_system: bool,
    kiro_native_tools: bool,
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
    gc_wheel: Arc<llm_access_support::gc::GcWheel>,
    anthropic_channel_cooldowns: Arc<AnthropicChannelCooldowns>,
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
    // Request-local. Also follows delayed fallback after the handler returns.
    native_tools: Option<Arc<request_usage::NativeTools>>,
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
    anthropic_channel_cooldowns: Arc<AnthropicChannelCooldowns>,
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
#[derive(Default)]
pub struct RequestLimiter {
    scopes: Mutex<HashMap<String, LimitScope>>,
}


#[derive(Default)]
struct LimitScope {
    in_flight: u64,
    last_start: Option<Instant>,
}

/// Drop guard for one admitted key or account request.
pub struct LimitPermit {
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

/// Request-path cooldowns for direct Anthropic upstream channels, keyed by
/// channel name. These entries are process-local.
#[derive(Default)]
struct AnthropicChannelCooldowns {
    blocked_until: Mutex<HashMap<String, Instant>>,
}

#[derive(Debug, Clone, Copy)]
struct ActiveCooldown {
    remaining: Duration,
}

/// Provider runtime dispatch after key authentication succeeds.
#[llm_access_erased::erased(ProviderDispatcher)]
pub trait NativeProviderDispatcher: Send + Sync {
    /// Dispatch an authenticated request to the selected provider runtime.
    fn dispatch(
        &self,
        key: AuthenticatedKey,
        request: Request<Body>,
        deps: ProviderDispatchDeps,
    ) -> impl std::future::Future<Output = Response> + Send;
}

struct DefaultProviderDispatcher;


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

trait KiroRemoteMediaFetcher: Sync {
    fn fetch(
        &self,
        request: KiroRemoteMediaRequest<'_>,
    ) -> impl std::future::Future<
        Output = Result<ResolvedKiroRemoteMedia, KiroRemoteMediaResolutionError>,
    > + Send;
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
    refusal_attempt: Option<kiro_policy::KiroRefusalAttempt>,
    client_request_body: Bytes,
    route_store: Arc<dyn ProviderRouteStore>,
    rpm_limiter: Arc<RpmLimiter>,
    upstream_url: String,
    upstream_request_body: llm_access_kiro::canonical::Compiled,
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
    /// Actual alternate IDs, scoped to this account and this turn.
    tried: Vec<String>,
    tool_bridge: llm_access_kiro::canonical::native_tools::ToolBridge,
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
    switch_index: usize,
    switch_limit: usize,
    selection: &'static str,
    configured_skip: Option<&'static str>,
    compacted_input_tokens: Option<i32>,
    client_tool_result_count: usize,
    source_model: String,
    source_upstream_model: String,
    configured_model: String,
    model: String,
    upstream_request_body: llm_access_kiro::canonical::Compiled,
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
    prefetched: Vec<llm_access_kiro::wire::Event>,
    remaining: kiro_responses::EventStream,
    /// Time already spent waiting for a token-bearing frame before the
    /// downstream response body was created. This keeps the 90-second Kiro
    /// token-idle budget independent from the short prelude used to inspect
    /// refusal/error frames.
    idle_wait_remaining: std::time::Duration,
}

enum KiroStreamPeekError {
    Empty,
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

#[cfg(test)]
#[allow(
    clippy::await_holding_lock,
    reason = "provider tests serialize process-wide upstream env var overrides across awaited \
              requests"
)]
mod tests;
