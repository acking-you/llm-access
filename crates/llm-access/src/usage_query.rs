//! Reusable usage query JSON contract for API and worker routes.

#![cfg_attr(
    not(feature = "duckdb-runtime"),
    allow(dead_code, reason = "the API binary builds usage routes without an embedded DuckDB")
)]

use std::sync::{Arc, RwLock};

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use llm_access_core::{
    store::{
        KiroLatencyRankingQuery, ProxyTrafficQuery, UsageAnalyticsStore, UsageChartPoint,
        UsageEventInspection, UsageEventPage, UsageEventQuery, UsageEventScan, UsageEventSource,
        UsageEventStatusKind, UsageMetricsQuery, DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS,
    },
    usage::{UsageEvent, UsageUpstreamRequest},
};
use serde::{Deserialize, Serialize};

pub(crate) mod recent;

const DEFAULT_ADMIN_USAGE_LIMIT: usize = 20;
const MAX_ADMIN_USAGE_LIMIT: usize = 200;
const DEFAULT_USAGE_CHART_BUCKET_MS: i64 = 60 * 60 * 1000;
const DEFAULT_USAGE_CHART_BUCKETS: usize = 24;
const MAX_USAGE_CHART_BUCKETS: usize = 168;
const DEFAULT_USAGE_METRICS_WINDOW: &str = "1h";
const DEFAULT_USAGE_METRICS_TOP_LIMIT: usize = 10;
const MAX_USAGE_METRICS_TOP_LIMIT: usize = 20;
const DEFAULT_PROXY_TRAFFIC_WINDOW_MS: i64 = 30 * 24 * 60 * 60 * 1000;
const DEFAULT_PROXY_TRAFFIC_BUCKET_MS: i64 = 60 * 60 * 1000;
const MIN_PROXY_TRAFFIC_BUCKET_MS: i64 = 5 * 60 * 1000;
const MAX_PROXY_TRAFFIC_BUCKET_MS: i64 = 24 * 60 * 60 * 1000;
const MAX_PROXY_TRAFFIC_BUCKETS: i64 = 1_000;
const HOUR_MS: i64 = 60 * 60 * 1000;

/// Query options for usage list endpoints.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ListUsageEventsRequest {
    #[serde(default)]
    review_routes: bool,
    /// Only clients that understand HTTP 202 should opt in.
    #[serde(default)]
    progressive: bool,
    #[serde(default)]
    harness: Option<String>,
    #[serde(default)]
    harness_signature: Option<String>,
    #[serde(default)]
    key_id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    account_name: Option<String>,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    status_code: Option<i32>,
    #[serde(default)]
    status_kind: Option<String>,
    #[serde(default)]
    start_ms: Option<i64>,
    #[serde(default)]
    end_ms: Option<i64>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    provider_type: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    offset: Option<usize>,
}

/// Query options for recent usage monitoring metrics.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct UsageMetricsRequest {
    #[serde(default)]
    provider_type: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    window: Option<String>,
    #[serde(default)]
    top_limit: Option<usize>,
}

/// Query options for API-side Kiro latency routing weights.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct KiroLatencyRankingRequest {
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    window: Option<String>,
}

/// Query options for per-proxy traffic analytics.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ProxyTrafficRequest {
    #[serde(default)]
    proxy_config_id: Option<String>,
    #[serde(default)]
    provider_type: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    start_ms: Option<i64>,
    #[serde(default)]
    end_ms: Option<i64>,
    #[serde(default)]
    bucket_ms: Option<i64>,
}

/// Aggregate totals over the full filtered result set.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct AdminUsageTotalsView {
    pub(crate) event_count: usize,
    pub(crate) input_uncached_tokens: u64,
    pub(crate) input_cached_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) billable_tokens: u64,
    #[serde(default)]
    pub(crate) credit_total: f64,
    #[serde(default)]
    pub(crate) credit_missing_events: u64,
}

/// Paginated usage response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AdminUsageEventsResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) archive_gap: Option<llm_access_core::store::UsageArchiveGap>,
    pub(crate) total: usize,
    pub(crate) offset: usize,
    pub(crate) limit: usize,
    pub(crate) has_more: bool,
    pub(crate) current_rpm: u32,
    pub(crate) current_in_flight: u32,
    #[serde(default = "default_usage_analytics_retention_days")]
    pub(crate) retention_days: u64,
    #[serde(default)]
    pub(crate) totals: AdminUsageTotalsView,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) unknown_harnesses: Vec<llm_access_core::store::UnknownHarnessGroup>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) review_routes: Option<llm_access_core::store::UsageReviewRoutes>,
    pub(crate) events: Vec<AdminUsageEventView>,
    pub(crate) generated_at: i64,
}

fn default_usage_analytics_retention_days() -> u64 {
    DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS
}

/// Summary usage event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AdminUsageEventView {
    pub(crate) id: String,
    /// Provider for the event, used by the operator console's scoped views.
    #[serde(default)]
    pub(crate) provider_type: String,
    pub(crate) key_id: String,
    pub(crate) key_name: String,
    pub(crate) account_name: Option<String>,
    pub(crate) request_method: String,
    pub(crate) request_url: String,
    pub(crate) latency_ms: i32,
    pub(crate) routing_wait_ms: Option<i32>,
    pub(crate) upstream_headers_ms: Option<i32>,
    pub(crate) post_headers_body_ms: Option<i32>,
    pub(crate) request_body_bytes: Option<u64>,
    pub(crate) request_body_read_ms: Option<i32>,
    pub(crate) request_json_parse_ms: Option<i32>,
    pub(crate) pre_handler_ms: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) route_resolve_ms: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) route_snapshot_ms: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) route_account_views_ms: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rpm_normalize_ms: Option<i32>,
    /// Time until the first complete AWS EventStream frame for Kiro.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) first_kiro_frame_ms: Option<i32>,
    pub(crate) first_sse_write_ms: Option<i32>,
    pub(crate) stream_finish_ms: Option<i32>,
    pub(crate) stream_completed_cleanly: Option<bool>,
    pub(crate) downstream_disconnect: Option<bool>,
    /// Stable reason captured when the downstream stream ended incomplete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) downstream_disconnect_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) final_event_type: Option<String>,
    pub(crate) bytes_streamed: Option<u64>,
    pub(crate) other_latency_ms: Option<i32>,
    pub(crate) quota_failover_count: u64,
    pub(crate) same_account_retry_count: u64,
    pub(crate) same_account_retry_delay_ms: i64,
    pub(crate) same_account_retry_reasons: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) routing_diagnostics_json: Option<String>,
    pub(crate) endpoint: String,
    pub(crate) model: Option<String>,
    pub(crate) mapped_model: Option<String>,
    pub(crate) status_code: i32,
    pub(crate) input_uncached_tokens: u64,
    pub(crate) input_cached_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) billable_tokens: u64,
    pub(crate) usage_missing: bool,
    pub(crate) credit_usage: Option<f64>,
    pub(crate) credit_usage_missing: bool,
    pub(crate) client_ip: String,
    pub(crate) ip_region: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_message_content: Option<String>,
    /// Inline error message surfaced directly in the list so operators never
    /// need to open the detail view to read why a request failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error_message: Option<String>,
    /// Stable upstream error class for failed requests, when classified.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error_class: Option<String>,
    /// Whether this event belongs to a permanently rejected Codex session.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) session_blocked: bool,
    /// Number of images returned by a Codex image generation/edit request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) response_image_count: Option<i64>,
    pub(crate) created_at: i64,
}

/// Omitted for the original complete response used by exports and older
/// clients.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum UsageDetailView {
    #[default]
    Full,
    Inspect,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct UsageDetailQuery {
    #[serde(default)]
    view: UsageDetailView,
}

/// Usage detail response.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct AdminUsageEventDetailView {
    #[serde(flatten)]
    event: AdminUsageEventView,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    payload_deferred: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    harness_prompt: Option<String>,
    request_headers_json: String,
    upstream_request: UsageUpstreamRequest,
    client_request_body_json: Option<llm_access_core::usage::UsageBody>,
    upstream_request_body_json: Option<llm_access_core::usage::UsageBody>,
    full_request_json: Option<llm_access_core::usage::UsageBody>,
    error_body: Option<String>,
    response_body: Option<String>,
}

/// Chart query options.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UsageChartRequest {
    pub(crate) key_id: String,
    #[serde(default)]
    pub(crate) start_ms: Option<i64>,
    #[serde(default)]
    pub(crate) bucket_ms: Option<i64>,
    #[serde(default)]
    pub(crate) bucket_count: Option<usize>,
}

/// Usage chart response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct UsageChartResponse {
    pub(crate) chart_points: Vec<UsageChartPointView>,
}

/// One chart bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct UsageChartPointView {
    pub(crate) bucket_start_ms: i64,
    pub(crate) tokens: u64,
}

/// Worker query route state.
#[derive(Clone)]
pub(crate) struct UsageQueryState {
    pub(crate) usage_analytics_store: Arc<dyn UsageAnalyticsStore>,
    pub(crate) retention_days: Arc<RwLock<u64>>,
}

/// List all LLM usage events.
pub(crate) async fn list_llm_usage_events(
    State(state): State<UsageQueryState>,
    Query(request): Query<ListUsageEventsRequest>,
) -> Response {
    list_usage_events(state, request, None).await
}

/// List Kiro usage events.
pub(crate) async fn list_kiro_usage_events(
    State(state): State<UsageQueryState>,
    Query(request): Query<ListUsageEventsRequest>,
) -> Response {
    list_usage_events(state, request, Some("kiro")).await
}

/// Return one LLM usage event.
pub(crate) async fn get_llm_usage_event(
    State(state): State<UsageQueryState>,
    Path(event_id): Path<String>,
    Query(request): Query<UsageDetailQuery>,
) -> Response {
    get_usage_event(state, event_id, None, request.view).await
}

/// Return one Kiro usage event.
pub(crate) async fn get_kiro_usage_event(
    State(state): State<UsageQueryState>,
    Path(event_id): Path<String>,
    Query(request): Query<UsageDetailQuery>,
) -> Response {
    get_usage_event(state, event_id, Some("kiro"), request.view).await
}

/// Return chart buckets for a public usage key.
pub(crate) async fn usage_chart_points(
    State(state): State<UsageQueryState>,
    Query(request): Query<UsageChartRequest>,
) -> Response {
    let key_id = request.key_id.trim();
    if key_id.is_empty() {
        tracing::warn!("invalid usage chart query: missing key_id");
        return (StatusCode::BAD_REQUEST, "key_id is required").into_response();
    }
    let start_ms = request.start_ms.unwrap_or(0).max(0);
    let bucket_ms = request
        .bucket_ms
        .unwrap_or(DEFAULT_USAGE_CHART_BUCKET_MS)
        .max(1);
    let bucket_count = request
        .bucket_count
        .unwrap_or(DEFAULT_USAGE_CHART_BUCKETS)
        .clamp(1, MAX_USAGE_CHART_BUCKETS);
    match state
        .usage_analytics_store
        .usage_chart_points(key_id, start_ms, bucket_ms, bucket_count)
        .await
    {
        Ok(points) => Json(UsageChartResponse {
            chart_points: points.into_iter().map(UsageChartPointView::from).collect(),
        })
        .into_response(),
        Err(err) => {
            tracing::error!(key_id, error = ?err, "failed to load usage chart");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load usage chart: {err:#}"),
            )
                .into_response()
        },
    }
}

/// Filter options response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct UsageFilterOptionsResponse {
    pub(crate) models: Vec<String>,
    pub(crate) accounts: Vec<String>,
    pub(crate) endpoints: Vec<String>,
}

/// Return distinct model/account/endpoint values for filter autocomplete.
pub(crate) async fn usage_filter_options(
    State(state): State<UsageQueryState>,
    Query(request): Query<ListUsageEventsRequest>,
) -> Response {
    let query = match normalize_usage_query(request, None) {
        Ok(query) => query,
        Err(message) => {
            tracing::warn!(message, "invalid usage filter options query");
            return (StatusCode::BAD_REQUEST, message).into_response();
        },
    };
    match state
        .usage_analytics_store
        .list_usage_filter_options(query)
        .await
    {
        Ok(options) => Json(UsageFilterOptionsResponse {
            models: options.models,
            accounts: options.accounts,
            endpoints: options.endpoints,
        })
        .into_response(),
        Err(err) => {
            tracing::error!(error = ?err, "failed to load usage filter options");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load usage filter options: {err:#}"),
            )
                .into_response()
        },
    }
}

/// Return one recent usage monitoring snapshot.
pub(crate) async fn usage_metrics_snapshot(
    State(state): State<UsageQueryState>,
    Query(request): Query<UsageMetricsRequest>,
) -> Response {
    let query = match normalize_usage_metrics_query(request) {
        Ok(query) => query,
        Err(message) => {
            tracing::warn!(message, "invalid usage metrics query");
            return (StatusCode::BAD_REQUEST, message).into_response();
        },
    };
    match state
        .usage_analytics_store
        .usage_metrics_snapshot(query)
        .await
    {
        Ok(snapshot) => Json(snapshot).into_response(),
        Err(err) => {
            tracing::error!(error = ?err, "failed to load usage metrics snapshot");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load usage metrics snapshot: {err:#}"),
            )
                .into_response()
        },
    }
}

/// Return per-proxy traffic totals and chart buckets.
pub(crate) async fn proxy_traffic_snapshot(
    State(state): State<UsageQueryState>,
    Query(request): Query<ProxyTrafficRequest>,
) -> Response {
    let query = match normalize_proxy_traffic_query(request, now_ms()) {
        Ok(query) => query,
        Err(message) => {
            tracing::warn!(message, "invalid proxy traffic query");
            return (StatusCode::BAD_REQUEST, message).into_response();
        },
    };
    match state
        .usage_analytics_store
        .proxy_traffic_snapshot(query)
        .await
    {
        Ok(snapshot) => Json(snapshot).into_response(),
        Err(err) => {
            tracing::error!(error = ?err, "failed to load proxy traffic snapshot");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load proxy traffic snapshot: {err:#}"),
            )
                .into_response()
        },
    }
}

/// Return the compact Kiro latency snapshot used by API-side route ordering.
pub(crate) async fn kiro_latency_ranking_snapshot(
    State(state): State<UsageQueryState>,
    Query(request): Query<KiroLatencyRankingRequest>,
) -> Response {
    let query = match normalize_kiro_latency_ranking_query(request) {
        Ok(query) => query,
        Err(message) => {
            tracing::warn!(message, "invalid kiro latency ranking query");
            return (StatusCode::BAD_REQUEST, message).into_response();
        },
    };
    match state
        .usage_analytics_store
        .kiro_latency_ranking_snapshot(query)
        .await
    {
        Ok(snapshot) => Json(snapshot).into_response(),
        Err(err) => {
            tracing::error!(error = ?err, "failed to load kiro latency ranking snapshot");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load Kiro latency ranking snapshot: {err:#}"),
            )
                .into_response()
        },
    }
}

async fn list_usage_events(
    state: UsageQueryState,
    request: ListUsageEventsRequest,
    provider_type: Option<&str>,
) -> Response {
    let progressive = request.progressive;
    let query = match normalize_usage_query(request, provider_type) {
        Ok(query) => query,
        Err(message) => {
            tracing::warn!(provider_type, message, "invalid usage events query");
            return (StatusCode::BAD_REQUEST, message).into_response();
        },
    };
    let store = &state.usage_analytics_store;
    let scan = if progressive
        && query.source.includes_archive()
        && (query.review_routes || query.harness.is_some())
    {
        store.scan_usage_events(query).await
    } else {
        store
            .list_usage_events(query)
            .await
            .map(|page| UsageEventScan::Ready(Box::new(page)))
    };
    match scan {
        Ok(UsageEventScan::Ready(page)) => {
            Json(response_from_page(*page, usage_retention_days(&state))).into_response()
        },
        Ok(UsageEventScan::Pending { completed, segments }) => (
            StatusCode::ACCEPTED,
            [(axum::http::header::CACHE_CONTROL, "private, no-store")],
            Json(serde_json::json!({"archive_scan":{"completed":completed,"segments":segments}})),
        ).into_response(),
        Err(err) => {
            tracing::error!(provider_type, error = ?err, "failed to list usage events");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to list usage events: {err:#}"),
            )
                .into_response()
        },
    }
}

async fn get_usage_event(
    state: UsageQueryState,
    event_id: String,
    provider_type: Option<&str>,
    view: UsageDetailView,
) -> Response {
    let store = &state.usage_analytics_store;
    let result = match view {
        UsageDetailView::Full => store.get_usage_event(&event_id).await.map(|row| {
            row.map(|event| UsageEventInspection {
                event,
                payload_deferred: false,
            })
        }),
        UsageDetailView::Inspect => store.inspect_usage_event(&event_id).await,
    };
    match result {
        Ok(Some(record))
            if provider_type.is_none()
                || provider_type == Some(record.event.provider_type.as_storage_str()) =>
        {
            Json(detail_from_event(record)).into_response()
        },
        Ok(_) => axum::http::StatusCode::NOT_FOUND.into_response(),
        Err(err) => {
            tracing::error!(provider_type, event_id, error = ?err, "failed to load usage event");
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load usage event: {err:#}"),
            )
                .into_response()
        },
    }
}

fn response_from_page(page: UsageEventPage, retention_days: u64) -> AdminUsageEventsResponse {
    AdminUsageEventsResponse {
        archive_gap: page.archive_gap,
        unknown_harnesses: page.unknown_harnesses,
        review_routes: page.review_routes,
        total: page.total,
        offset: page.offset,
        limit: page.limit,
        has_more: page.has_more,
        current_rpm: 0,
        current_in_flight: 0,
        retention_days,
        totals: AdminUsageTotalsView {
            event_count: page.totals.event_count,
            input_uncached_tokens: page.totals.input_uncached_tokens,
            input_cached_tokens: page.totals.input_cached_tokens,
            output_tokens: page.totals.output_tokens,
            billable_tokens: page.totals.billable_tokens,
            credit_total: page.totals.credit_total,
            credit_missing_events: page.totals.credit_missing_events,
        },
        events: page.events.iter().map(AdminUsageEventView::from).collect(),
        generated_at: now_ms(),
    }
}

fn usage_retention_days(state: &UsageQueryState) -> u64 {
    state
        .retention_days
        .read()
        .map(|value| *value)
        .unwrap_or(llm_access_core::store::DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS)
        .max(1)
}

fn detail_from_event(record: UsageEventInspection) -> AdminUsageEventDetailView {
    let UsageEventInspection {
        mut event,
        payload_deferred,
    } = record;
    if let Some(raw) = &mut event.routing_diagnostics_json {
        llm_access_core::usage::record::unpack(raw);
    }
    AdminUsageEventDetailView {
        event: AdminUsageEventView::from(&event),
        payload_deferred,
        harness_prompt: event.routing_diagnostics_json.as_deref()
            .and_then(llm_access_core::client_instructions::preview),
        request_headers_json: event.request_headers_json,
        upstream_request: event.upstream_request,
        client_request_body_json: event.client_request_body_json,
        upstream_request_body_json: event.upstream_request_body_json,
        full_request_json: event.full_request_json,
        error_body: event.error_body,
        response_body: event.response_body,
    }
}

fn normalize_usage_query(
    request: ListUsageEventsRequest,
    provider_type: Option<&str>,
) -> Result<UsageEventQuery, &'static str> {
    // Provider-specific routes fix the scope; shared routes (including filter
    // options) take it from the query string before querying storage.
    let provider_type = provider_type
        .or(request.provider_type.as_deref())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if provider_type.is_some_and(|value| !matches!(value, "kiro" | "cursor" | "opencode")) {
        return Err("provider_type must be `kiro`, `cursor`, or `opencode`");
    }
    let (start_ms, end_ms) = normalize_usage_time_range(request.start_ms, request.end_ms);
    let source = match request
        .source
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => UsageEventSource::from_query_value(value)
            .ok_or("source must be one of hot, archive, or all")?,
        None => UsageEventSource::Hot,
    };
    let status_kind = match request
        .status_kind
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => Some(
            UsageEventStatusKind::from_query_value(value)
                .ok_or("status_kind must be one of ok or non_ok")?,
        ),
        None => None,
    };
    Ok(UsageEventQuery {
        review_routes: request.review_routes,
        harness: llm_access_core::store::UsageHarnessFilter::parse(
            request.harness.as_deref(),
            request.harness_signature,
        )?,
        key_id: request
            .key_id
            .and_then(|value| normalize_optional_string(&value)),
        provider_type: provider_type.map(str::to_string),
        model: request
            .model
            .and_then(|value| normalize_optional_string(&value)),
        account_name: request
            .account_name
            .and_then(|value| normalize_optional_string(&value)),
        endpoint: request
            .endpoint
            .and_then(|value| normalize_optional_string(&value)),
        status_code: request.status_code,
        status_kind,
        source,
        start_ms,
        end_ms,
        limit: request
            .limit
            .unwrap_or(DEFAULT_ADMIN_USAGE_LIMIT)
            .clamp(1, MAX_ADMIN_USAGE_LIMIT),
        offset: request.offset.unwrap_or(0),
    })
}

fn normalize_usage_metrics_query(
    request: UsageMetricsRequest,
) -> Result<UsageMetricsQuery, &'static str> {
    let source = match request
        .source
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => UsageEventSource::from_query_value(value)
            .ok_or("source must be one of hot, archive, or all")?,
        None => UsageEventSource::All,
    };
    let window = request
        .window
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(DEFAULT_USAGE_METRICS_WINDOW);
    let window_ms = match window {
        "15m" => 15 * 60 * 1000,
        "1h" => 60 * 60 * 1000,
        "6h" => 6 * 60 * 60 * 1000,
        "24h" => 24 * 60 * 60 * 1000,
        _ => return Err("window must be one of 15m, 1h, 6h, or 24h"),
    };
    let end_ms = now_ms();
    Ok(UsageMetricsQuery {
        provider_type: request
            .provider_type
            .and_then(|value| normalize_optional_string(&value)),
        source,
        start_ms: end_ms.saturating_sub(window_ms),
        end_ms,
        top_limit: request
            .top_limit
            .unwrap_or(DEFAULT_USAGE_METRICS_TOP_LIMIT)
            .clamp(1, MAX_USAGE_METRICS_TOP_LIMIT),
    })
}

fn normalize_proxy_traffic_query(
    request: ProxyTrafficRequest,
    now_ms: i64,
) -> Result<ProxyTrafficQuery, &'static str> {
    let source = match request
        .source
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => UsageEventSource::from_query_value(value)
            .ok_or("source must be one of hot, archive, or all")?,
        None => UsageEventSource::All,
    };
    let bucket_ms = request
        .bucket_ms
        .unwrap_or(DEFAULT_PROXY_TRAFFIC_BUCKET_MS)
        .clamp(MIN_PROXY_TRAFFIC_BUCKET_MS, MAX_PROXY_TRAFFIC_BUCKET_MS);
    let default_window_ms =
        DEFAULT_PROXY_TRAFFIC_WINDOW_MS.min(bucket_ms.saturating_mul(MAX_PROXY_TRAFFIC_BUCKETS));
    let default_end_ms = align_up_ms(now_ms.max(0), HOUR_MS);
    let (start_ms, end_ms) = match (request.start_ms, request.end_ms) {
        (Some(start), Some(end)) => normalize_required_usage_time_range(start, end),
        (Some(start), None) => normalize_required_usage_time_range(start, default_end_ms),
        (None, Some(end)) => {
            normalize_required_usage_time_range(end.saturating_sub(default_window_ms), end)
        },
        (None, None) => (default_end_ms.saturating_sub(default_window_ms), default_end_ms),
    };
    if end_ms <= start_ms {
        return Err("end_ms must be greater than start_ms");
    }
    let bucket_count = end_ms
        .saturating_sub(start_ms)
        .saturating_add(bucket_ms - 1)
        .div_euclid(bucket_ms);
    if bucket_count > MAX_PROXY_TRAFFIC_BUCKETS {
        return Err(
            "time range produces too many buckets; narrow the time range or increase bucket_ms"
        );
    }
    Ok(ProxyTrafficQuery {
        proxy_config_id: request
            .proxy_config_id
            .and_then(|value| normalize_optional_string(&value)),
        provider_type: request
            .provider_type
            .and_then(|value| normalize_optional_string(&value)),
        source,
        start_ms,
        end_ms,
        bucket_ms,
    })
}

fn align_up_ms(value: i64, quantum_ms: i64) -> i64 {
    if value <= 0 || quantum_ms <= 0 {
        return value.max(0);
    }
    value
        .saturating_add(quantum_ms - 1)
        .div_euclid(quantum_ms)
        .saturating_mul(quantum_ms)
}

fn normalize_required_usage_time_range(start_ms: i64, end_ms: i64) -> (i64, i64) {
    if end_ms < start_ms {
        (end_ms, start_ms)
    } else {
        (start_ms, end_ms)
    }
}

fn normalize_kiro_latency_ranking_query(
    request: KiroLatencyRankingRequest,
) -> Result<KiroLatencyRankingQuery, &'static str> {
    let source = match request
        .source
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => UsageEventSource::from_query_value(value)
            .ok_or("source must be one of hot, archive, or all")?,
        None => UsageEventSource::Hot,
    };
    let window = request
        .window
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("1h");
    let window_ms = match window {
        "15m" => 15 * 60 * 1000,
        "1h" => 60 * 60 * 1000,
        _ => return Err("window must be one of 15m or 1h"),
    };
    let end_ms = now_ms();
    Ok(KiroLatencyRankingQuery {
        source,
        start_ms: end_ms.saturating_sub(window_ms),
        end_ms,
    })
}

impl From<&UsageEvent> for AdminUsageEventView {
    fn from(value: &UsageEvent) -> Self {
        Self::project(value, false)
    }
}

impl AdminUsageEventView {
    // The private live list never copies a request payload or unbounded
    // diagnostics. Its small route projection is assembled separately.
    fn project(value: &UsageEvent, live: bool) -> Self {
        let latency_ms = usage_latency_ms(value);
        let first_kiro_frame_ms = if live {
            None
        } else {
            diagnostics_i32(value, &["kiro_runtime_response", "first_kiro_frame_ms"])
        };
        let downstream_disconnect_reason = value
            .stream
            .downstream_disconnect
            .filter(|disconnected| !live && *disconnected)
            .and_then(|_| diagnostics_string(value, &["downstream_disconnect_reason"]));
        Self {
            id: value.event_id.clone(),
            provider_type: value.provider_type.as_storage_str().to_string(),
            key_id: value.key_id.clone(),
            key_name: value.key_name.clone(),
            account_name: value.account_name.clone(),
            request_method: value.request_method.clone(),
            request_url: if live { value.endpoint.clone() } else { value.request_url.clone() },
            latency_ms,
            routing_wait_ms: optional_i64_to_i32(value.timing.routing_wait_ms),
            upstream_headers_ms: optional_i64_to_i32(value.timing.upstream_headers_ms),
            post_headers_body_ms: optional_i64_to_i32(value.timing.post_headers_body_ms),
            request_body_bytes: value.request_body_bytes.and_then(non_negative_i64_to_u64),
            request_body_read_ms: optional_i64_to_i32(value.timing.request_body_read_ms),
            request_json_parse_ms: optional_i64_to_i32(value.timing.request_json_parse_ms),
            pre_handler_ms: optional_i64_to_i32(value.timing.pre_handler_ms),
            route_resolve_ms: optional_i64_to_i32(value.timing.route_resolve_ms),
            route_snapshot_ms: optional_i64_to_i32(value.timing.route_snapshot_ms),
            route_account_views_ms: optional_i64_to_i32(value.timing.route_account_views_ms),
            rpm_normalize_ms: optional_i64_to_i32(value.timing.rpm_normalize_ms),
            first_kiro_frame_ms,
            first_sse_write_ms: optional_i64_to_i32(value.timing.first_sse_write_ms),
            stream_finish_ms: optional_i64_to_i32(value.timing.stream_finish_ms),
            stream_completed_cleanly: value.stream.stream_completed_cleanly,
            downstream_disconnect: value.stream.downstream_disconnect,
            downstream_disconnect_reason,
            final_event_type: value.stream.final_event_type.clone(),
            bytes_streamed: value
                .stream
                .bytes_streamed
                .and_then(non_negative_i64_to_u64),
            other_latency_ms: compute_other_latency_ms(
                latency_ms,
                optional_i64_to_i32(value.timing.routing_wait_ms),
                optional_i64_to_i32(value.timing.upstream_headers_ms),
                optional_i64_to_i32(value.timing.post_headers_body_ms),
            ),
            quota_failover_count: value.quota_failover_count,
            same_account_retry_count: value.retry.same_account_retry_count,
            same_account_retry_delay_ms: value.retry.same_account_retry_delay_ms,
            same_account_retry_reasons: value.retry.same_account_retry_reasons.clone(),
            routing_diagnostics_json: value.routing_diagnostics_json.as_deref().filter(|_| !live).map(public_diagnostics),
            endpoint: value.endpoint.clone(),
            model: value.model.clone(),
            mapped_model: value.mapped_model.clone(),
            status_code: value.status_code.clamp(0, i64::from(i32::MAX)) as i32,
            input_uncached_tokens: non_negative_i64_to_u64(value.input_uncached_tokens)
                .unwrap_or(0),
            input_cached_tokens: non_negative_i64_to_u64(value.input_cached_tokens).unwrap_or(0),
            output_tokens: non_negative_i64_to_u64(value.output_tokens).unwrap_or(0),
            billable_tokens: non_negative_i64_to_u64(value.billable_tokens).unwrap_or(0),
            usage_missing: value.usage_missing,
            credit_usage: value
                .credit_usage
                .as_deref()
                .and_then(|raw| raw.parse().ok()),
            credit_usage_missing: value.credit_usage_missing,
            client_ip: if live { Default::default() } else { value.client_ip.clone() },
            ip_region: if live { Default::default() } else { value.ip_region.clone() },
            last_message_content: if live { None } else { value.last_message_content.clone() },
            error_message: if live { None } else { value.error_message.clone() },
            error_class: value.error_class.clone(),
            session_blocked: value.session_blocked,
            response_image_count: value.response_image_count,
            created_at: value.created_at_ms,
        }
    }
}

// Older journals used one provider's name for the shared request chain.
// Translate only the diagnostic keys. Recorded payloads are immutable.
fn public_diagnostics(json: &str) -> String {
    if !json.contains("codex_request_chain") && !json.contains("codex_key_route") {
        return json.to_owned();
    }
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(json) else {
        return json.to_owned();
    };
    if let Some(fields) = value.as_object_mut() {
        for (old, new) in
            [("codex_request_chain", "request_chain"), ("codex_key_route", "kiro_key_route")]
        {
            if let Some(entry) = fields.remove(old) {
                fields.entry(new).or_insert(entry);
            }
        }
    }
    value.to_string()
}

fn diagnostics_i32(value: &UsageEvent, path: &[&str]) -> Option<i32> {
    let mut current =
        serde_json::from_str::<serde_json::Value>(value.routing_diagnostics_json.as_deref()?)
            .ok()?;
    for segment in path {
        current = current.get(*segment)?.clone();
    }
    current.as_i64().and_then(|value| i32::try_from(value).ok())
}

fn diagnostics_string(value: &UsageEvent, path: &[&str]) -> Option<String> {
    let mut current =
        serde_json::from_str::<serde_json::Value>(value.routing_diagnostics_json.as_deref()?)
            .ok()?;
    for segment in path {
        current = current.get(*segment)?.clone();
    }
    current.as_str().map(ToString::to_string)
}

impl From<UsageChartPoint> for UsageChartPointView {
    fn from(value: UsageChartPoint) -> Self {
        Self {
            bucket_start_ms: value.bucket_start_ms,
            tokens: value.tokens,
        }
    }
}

fn normalize_usage_time_range(
    start_ms: Option<i64>,
    end_ms: Option<i64>,
) -> (Option<i64>, Option<i64>) {
    match (start_ms, end_ms) {
        (Some(start), Some(end)) if end < start => (Some(end), Some(start)),
        values => values,
    }
}

fn normalize_optional_string(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

fn usage_latency_ms(value: &UsageEvent) -> i32 {
    let latency = value.timing.latency_ms.or(value.timing.stream_finish_ms);
    optional_i64_to_i32(latency).unwrap_or(0)
}

fn optional_i64_to_i32(value: Option<i64>) -> Option<i32> {
    value.map(|value| value.clamp(0, i64::from(i32::MAX)) as i32)
}

fn non_negative_i64_to_u64(value: i64) -> Option<u64> {
    (value >= 0).then_some(value as u64)
}

fn compute_other_latency_ms(
    latency_ms: i32,
    routing_wait_ms: Option<i32>,
    upstream_headers_ms: Option<i32>,
    post_headers_body_ms: Option<i32>,
) -> Option<i32> {
    let measured_ms: i64 = [routing_wait_ms, upstream_headers_ms, post_headers_body_ms]
        .into_iter()
        .flatten()
        .map(|value| i64::from(value.max(0)))
        .sum();
    Some((i64::from(latency_ms.max(0)) - measured_ms).clamp(0, i64::from(i32::MAX)) as i32)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::{UsageEventPage, UsageEventSource, UsageEventStatusKind};

    use super::{
        normalize_proxy_traffic_query, normalize_usage_metrics_query, normalize_usage_query,
        response_from_page, ListUsageEventsRequest, ProxyTrafficRequest, UsageMetricsRequest,
    };

    #[test]
    fn admin_usage_list_and_detail_identify_the_provider() {
        let event = llm_access_core::usage::UsageEvent {
            provider_type: llm_access_core::provider::ProviderType::Opencode,
            ..Default::default()
        };
        let summary =
            serde_json::to_value(super::AdminUsageEventView::from(&event)).expect("summary");
        let detail = serde_json::to_value(super::detail_from_event(
            super::UsageEventInspection::from_event(event),
        ))
        .expect("detail");
        assert!(detail.get("payload_deferred").is_none());
        assert_eq!(summary["provider_type"], "opencode");
        assert_eq!(detail["provider_type"], "opencode");
    }

    #[test]
    fn inspect_preserves_diagnostics_and_never_marks_an_omitted_body_as_empty() {
        use serde_json::{json, to_value};

        use super::{detail_from_event, UsageDetailQuery, UsageDetailView, UsageEventInspection};

        let query = |value| serde_json::from_value::<UsageDetailQuery>(value);
        assert!(matches!(query(json!({})).expect("default").view, UsageDetailView::Full));
        assert!(matches!(
            query(json!({"view":"inspect"})).expect("projection").view,
            UsageDetailView::Inspect
        ));
        assert!(query(json!({"view":"unknown"})).is_err());
        let mut input = json!({"model":"client-model","system":"private body","tools":[{"name":"exec_command"}]});
        let report = llm_access_core::client_instructions::normalize(&mut input);
        let stored = json!({"route":"verified","harness":report.harness}).to_string();
        assert!(!stored.contains("private body") && !stored.contains("Requested model:"));
        let mut event = llm_access_core::usage::UsageEvent {
            event_id: "request".into(),
            model:Some("different-fallback-model".into()),
            routing_diagnostics_json: Some(stored.clone()),
            full_request_json: Some("x".repeat(UsageEventInspection::INLINE_BYTES).into()),
            ..Default::default()
        };
        let summary = to_value(super::AdminUsageEventView::from(&event)).expect("summary");
        assert!(summary.get("harness_prompt").is_none());
        let inline = UsageEventInspection::from_event(event.clone());
        assert!(!inline.payload_deferred && inline.event.full_request_json.is_some());
        event.response_body = Some("好".into());
        let compact = to_value(detail_from_event(UsageEventInspection::from_event(event.clone())))
            .expect("trace");
        assert_eq!(compact["id"], "request");
        assert_eq!(compact["payload_deferred"], true);
        assert_eq!(compact["harness_prompt"], input["system"]);
        assert_eq!(compact["routing_diagnostics_json"], stored);
        assert!(compact["full_request_json"].is_null() && compact["response_body"].is_null());
        let original = to_value(detail_from_event(UsageEventInspection {
            event,
            payload_deferred: false,
        }))
        .expect("original");
        assert!(original.get("payload_deferred").is_none());
        assert_eq!(original["routing_diagnostics_json"], compact["routing_diagnostics_json"]);
        assert_eq!(original["response_body"], "好");
        assert_eq!(
            original["full_request_json"].as_str().map(str::len),
            Some(UsageEventInspection::INLINE_BYTES)
        );
    }

    #[test]
    fn normalize_usage_query_accepts_explicit_archive_source() {
        let query = normalize_usage_query(
            ListUsageEventsRequest {
                source: Some("archive".to_string()),
                limit: Some(20),
                offset: Some(0),
                ..ListUsageEventsRequest::default()
            },
            None,
        )
        .expect("archive source should be valid");

        assert_eq!(query.source, UsageEventSource::Archive);
    }

    #[test]
    fn normalize_usage_query_rejects_unknown_source() {
        let err = normalize_usage_query(
            ListUsageEventsRequest {
                source: Some("broad-scan".to_string()),
                limit: Some(20),
                offset: Some(0),
                ..ListUsageEventsRequest::default()
            },
            None,
        )
        .expect_err("unknown usage source should fail");

        assert!(err.contains("source must be one of"));
    }

    #[test]
    fn normalize_usage_query_keeps_large_offsets() {
        let query = normalize_usage_query(
            ListUsageEventsRequest {
                limit: Some(500),
                offset: Some(1_000),
                ..ListUsageEventsRequest::default()
            },
            None,
        )
        .expect("large offset should remain valid");

        assert_eq!(query.limit, 200);
        assert_eq!(query.offset, 1_000);
    }

    #[test]
    fn normalize_proxy_traffic_query_defaults_to_last_30_days_and_all_sources() {
        let now_ms = 1_700_000_000_123;
        let expected_end_ms = 1_700_002_800_000;
        let query = normalize_proxy_traffic_query(ProxyTrafficRequest::default(), now_ms)
            .expect("default proxy traffic query should be valid");

        assert_eq!(query.source, UsageEventSource::All);
        assert_eq!(query.start_ms, expected_end_ms - 30 * 24 * 60 * 60 * 1000);
        assert_eq!(query.end_ms, expected_end_ms);
        assert_eq!(query.bucket_ms, 60 * 60 * 1000);
        assert_eq!(query.proxy_config_id, None);
    }

    #[test]
    fn normalize_proxy_traffic_query_narrows_default_window_for_small_buckets() {
        let now_ms = 1_700_000_000_123;
        let expected_end_ms = 1_700_002_800_000;
        let query = normalize_proxy_traffic_query(
            ProxyTrafficRequest {
                bucket_ms: Some(5 * 60 * 1000),
                ..ProxyTrafficRequest::default()
            },
            now_ms,
        )
        .expect("default 5m proxy traffic query should stay within bucket cap");

        assert_eq!(query.bucket_ms, 5 * 60 * 1000);
        assert_eq!(query.end_ms, expected_end_ms);
        assert_eq!(query.start_ms, expected_end_ms - 1_000 * 5 * 60 * 1000);
    }

    #[test]
    fn normalize_proxy_traffic_query_swaps_inverted_bounds_and_clamps_bucket() {
        let query = normalize_proxy_traffic_query(
            ProxyTrafficRequest {
                proxy_config_id: Some(" proxy-1 ".to_string()),
                source: Some("hot".to_string()),
                start_ms: Some(1_700_000_100_000),
                end_ms: Some(1_700_000_000_000),
                bucket_ms: Some(1_000),
                ..ProxyTrafficRequest::default()
            },
            1_700_000_200_000,
        )
        .expect("proxy traffic query should be valid");

        assert_eq!(query.proxy_config_id.as_deref(), Some("proxy-1"));
        assert_eq!(query.source, UsageEventSource::Hot);
        assert_eq!(query.start_ms, 1_700_000_000_000);
        assert_eq!(query.end_ms, 1_700_000_100_000);
        assert_eq!(query.bucket_ms, 5 * 60 * 1000);
    }

    #[test]
    fn harness_filters_validate_exact_ids_and_anonymous_signatures() {
        let query = |id: Option<&str>, fingerprint: Option<&str>| {
            normalize_usage_query(
                ListUsageEventsRequest {
                    harness: id.map(str::to_owned),
                    harness_signature: fingerprint.map(str::to_owned),
                    ..Default::default()
                },
                None,
            )
        };
        let digest = "0123456789abcdef01234567";
        assert!(query(None, None).expect("all").harness.is_none());
        assert!(query(Some("unknown"), None)
            .expect("valid")
            .harness
            .expect("filter")
            .overview());
        let selected = query(Some("unknown"), Some(digest))
            .expect("valid")
            .harness
            .expect("filter");
        assert!(!selected.overview());
        assert_eq!(selected.signature(), Some(digest));
        assert!(query(Some("codex"), Some(digest)).is_err());
        assert!(query(None, Some(digest)).is_err());
        assert!(query(Some("unknown"), Some("tool-name")).is_err());
        assert!(query(Some("client-supplied"), None).is_err());
    }

    #[test]
    fn normalize_usage_query_preserves_exact_filters() {
        let query = normalize_usage_query(
            ListUsageEventsRequest {
                model: Some(" gpt-5.4 ".to_string()),
                account_name: Some(" account-a ".to_string()),
                endpoint: Some(" /v1/responses ".to_string()),
                status_code: Some(524),
                ..ListUsageEventsRequest::default()
            },
            Some("kiro"),
        )
        .expect("filters should normalize");

        assert_eq!(query.provider_type.as_deref(), Some("kiro"));
        assert_eq!(query.model.as_deref(), Some("gpt-5.4"));
        assert_eq!(query.account_name.as_deref(), Some("account-a"));
        assert_eq!(query.endpoint.as_deref(), Some("/v1/responses"));
        assert_eq!(query.status_code, Some(524));
        assert_eq!(query.status_kind, None);
    }

    #[test]
    fn normalize_usage_query_accepts_cursor_provider() {
        let query = normalize_usage_query(ListUsageEventsRequest::default(), Some("cursor"))
            .expect("cursor provider should normalize");
        assert_eq!(query.provider_type.as_deref(), Some("cursor"));
    }

    #[test]
    fn shared_usage_queries_preserve_provider_filter_and_fixed_routes_keep_their_scope() {
        for provider in ["kiro", "cursor", "opencode"] {
            let request = || ListUsageEventsRequest {
                provider_type: Some(format!(" {provider} ")),
                ..ListUsageEventsRequest::default()
            };
            let shared = normalize_usage_query(request(), None).expect("valid shared scope");
            assert_eq!(shared.provider_type.as_deref(), Some(provider));
            let fixed = normalize_usage_query(request(), Some("kiro")).expect("valid fixed scope");
            assert_eq!(fixed.provider_type.as_deref(), Some("kiro"));
        }
        let invalid = normalize_usage_query(
            ListUsageEventsRequest {
                provider_type: Some("unknown".to_string()),
                ..ListUsageEventsRequest::default()
            },
            None,
        );
        assert!(invalid.is_err());
        let global = normalize_usage_query(ListUsageEventsRequest::default(), None)
            .expect("unscoped requests remain valid");
        assert_eq!(global.provider_type, None);
    }

    #[test]
    fn normalize_usage_query_maps_status_kind_bucket() {
        let query = normalize_usage_query(
            ListUsageEventsRequest {
                status_kind: Some("non_ok".to_string()),
                ..ListUsageEventsRequest::default()
            },
            None,
        )
        .expect("status bucket should normalize");

        assert_eq!(query.status_kind, Some(UsageEventStatusKind::NonOk));
    }

    #[test]
    fn normalize_usage_query_rejects_unknown_status_kind() {
        let err = normalize_usage_query(
            ListUsageEventsRequest {
                status_kind: Some("500-class".to_string()),
                ..ListUsageEventsRequest::default()
            },
            None,
        )
        .expect_err("unknown status bucket should fail");

        assert!(err.contains("status_kind must be one of ok or non_ok"));
    }

    #[test]
    fn review_route_filter_is_opt_in_and_keeps_other_usage_filters() {
        let query = normalize_usage_query(
            ListUsageEventsRequest {
                review_routes: true,
                status_code: Some(200),
                key_id: Some("test-key".into()),
                source: Some("all".into()),
                ..Default::default()
            },
            None,
        )
        .expect("review filter");
        assert!(query.review_routes);
        assert_eq!(query.status_code, Some(200));
        assert_eq!(query.key_id.as_deref(), Some("test-key"));
        assert_eq!(query.source, UsageEventSource::All);
        assert!(
            !normalize_usage_query(ListUsageEventsRequest::default(), None)
                .expect("default")
                .review_routes
        );
    }

    #[test]
    fn usage_events_response_declares_retention_days() {
        let response = response_from_page(
            UsageEventPage {
                archive_gap: Some(llm_access_core::store::UsageArchiveGap {
                    segments: 1,
                    catalog_rows: 101,
                    start_ms: Some(1),
                    end_ms: Some(2),
                }),
                review_routes: None,
                unknown_harnesses: Vec::new(),
                total: 0,
                offset: 0,
                limit: 20,
                has_more: false,
                totals: llm_access_core::store::UsageEventTotals::default(),
                events: Vec::new(),
            },
            7,
        );

        assert_eq!(response.retention_days, 7);
        let wire = serde_json::to_value(response).expect("response");
        assert_eq!(wire["archive_gap"]["catalog_rows"], 101);
        assert_eq!(wire["total"], 0);
    }

    #[test]
    fn usage_events_response_defaults_missing_retention_days() {
        let response: super::AdminUsageEventsResponse = serde_json::from_value(serde_json::json!({
            "total": 0,
            "offset": 0,
            "limit": 20,
            "has_more": false,
            "current_rpm": 0,
            "current_in_flight": 0,
            "totals": {
                "event_count": 0,
                "input_uncached_tokens": 0,
                "input_cached_tokens": 0,
                "output_tokens": 0,
                "billable_tokens": 0
            },
            "events": [],
            "generated_at": 1_700_000_000_000_i64
        }))
        .expect("usage response without retention_days");

        assert_eq!(
            response.retention_days,
            llm_access_core::store::DEFAULT_USAGE_ANALYTICS_RETENTION_DAYS
        );
        assert_eq!(response.totals.event_count, 0);
    }

    #[test]
    fn normalize_usage_metrics_query_defaults_to_recent_all_sources() {
        let query = normalize_usage_metrics_query(UsageMetricsRequest::default())
            .expect("default metrics query should normalize");

        assert_eq!(query.source, UsageEventSource::All);
        assert_eq!(query.top_limit, 10);
        assert_eq!(query.end_ms.saturating_sub(query.start_ms), 60 * 60 * 1000);
    }

    #[test]
    fn normalize_usage_metrics_query_rejects_unknown_window() {
        let err = normalize_usage_metrics_query(UsageMetricsRequest {
            window: Some("3d".to_string()),
            ..UsageMetricsRequest::default()
        })
        .expect_err("unknown metrics window should fail");

        assert!(err.contains("window must be one of"));
    }
}
