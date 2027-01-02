//! Usage-metadata capture helpers (request/response body + error capture).

use std::{sync::Arc, time::Instant};

use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode},
};
use llm_access_core::{
    headers::{
        extract_client_ip_from_headers, resolve_request_url_from_headers, serialize_headers_json,
    },
    usage::{UsageRetryDetails, UsageStreamDetails, UsageTiming},
};
use serde_json::Value;

use super::{
    errors::{summarize_error_bytes, SameAccountRetryReason},
    util::clamp_usize_to_i64,
    ProviderUsageMetadata,
};
use crate::geoip::GeoIpResolver;

/// Whether a usage event should retain full request and upstream payloads.
///
/// Request-dependent errors remain inspectable when success logging is off.
/// Rate limits and unavailable services never need a copy of the request.
pub(super) fn should_capture_request_details(
    status: StatusCode,
    full_request_logging_enabled: bool,
    is_review: bool,
) -> bool {
    !matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE)
        && (is_review || !status.is_success() || full_request_logging_enabled)
}

impl ProviderUsageMetadata {
    pub(super) fn synthetic_request(method: &str, request_url: impl Into<String>) -> Self {
        Self {
            started_at: Instant::now(),
            request_method: method.to_string(),
            request_url: request_url.into(),
            request_body_bytes: None,
            request_body_read_ms: None,
            request_json_parse_ms: None,
            pre_handler_ms: None,
            route_resolve_ms: None,
            route_snapshot_ms: None,
            route_account_views_ms: None,
            rpm_normalize_ms: None,
            routing_wait_ms: None,
            upstream_headers_ms: None,
            post_headers_body_ms: None,
            first_sse_write_ms: None,
            stream_finish_ms: None,
            stream_completed_cleanly: None,
            downstream_disconnect: None,
            final_event_type: None,
            bytes_streamed: None,
            quota_failover_count: 0,
            retry: UsageRetryDetails::default(),
            kiro_level_retries: Arc::default(),
            routing_diagnostics_json: None,
            protocol_trace: Default::default(),
        kiro_stream_progress: None,
            client_ip: "internal".to_string(),
            ip_region: "internal".to_string(),
            request_headers_json: "{}".to_string(),
            upstream_request: Default::default(),
            last_message_content: None,
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_class: None,
            session_blocked: false,
            error_body: None,
            response_body: None,
            request_activity: None,
            activity_key_id: None,
            kiro_safeguard_usage: Vec::new(),
            kiro_safeguard_synthetic_usage: None,
            kiro_refusal_turn: None,
            kiro_classifier_request: false,
            kiro_model_fallback_header: None,
            kiro_upstream_request_id: None,
        }
    }

    pub(super) async fn from_request_parts(
        method: &Method,
        uri: &axum::http::Uri,
        headers: &HeaderMap,
        geoip: &GeoIpResolver,
    ) -> Self {
        let client_ip = extract_client_ip_from_headers(headers);
        let ip_region = geoip.resolve_region(&client_ip).await;
        Self {
            started_at: Instant::now(),
            request_method: method.as_str().to_string(),
            request_url: resolve_request_url_from_headers(headers, uri),
            request_body_bytes: None,
            request_body_read_ms: None,
            request_json_parse_ms: None,
            pre_handler_ms: None,
            route_resolve_ms: None,
            route_snapshot_ms: None,
            route_account_views_ms: None,
            rpm_normalize_ms: None,
            routing_wait_ms: None,
            upstream_headers_ms: None,
            post_headers_body_ms: None,
            first_sse_write_ms: None,
            stream_finish_ms: None,
            stream_completed_cleanly: None,
            downstream_disconnect: None,
            final_event_type: None,
            bytes_streamed: None,
            quota_failover_count: 0,
            retry: UsageRetryDetails::default(),
            kiro_level_retries: Arc::default(),
            routing_diagnostics_json: None,
            protocol_trace: Default::default(),
        kiro_stream_progress: None,
            client_ip,
            ip_region,
            request_headers_json: serialize_headers_json(headers),
            upstream_request: Default::default(),
            last_message_content: None,
            client_request_body_json: None,
            upstream_request_body_json: None,
            full_request_json: None,
            error_message: None,
            error_class: None,
            session_blocked: false,
            error_body: None,
            response_body: None,
            request_activity: None,
            activity_key_id: None,
            kiro_safeguard_usage: Vec::new(),
            kiro_safeguard_synthetic_usage: None,
            kiro_refusal_turn: None,
            kiro_classifier_request: false,
            kiro_model_fallback_header: None,
            kiro_upstream_request_id: None,
        }
    }

    pub(super) fn with_request_activity(
        mut self,
        tracker: std::sync::Arc<crate::activity::RequestActivityTracker>,
        key_id: &str,
    ) -> Self {
        self.request_activity = Some(tracker);
        self.activity_key_id = Some(key_id.to_string());
        self
    }

    pub(super) fn record_upstream_start(&self) {
        if let (Some(tracker), Some(key_id)) =
            (self.request_activity.as_ref(), self.activity_key_id.as_deref())
        {
            tracker.record_upstream_start(key_id);
        }
    }

    /// Record the stable upstream error class for a failed request. First
    /// non-empty classification wins, mirroring [`Self::error_message`]
    /// capture.
    pub(super) fn capture_error_class(&mut self, class: &str) {
        if self.error_class.is_some() {
            return;
        }
        let trimmed = class.trim();
        if !trimmed.is_empty() {
            self.error_class = Some(trimmed.to_string());
        }
    }


    pub(super) fn elapsed_ms(&self) -> i64 {
        self.started_at.elapsed().as_millis().min(i64::MAX as u128) as i64
    }

    pub(super) fn with_request_body(mut self, body: &Bytes, read_ms: i64) -> Self {
        self.request_body_bytes = Some(clamp_usize_to_i64(body.len()));
        self.request_body_read_ms = Some(read_ms);
        self
    }


    pub(super) fn mark_pre_handler_done(&mut self, parse_ms: i64) {
        self.request_json_parse_ms = Some(parse_ms);
        self.pre_handler_ms = Some(self.elapsed_ms());
    }

    pub(super) fn record_route_resolve(
        &mut self,
        timing: &llm_access_core::store::KiroRouteResolveTiming,
    ) {
        self.route_resolve_ms = Some(timing.total_ms);
        self.route_snapshot_ms = Some(timing.snapshot_ms);
        self.route_account_views_ms = Some(timing.account_views_ms);
        merge_routing_diagnostics_json(self, &timing.to_diagnostics_json());
    }


    pub(super) fn mark_upstream_headers(&mut self) {
        self.upstream_headers_ms = Some(self.elapsed_ms());
    }

    pub(super) fn mark_failover(&mut self) {
        self.quota_failover_count = self.quota_failover_count.saturating_add(1);
    }

    pub(super) fn record_same_account_retry(
        &mut self,
        reason: SameAccountRetryReason,
        delay: std::time::Duration,
    ) {
        self.retry.same_account_retry_count = self.retry.same_account_retry_count.saturating_add(1);
        self.retry.same_account_retry_delay_ms = self
            .retry
            .same_account_retry_delay_ms
            .saturating_add(delay.as_millis().min(i64::MAX as u128) as i64);
        let reason = reason.as_str();
        // Reason labels are a unique set; the retry count above carries the
        // total number of attempts.
        if !reason.is_empty()
            && !self
                .retry
                .same_account_retry_reasons
                .iter()
                .any(|existing| existing == reason)
        {
            self.retry
                .same_account_retry_reasons
                .push(reason.to_string());
        }
    }

    /// Remaining budget for timeout/transport retries on the current account.
    /// Cyber/policy model fallback does not consult this helper.
    pub(super) fn kiro_same_account_retry_available(&self) -> bool {
        self.kiro_level_retries.same_account_retry_available()
    }

    /// Called after the retry decision on the single sequential Kiro request
    /// path.
    pub(super) fn record_kiro_same_account_retry(
        &mut self,
        reason: SameAccountRetryReason,
        delay: std::time::Duration,
    ) {
        self.kiro_level_retries.record_retry();
        self.record_same_account_retry(reason, delay);
    }

    /// Adopt a route attempt's cumulative retry state. Route metadata starts
    /// as a clone of the request metadata, so adding it would double-count
    /// retries consumed before the route was selected.
    pub(super) fn adopt_retry_from_route(&mut self, retry: &UsageRetryDetails) {
        self.retry = retry.clone();
    }

    pub(super) fn add_routing_wait(&mut self, elapsed_ms: i64) {
        self.routing_wait_ms = Some(
            self.routing_wait_ms
                .unwrap_or_default()
                .saturating_add(elapsed_ms),
        );
    }

    pub(super) fn mark_post_headers_body(&mut self) {
        self.post_headers_body_ms = Some(
            self.elapsed_ms()
                .saturating_sub(self.upstream_headers_ms.unwrap_or_default()),
        );
    }

    /// Record the first complete AWS EventStream frame without conflating it
    /// with the first Anthropic SSE write. The diagnostic JSON is already part
    /// of the usage contract, so this remains backward-compatible with older
    /// journal and DuckDB layouts while exposing the missing boundary timing.
    pub(super) fn mark_first_kiro_frame(&mut self) {
        let mut diagnostics = self
            .routing_diagnostics_json
            .as_deref()
            .and_then(|value| serde_json::from_str::<Value>(value).ok())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        let mut runtime = diagnostics
            .remove("kiro_runtime_response")
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        runtime
            .entry("first_kiro_frame_ms")
            .or_insert_with(|| serde_json::json!(self.elapsed_ms()));
        diagnostics.insert("kiro_runtime_response".to_string(), Value::Object(runtime));
        self.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
    }

    fn mark_first_sse_write(&mut self) {
        if self.first_sse_write_ms.is_none() {
            self.first_sse_write_ms = Some(self.elapsed_ms());
        }
    }

    pub(super) fn observe_stream_write(&mut self, bytes_len: usize, event_type: Option<&str>) {
        self.mark_first_sse_write();
        self.stream_completed_cleanly.get_or_insert(false);
        self.downstream_disconnect.get_or_insert(false);
        self.bytes_streamed = Some(
            self.bytes_streamed
                .unwrap_or_default()
                .saturating_add(clamp_usize_to_i64(bytes_len)),
        );
        if let Some(event_type) = event_type.map(str::trim).filter(|value| !value.is_empty()) {
            self.final_event_type = Some(event_type.to_string());
        }
    }

    /// Count an SSE comment keep-alive as wire traffic, but do not expose it
    /// as the first model SSE event or as a final event type.
    pub(super) fn observe_keepalive_write(&mut self, bytes_len: usize) {
        self.stream_completed_cleanly.get_or_insert(false);
        self.downstream_disconnect.get_or_insert(false);
        self.bytes_streamed = Some(
            self.bytes_streamed
                .unwrap_or_default()
                .saturating_add(clamp_usize_to_i64(bytes_len)),
        );
    }

    pub(super) fn mark_stream_finish(&mut self) {
        self.stream_finish_ms = Some(self.elapsed_ms());
    }

    pub(super) fn mark_stream_completed_cleanly(&mut self) {
        self.stream_completed_cleanly = Some(true);
        self.downstream_disconnect = Some(false);
        self.mark_stream_finish();
    }

    pub(super) fn mark_stream_internal_incomplete(&mut self) {
        self.stream_completed_cleanly = Some(false);
        self.downstream_disconnect = Some(false);
        self.record_downstream_disconnect_reason("internal_stream_error");
        self.mark_stream_finish();
    }

    pub(super) fn mark_downstream_disconnect(&mut self) {
        self.stream_completed_cleanly = Some(false);
        self.downstream_disconnect = Some(true);
        self.record_downstream_disconnect_reason("client_disconnect");
        self.mark_stream_finish();
    }

    fn record_downstream_disconnect_reason(&mut self, reason: &str) {
        let mut diagnostics = self
            .routing_diagnostics_json
            .as_deref()
            .and_then(|value| serde_json::from_str::<Value>(value).ok())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        diagnostics
            .entry("downstream_disconnect_reason")
            .or_insert_with(|| serde_json::json!(reason));
        self.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
    }

    pub(super) fn to_timing(&self) -> UsageTiming {
        UsageTiming {
            latency_ms: self.stream_finish_ms.or(Some(self.elapsed_ms())),
            routing_wait_ms: self.routing_wait_ms,
            upstream_headers_ms: self.upstream_headers_ms,
            post_headers_body_ms: self.post_headers_body_ms,
            request_body_read_ms: self.request_body_read_ms,
            request_json_parse_ms: self.request_json_parse_ms,
            pre_handler_ms: self.pre_handler_ms,
            route_resolve_ms: self.route_resolve_ms,
            route_snapshot_ms: self.route_snapshot_ms,
            route_account_views_ms: self.route_account_views_ms,
            rpm_normalize_ms: self.rpm_normalize_ms,
            first_sse_write_ms: self.first_sse_write_ms,
            stream_finish_ms: self.stream_finish_ms,
        }
    }

    pub(super) fn to_stream_details(&self) -> UsageStreamDetails {
        UsageStreamDetails {
            stream_completed_cleanly: self.stream_completed_cleanly,
            downstream_disconnect: self.downstream_disconnect,
            final_event_type: self.final_event_type.clone(),
            bytes_streamed: self.bytes_streamed,
        }
    }
}
pub async fn send_upstream_request(
    client: &reqwest::Client,
    request: reqwest::RequestBuilder,
    meta: &mut ProviderUsageMetadata,
    rpm_reservation: Option<super::RpmReservation>,
    info: super::upstream_protocol::SendInfo<'_>,
) -> Result<reqwest::Response, reqwest::Error> {
    let request = request.build()?;
    meta.upstream_request = llm_access_core::usage::UsageUpstreamRequest::from_http_request(
        request.method().as_str(),
        request.url(),
        request.headers(),
    );
    meta.record_upstream_start();
    if let Some(rpm_reservation) = rpm_reservation {
        rpm_reservation.commit();
    }
    use super::upstream_protocol::Wire;
    let track_model = matches!(info.protocol, Wire::KiroGenerate | Wire::KiroResponses);
    let mut send = meta.begin_send(info);
    // The final encoded payload after profile selection. Never collect or
    // buffer a stream just to measure its size.
    send.request_bytes = request
        .body()
        .and_then(reqwest::Body::as_bytes)
        .map(<[u8]>::len);
    let mut result = client.execute(request).await;
    if track_model {
        if let Ok(response) = &mut result {
            send.track_kiro_model(response);
        }
    }
    send.finish(&result);
    result
}
pub fn capture_client_request_body_json(meta: &mut ProviderUsageMetadata, body: &[u8]) {
    if meta.client_request_body_json.is_none() {
        meta.client_request_body_json = Some(Bytes::copy_from_slice(body));
    }
}
pub fn capture_upstream_request_body_json(meta: &mut ProviderUsageMetadata, body: &[u8]) {
    if meta.upstream_request_body_json.is_none() {
        meta.upstream_request_body_json = Some(Bytes::copy_from_slice(body));
    }
}
pub fn capture_error_message(meta: &mut ProviderUsageMetadata, message: &str) {
    if meta.error_message.is_some() {
        return;
    }
    let trimmed = message.trim();
    if !trimmed.is_empty() {
        meta.error_message = Some(trimmed.to_string());
    }
}
pub fn capture_error_body(meta: &mut ProviderUsageMetadata, body: &str) {
    if meta.error_body.is_some() {
        return;
    }
    let trimmed = body.trim();
    if !trimmed.is_empty() {
        meta.error_body = Some(trimmed.to_string());
    }
}
pub fn capture_error_bytes(meta: &mut ProviderUsageMetadata, bytes: &Bytes) {
    capture_error_message(meta, &summarize_error_bytes(bytes));
    let body = String::from_utf8_lossy(bytes.as_ref());
    capture_error_body(meta, &body);
}
pub fn capture_response_body(meta: &mut ProviderUsageMetadata, body: &str) {
    if meta.response_body.is_some() {
        return;
    }
    meta.response_body = Some(body.to_string());
}

pub fn merge_routing_diagnostics_json(meta: &mut ProviderUsageMetadata, diagnostics: &str) {
    let mut merged = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    if let Ok(Value::Object(extra)) = serde_json::from_str::<Value>(diagnostics) {
        merged.extend(extra);
    }
    meta.routing_diagnostics_json = Some(Value::Object(merged).to_string());
}


impl ProviderUsageMetadata {
    pub(super) fn mark_session_blocked(&mut self) {
        self.session_blocked = true;
    }
}

pub fn captured_body_json(body: &Option<Bytes>) -> Option<llm_access_core::usage::UsageBody> {
    body.as_ref()
        .map(|bytes| llm_access_core::usage::UsageBody::from_bytes(bytes.clone()))
}
