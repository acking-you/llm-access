//! Request logging and lifecycle monitoring.

use std::time::Instant;

use axum::{body::Body, http::StatusCode, response::Response};
use http_body_util::{BodyExt, StreamBody};
use serde_json::{Value, json};

use crate::{
    anthropic::error::UpstreamErrorDetails,
    logging::Logger,
    monitor::{CompletionReservation, EndpointKind, MonitorHandle},
};

pub fn monitor_response_body(response: Response, guard: RequestMonitorGuard) -> Response {
    let status = response.status();
    let (parts, body) = response.into_parts();
    let stream =
        futures_util::stream::unfold((body, guard), move |(mut body, mut guard)| async move {
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref().filter(|data| !data.is_empty()) {
                        guard.response_body_chunk(data);
                        guard.first_downstream_frame();
                    }
                    Some((Ok(frame), (body, guard)))
                },
                Some(Err(err)) => {
                    guard.failed(status, err.to_string());
                    Some((Err(err), (body, guard)))
                },
                None => {
                    guard.completed(status);
                    None
                },
            }
        });
    Response::from_parts(parts, Body::new(StreamBody::new(stream)))
}

pub(super) struct RequestLogContext<'a> {
    pub(super) req_id: &'a str,
    pub(super) provider: Option<&'a str>,
    pub(super) model: Option<&'a str>,
    pub(super) count_tokens: bool,
    pub(super) status: StatusCode,
    pub(super) started_at: Instant,
}

pub(super) fn log_request_completed(log: &Logger, ctx: RequestLogContext<'_>) {
    log.info(
        "request_completed",
        Some(serde_json::Map::from_iter([
            ("reqId".to_string(), json!(ctx.req_id)),
            ("provider".to_string(), json!(ctx.provider)),
            ("model".to_string(), json!(ctx.model)),
            ("countTokens".to_string(), json!(ctx.count_tokens)),
            ("status".to_string(), json!(ctx.status.as_u16())),
            ("ms".to_string(), json!(ctx.started_at.elapsed().as_millis())),
        ])),
    );
}

pub(super) struct FailedResponseLogContext<'a> {
    pub(super) req_id: &'a str,
    pub(super) usage_id: &'a str,
    pub(super) provider: Option<&'a str>,
    pub(super) model: Option<&'a str>,
    pub(super) count_tokens: bool,
    pub(super) started_at: Instant,
}

pub(super) struct FailedResponseDetails {
    pub(super) message: String,
    pub(super) response_body: String,
}

pub(super) async fn record_failed_response(
    log: &Logger,
    ctx: FailedResponseLogContext<'_>,
    response: Response,
) -> (Response, Option<FailedResponseDetails>) {
    if response.status().is_success() {
        return (response, None);
    }

    let status = response.status();
    let (mut parts, body) = response.into_parts();
    let upstream_message = parts
        .extensions
        .remove::<UpstreamErrorDetails>()
        .map(|details| details.message);
    let bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            log.info(
                "request_failed",
                Some(serde_json::Map::from_iter([
                    ("reqId".to_string(), json!(ctx.req_id)),
                    ("provider".to_string(), json!(ctx.provider)),
                    ("model".to_string(), json!(ctx.model)),
                    ("countTokens".to_string(), json!(ctx.count_tokens)),
                    ("status".to_string(), json!(status.as_u16())),
                    ("ms".to_string(), json!(ctx.started_at.elapsed().as_millis())),
                    ("bodyReadError".to_string(), json!(err.to_string())),
                ])),
            );
            parts.headers.remove(http::header::CONTENT_LENGTH);
            return (Response::from_parts(parts, Body::empty()), None);
        },
    };

    let response_body = serde_json::from_slice::<Value>(&bytes).ok();
    let message = upstream_message
        .or_else(|| response_body.as_ref().and_then(error_message_from_json))
        .or_else(|| {
            std::str::from_utf8(&bytes)
                .ok()
                .map(str::trim)
                .filter(|message| !message.is_empty())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| format!("HTTP {}", status.as_u16()));
    let fields = serde_json::Map::from_iter([
        ("reqId".to_string(), json!(ctx.req_id)),
        ("provider".to_string(), json!(ctx.provider)),
        ("model".to_string(), json!(ctx.model)),
        ("countTokens".to_string(), json!(ctx.count_tokens)),
        ("status".to_string(), json!(status.as_u16())),
        ("ms".to_string(), json!(ctx.started_at.elapsed().as_millis())),
        ("message".to_string(), json!(message)),
    ]);
    log.info("request_failed", Some(fields));
    let public_bytes = append_usage_id_to_error_body(&bytes, response_body.as_ref(), ctx.usage_id);
    let response_body = String::from_utf8_lossy(&public_bytes).into_owned();
    parts.headers.remove(http::header::CONTENT_LENGTH);
    let mut response = Response::from_parts(parts, Body::from(public_bytes));
    if let Ok(value) = http::HeaderValue::from_str(ctx.usage_id) {
        response.headers_mut().insert("x-llm-usage-id", value);
    }

    (
        response,
        Some(FailedResponseDetails {
            message,
            response_body,
        }),
    )
}

fn append_usage_id_to_error_body(bytes: &[u8], parsed: Option<&Value>, usage_id: &str) -> Vec<u8> {
    let Some(parsed) = parsed else { return bytes.to_vec() };
    let mut value = parsed.clone();
    let Some(message) = value
        .pointer("/error/message")
        .and_then(Value::as_str)
        .map(|message| {
            message
                .rsplit_once(" (usage id: ")
                .filter(|(_, suffix)| suffix.ends_with(')'))
                .map_or_else(|| message.to_owned(), |(base, _)| base.to_owned())
        })
    else {
        return bytes.to_vec();
    };
    if let Some(slot) = value.pointer_mut("/error/message") {
        *slot = Value::String(format!("{message} (usage id: {usage_id})"));
    }
    serde_json::to_vec(&value).unwrap_or_else(|_| bytes.to_vec())
}

pub(super) async fn finish_failed_request(
    log: &Logger,
    monitor: Option<&MonitorHandle>,
    ctx: FailedResponseLogContext<'_>,
    response: Response,
    fallback_message: impl Into<String>,
) -> Response {
    let fallback_message = fallback_message.into();
    let status = response.status();
    log_request_completed(log, RequestLogContext {
        req_id: ctx.req_id,
        provider: ctx.provider,
        model: ctx.model,
        count_tokens: ctx.count_tokens,
        status,
        started_at: ctx.started_at,
    });
    let req_id = ctx.req_id;
    let (response, details) = record_failed_response(log, ctx, response).await;
    if let Some(details) = details.as_ref()
        && let Some(monitor) = monitor
    {
        monitor.response_body_chunk(req_id, details.response_body.as_bytes());
    }
    monitor_failed(
        monitor,
        req_id,
        Some(status),
        details
            .as_ref()
            .map(|details| details.message.as_str())
            .unwrap_or(&fallback_message),
    );
    response
}

pub(super) async fn finish_provider_response(
    log: &Logger,
    ctx: FailedResponseLogContext<'_>,
    response: Response,
    mut guard: RequestMonitorGuard,
) -> Response {
    // provider response
    // ├─ 2xx ─► stream wrapper ─► completed only after EOF
    // │                         └► failed if body polling errors
    // └─ 4xx/5xx ─► buffer once ─► reusable response body + failure details
    let status = response.status();
    log_request_completed(log, RequestLogContext {
        req_id: ctx.req_id,
        provider: ctx.provider,
        model: ctx.model,
        count_tokens: ctx.count_tokens,
        status,
        started_at: ctx.started_at,
    });
    if status.is_success() {
        let mut response = response;
        if let Ok(value) = http::HeaderValue::from_str(ctx.usage_id) {
            response.headers_mut().insert("x-llm-usage-id", value);
        }
        return monitor_response_body(response, guard);
    }

    let (response, details) = record_failed_response(log, ctx, response).await;
    if let Some(details) = details.as_ref() {
        guard.response_body_chunk(details.response_body.as_bytes());
    }
    guard.failed(
        status,
        details
            .map(|details| details.message)
            .unwrap_or_else(|| format!("HTTP {}", status.as_u16())),
    );
    response
}

fn error_message_from_json(response_body: &Value) -> Option<String> {
    response_body
        .get("error")
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .or_else(|| response_body.get("message").and_then(Value::as_str))
        .map(str::to_owned)
}

pub struct RequestMonitorGuard {
    monitor: Option<MonitorHandle>,
    req_id: String,
}

impl RequestMonitorGuard {
    pub fn new(monitor: Option<MonitorHandle>, req_id: String) -> Self {
        Self {
            monitor,
            req_id,
        }
    }

    fn completed(&mut self, status: StatusCode) {
        if let Some(monitor) = self.monitor.take() {
            monitor.request_completed(&self.req_id, status.as_u16(), None, None);
        }
    }

    fn first_downstream_frame(&self) {
        if let Some(monitor) = self.monitor.as_ref() {
            monitor.first_downstream_frame(&self.req_id);
        }
    }

    fn response_body_chunk(&self, bytes: &[u8]) {
        if let Some(monitor) = self.monitor.as_ref() {
            monitor.response_body_chunk(&self.req_id, bytes);
        }
    }

    pub(super) fn failed(&mut self, status: StatusCode, error: String) {
        if let Some(monitor) = self.monitor.take() {
            monitor.request_failed(&self.req_id, Some(status.as_u16()), error);
        }
    }
}

impl Drop for RequestMonitorGuard {
    fn drop(&mut self) {
        if let Some(monitor) = self.monitor.as_ref() {
            monitor.request_abandoned(
                &self.req_id,
                "Client response stream disconnected before completion",
            );
        }
    }
}

pub(super) fn monitor_failed(
    monitor: Option<&MonitorHandle>,
    req_id: &str,
    status: Option<StatusCode>,
    error: impl Into<String>,
) {
    if let Some(monitor) = monitor {
        monitor.request_failed(req_id, status.map(|status| status.as_u16()), error);
    }
}

/// The managed policy gate reserves before parsing. Standalone protocol
/// callers reserve here, also before their body is buffered.
pub(super) async fn reserve_request_completion(
    monitor: Option<&MonitorHandle>,
    request: &mut axum::http::Request<Body>,
    req_id: &str,
) -> Result<Option<CompletionReservation>, Box<Response>> {
    let Some(monitor) = monitor else {
        return Ok(None);
    };
    if let Some(reservation) = request.extensions_mut().remove::<CompletionReservation>() {
        return Ok(Some(reservation));
    }
    monitor.reserve_completion().await.map(Some).map_err(|_| {
        let usage_id = request
            .extensions()
            .get::<crate::provider::ManagedRequestContext>()
            .and_then(|context| context.request_metadata.usage_event_id.as_deref())
            .unwrap_or(req_id);
        Box::new(crate::anthropic::json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            format!("usage recorder unavailable (usage id: {usage_id})"),
        ))
    })
}

pub(super) fn start_request_monitor(
    monitor: Option<&MonitorHandle>,
    completion: Option<CompletionReservation>,
    req_id: &str,
    session_id: Option<String>,
    endpoint: EndpointKind,
    managed_context: Option<&crate::provider::ManagedRequestContext>,
) {
    if let Some(monitor) = monitor {
        monitor.request_started(
            completion.expect("reserve before monitoring"),
            req_id,
            session_id,
            endpoint,
        );
        if let Some(context) = managed_context {
            monitor.managed_context_resolved(req_id, context);
        }
    }
}

pub(super) fn provider_selected(
    monitor: Option<&MonitorHandle>,
    req_id: &str,
    provider: &str,
    model: &str,
    effort: Option<String>,
) {
    let Some(monitor) = monitor else {
        return;
    };
    monitor.provider_selected(req_id, provider, model, effort);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::append_usage_id_to_error_body;

    #[test]
    fn public_error_body_includes_usage_id_without_replacing_message() {
        let body = serde_json::to_vec(&json!({
            "error": {"type": "api_error", "message": "safe failure"}
        }))
        .unwrap();
        let parsed = serde_json::from_slice(&body).unwrap();
        let output = append_usage_id_to_error_body(&body, Some(&parsed), "usage-123");
        let value: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(value["error"]["message"], "safe failure (usage id: usage-123)");
    }

    #[test]
    fn public_error_body_replaces_a_stale_usage_id() {
        let body = serde_json::to_vec(&json!({
            "error": {"type": "api_error", "message": "safe failure (usage id: old)"}
        }))
        .unwrap();
        let parsed = serde_json::from_slice(&body).unwrap();
        let output = append_usage_id_to_error_body(&body, Some(&parsed), "usage-123");
        let value: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(value["error"]["message"], "safe failure (usage id: usage-123)");
    }
}
