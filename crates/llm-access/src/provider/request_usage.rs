//! Allocate correlation before dispatch and attach it at the public HTTP edge.
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

use async_trait::async_trait;
use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, HeaderMap, Method, StatusCode, Uri},
    response::Response,
};
use futures_util::StreamExt;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::{AuthenticatedKey, ControlStore},
    usage::UsageEvent,
};
use serde_json::{json, Value};

tokio::task_local! { pub(super) static CURRENT: Arc<RequestUsage>; }

pub(super) struct RequestUsage {
    pub id: String,
    recorded: AtomicBool,
    method: Method,
    uri: Uri,
    reservation: std::sync::OnceLock<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>>,
}
impl RequestUsage {
    pub fn new(method: Method, uri: Uri) -> Arc<Self> {
        Arc::new(Self {
            id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
            recorded: AtomicBool::new(false),
            method,
            uri,
            reservation: std::sync::OnceLock::new(),
        })
    }
    pub fn reserve(
        &self,
        store: &dyn ControlStore,
        request: &axum::extract::Request,
    ) -> anyhow::Result<()> {
        self.reserve_bytes(store, crate::usage_admission::request_body_bytes(request))
    }
    fn reserve_bytes(&self, store: &dyn ControlStore, bytes: usize) -> anyhow::Result<()> {
        if self.reservation.get().is_none() {
            let lease = store.reserve_usage_request(bytes)?;
            let _ = self.reservation.set(lease);
        }
        Ok(())
    }
    pub async fn record_unhandled(
        &self,
        store: &dyn ControlStore,
        key: Option<&AuthenticatedKey>,
        status: StatusCode,
    ) {
        if self.recorded.load(Ordering::Acquire) {
            return;
        }
        // Rejections must not become an unbounded queue of audit waiters when
        // the journal is already full. They own no parsed request payload.
        if let Err(error) = self.reserve_bytes(store, 0) {
            self.recorded.store(true, Ordering::Release);
            tracing::warn!(usage_id = %self.id, status = status.as_u16(), %error,
                "request rejected while usage admission is unavailable");
            return;
        }
        let provider = key
            .and_then(|key| ProviderType::from_storage_str(&key.provider_type))
            .or_else(|| {
                llm_access_core::routes::provider_route_requirement(self.uri.path())
                    .map(|r| r.provider_type)
            })
            .unwrap_or(ProviderType::Codex);
        let event = UsageEvent {
            event_id: self.id.clone(),
            created_at_ms: chrono::Utc::now().timestamp_millis(),
            provider_type: provider,
            protocol_family: if self.uri.path().ends_with("/messages") {
                ProtocolFamily::Anthropic
            } else {
                ProtocolFamily::OpenAi
            },
            key_id: key.map(|k| k.key_id.clone()).unwrap_or_default(),
            key_name: key
                .map(|k| k.key_name.clone())
                .unwrap_or_else(|| "unauthenticated".into()),
            request_method: self.method.to_string(),
            request_url: self.uri.to_string(),
            endpoint: self.uri.path().into(),
            status_code: i64::from(status.as_u16()),
            error_message: Some(format!(
                "Request rejected with HTTP {} before provider usage was recorded",
                status.as_u16()
            )),
            error_class: Some("gateway_request_rejected".into()),
            ..Default::default()
        };
        if let Err(error) = store
            .apply_usage_rollup_reserved(event, self.reservation.get().cloned().flatten())
            .await
        {
            tracing::error!(usage_id=%self.id, %error, "failed to record rejected request");
        } else {
            self.recorded.store(true, Ordering::Release);
        }
    }
}

fn canonical_endpoint(path: &str) -> String {
    super::codex_auth::normalized_codex_gateway_path(path)
        .or_else(|| super::kiro_protocol::normalized_kiro_messages_path(path).map(str::to_owned))
        .unwrap_or_else(|| path.into())
}

pub(crate) async fn middleware(
    axum::extract::State(state): axum::extract::State<super::ProviderState>,
    request: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    if llm_access_core::routes::provider_route_requirement(request.uri().path()).is_none()
        && request.uri().path() != "/v1/models"
    {
        return next.run(request).await;
    }
    let context = RequestUsage::new(request.method().clone(), request.uri().clone());
    let response = CURRENT.scope(context.clone(), next.run(request)).await;
    if !response.status().is_success() && response.status() != StatusCode::SWITCHING_PROTOCOLS {
        context
            .record_unhandled(state.control_store.as_ref(), None, response.status())
            .await;
    }
    attach(response, context.id.clone()).await
}

pub(super) fn current_id() -> Option<String> {
    CURRENT.try_with(|c| c.id.clone()).ok()
}
pub(super) fn unrecorded_id() -> Option<String> {
    CURRENT
        .try_with(|c| (!c.recorded.load(Ordering::Acquire)).then(|| c.id.clone()))
        .ok()
        .flatten()
}

pub(super) struct RequestUsageStore {
    pub inner: Arc<dyn ControlStore>,
    pub context: Arc<RequestUsage>,
    pub key_id: String,
}
#[async_trait]
impl ControlStore for RequestUsageStore {
    async fn load_codex_session_snapshots(
        &self,
    ) -> anyhow::Result<Vec<llm_access_core::store::CodexSessionSnapshot>> {
        self.inner.load_codex_session_snapshots().await
    }
    async fn save_codex_session_snapshots(
        &self,
        snapshots: &[llm_access_core::store::CodexSessionSnapshot],
    ) -> anyhow::Result<()> {
        self.inner.save_codex_session_snapshots(snapshots).await
    }
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        self.inner.authenticate_bearer_secret(secret).await
    }
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.apply_usage_rollup_owned(event.clone()).await
    }
    async fn apply_usage_rollup_owned(&self, mut event: UsageEvent) -> anyhow::Result<()> {
        let root = event.event_id == self.context.id;
        let original = event.key_id == self.key_id
            && canonical_endpoint(&event.endpoint) == canonical_endpoint(self.context.uri.path())
            && event.request_method == self.context.method.as_str();
        if root || (original && !self.context.recorded.load(Ordering::Acquire)) {
            // Chains preallocate their own subsequent IDs; only the root is assigned here.
            if !self.context.recorded.swap(true, Ordering::AcqRel) {
                event.event_id.clone_from(&self.context.id);
            }
        }
        self.inner
            .apply_usage_rollup_reserved(event, self.context.reservation.get().cloned().flatten())
            .await
    }
    async fn record_codex_image_key_usage(
        &self,
        key_id: &str,
        tokens: Option<u64>,
        at: i64,
    ) -> anyhow::Result<()> {
        self.inner
            .record_codex_image_key_usage(key_id, tokens, at)
            .await
    }
    async fn record_anthropic_upstream_channel_usage(
        &self,
        channel: &str,
        delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        self.inner
            .record_anthropic_upstream_channel_usage(channel, delta)
            .await
    }
    async fn record_anthropic_upstream_channel_error(
        &self,
        channel: &str,
        error: &str,
        at: i64,
    ) -> anyhow::Result<()> {
        self.inner
            .record_anthropic_upstream_channel_error(channel, error, at)
            .await
    }
}

fn annotate(value: &mut Value, id: &str) {
    for path in ["/error/message", "/response/error/message", "/message"] {
        if let Some(message) = value.pointer_mut(path).filter(|s| s.is_string()) {
            let original = message.as_str().unwrap_or_default();
            let original = original
                .rsplit_once(" (usage id: ")
                .filter(|(_, tail)| tail.ends_with(')'))
                .map_or(original, |(head, _)| head);
            *message = json!(format!("{original} (usage id: {id})"));
        }
    }
    if value.is_object() {
        value["usage_id"] = json!(id);
        if value["error"].is_object() {
            value["error"]["usage_id"] = json!(id);
        }
        if value
            .pointer("/response/error")
            .is_some_and(Value::is_object)
        {
            value["response"]["error"]["usage_id"] = json!(id);
        }
    }
}
fn terminal_error(message: &str, id: &str) -> Bytes {
    let mut value = json!({"type":"error", "error":{"type":"api_error", "message":message}});
    annotate(&mut value, id);
    llm_access_support::sse::encode_sse(Some("error"), &value.to_string())
}

pub(crate) async fn attach(response: Response, id: String) -> Response {
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    parts
        .headers
        .insert("x-llm-usage-id", id.parse().expect("generated usage ID"));
    let sse = is_sse(&parts.headers);
    if !parts.status.is_success() {
        let bytes = match to_bytes(body, 1024 * 1024).await {
            Ok(bytes) => bytes,
            Err(_) => Bytes::from_static(b"Failed to read upstream error response"),
        };
        let mut value = serde_json::from_slice::<Value>(&bytes)
            .ok()
            .filter(Value::is_object)
            .unwrap_or_else(
                || json!({"error":{"type":"api_error","message":String::from_utf8_lossy(&bytes)}}),
            );
        if value.pointer("/error/message").is_none() && value.get("message").is_none() {
            let message = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("Upstream request failed")
                .to_owned();
            value["error"] = json!({"type":"api_error","message":message});
        }
        annotate(&mut value, &id);
        parts.headers.remove(header::CONTENT_LENGTH);
        parts
            .headers
            .insert(header::CONTENT_TYPE, "application/json".parse().expect("content type"));
        return Response::from_parts(parts, Body::from(value.to_string()));
    }
    if !sse {
        return Response::from_parts(parts, body);
    }
    parts.headers.remove(header::CONTENT_LENGTH);
    let stream = async_stream::stream! {
        let mut upstream = body.into_data_stream();
        let mut pending = Vec::new();
        let mut terminal = false;
        while let Some(chunk) = upstream.next().await {
            let chunk = match chunk { Ok(chunk) => chunk, Err(_) => { yield Ok::<Bytes, std::io::Error>(terminal_error("Upstream stream failed before completion", &id)); return; } };
            pending.extend_from_slice(&chunk);
            while let Some(end) = pending.windows(2).position(|w| w == b"\n\n").map(|i| i+2)
                .or_else(|| pending.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i+4)) {
                let frame: Vec<u8> = pending.drain(..end).collect();
                let text = String::from_utf8_lossy(&frame);
                let data = text.lines().filter_map(|line| line.strip_prefix("data:").map(str::trim_start)).collect::<Vec<_>>().join("\n");
                let event = text.lines().find_map(|line| line.strip_prefix("event:").map(str::trim));
                let mut value = serde_json::from_str::<Value>(&data).ok();
                let kind = value.as_ref().and_then(|v| v["type"].as_str()).or(event);
                terminal |= data.trim() == "[DONE]" || matches!(kind, Some("response.completed" | "message_stop" | "response.failed" | "response.incomplete" | "error"));
                let failed = matches!(kind, Some("error" | "response.failed" | "response.incomplete")) || value.as_ref().is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()));
                terminal |= failed;
                if failed {
                    if let Some(value) = &mut value { annotate(value, &id); yield Ok(llm_access_support::sse::encode_sse(event, &value.to_string())); }
                    else { yield Ok(terminal_error(&data, &id)); }
                } else { yield Ok(Bytes::from(frame)); }
            }
            if pending.len() > 16 * 1024 * 1024 { yield Ok(terminal_error("Upstream stream frame exceeds size limit", &id)); return; }
        }
        if !terminal { yield Ok(terminal_error("Upstream stream ended before completion", &id)); }
    };
    Response::from_parts(parts, Body::from_stream(stream))
}
fn is_sse(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/event-stream"))
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;

    use super::*;
    #[tokio::test]
    async fn json_plain_text_and_unreadable_http_failures_always_include_id() {
        for response in [
            (StatusCode::BAD_GATEWAY, "upstream stream was rejected before a valid response could be delivered").into_response(),
            (StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({"error":{"type":"api_error","message":"No usable account turn-state ticket"}}))).into_response(),
            Response::builder().status(502).body(Body::from_stream(futures_util::stream::iter([Err::<Bytes,_>(std::io::Error::other("read error"))]))).expect("response"),
        ] {
            let response = attach(response, "llm-usage-test".into()).await;
            assert_eq!(response.headers()["x-llm-usage-id"], "llm-usage-test");
            let bytes = to_bytes(response.into_body(), 10000).await.expect("body");
            let value: Value = serde_json::from_slice(&bytes).expect("json");
            assert_eq!(value["error"]["usage_id"], "llm-usage-test");
            assert!(value["error"]["message"].as_str().expect("message").ends_with("(usage id: llm-usage-test)"));
        }
    }
    #[tokio::test]
    async fn split_sse_failures_and_transport_eof_have_id_without_changing_success_frames() {
        for ending in [b"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"failed\"}}\n\n".as_slice(), b"", b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"bad\"}}}\n\n"] {
            let mut input = b": keepalive\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n".to_vec();
            input.extend_from_slice(ending);
            let chunks = input.chunks(7).map(|c| Ok::<_, std::io::Error>(Bytes::copy_from_slice(c))).collect::<Vec<_>>();
            let response = Response::builder().header(header::CONTENT_TYPE,"text/event-stream").body(Body::from_stream(futures_util::stream::iter(chunks))).expect("response");
            let output = attach(response, "llm-usage-test".into()).await;
            let bytes = to_bytes(output.into_body(), 10000).await.expect("body");
            let text = String::from_utf8(bytes.to_vec()).expect("utf8");
            assert!(text.starts_with(": keepalive\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"));
            assert!(text.contains("(usage id: llm-usage-test)"));
        }
    }
    #[tokio::test]
    async fn request_error_id_matches_persisted_usage_even_with_an_absolute_url() {
        #[derive(Default)]
        struct Store {
            events: parking_lot::Mutex<Vec<UsageEvent>>,
            saturated: AtomicBool,
        }
        #[async_trait]
        impl ControlStore for Store {
            fn reserve_usage_request(
                &self,
                _: usize,
            ) -> anyhow::Result<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>>
            {
                anyhow::ensure!(!self.saturated.load(Ordering::Acquire), "writer occupied");
                Ok(None)
            }
            async fn load_codex_session_snapshots(
                &self,
            ) -> anyhow::Result<Vec<llm_access_core::store::CodexSessionSnapshot>> {
                Ok(vec![])
            }
            async fn save_codex_session_snapshots(
                &self,
                _: &[llm_access_core::store::CodexSessionSnapshot],
            ) -> anyhow::Result<()> {
                Ok(())
            }
            async fn record_codex_image_key_usage(
                &self,
                _: &str,
                _: Option<u64>,
                _: i64,
            ) -> anyhow::Result<()> {
                Ok(())
            }
            async fn record_anthropic_upstream_channel_usage(
                &self,
                _: &str,
                _: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
            ) -> anyhow::Result<()> {
                Ok(())
            }
            async fn authenticate_bearer_secret(
                &self,
                _: &str,
            ) -> anyhow::Result<Option<AuthenticatedKey>> {
                Ok(None)
            }
            async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
                self.events.lock().push(event.clone());
                Ok(())
            }
        }
        let store = Arc::new(Store::default());
        let context = RequestUsage::new(Method::POST, "/v1/responses".parse().expect("uri"));
        let recorder = RequestUsageStore {
            inner: store.clone(),
            context: context.clone(),
            key_id: "key".into(),
        };
        recorder
            .apply_usage_rollup_owned(UsageEvent {
                event_id: "old-generated-id".into(),
                key_id: "key".into(),
                endpoint: "/v1/responses".into(),
                request_url: "https://host/v1/responses".into(),
                request_method: "POST".into(),
                status_code: 502,
                ..Default::default()
            })
            .await
            .expect("record");
        context
            .record_unhandled(store.as_ref(), None, StatusCode::BAD_GATEWAY)
            .await;
        {
            let events = store.events.lock();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].event_id, context.id);
        }
        // Capacity errors retain a correlation ID in the process log and must
        // not wait for the same full writer in order to return their 503.
        store.saturated.store(true, Ordering::Release);
        let rejected = RequestUsage::new(Method::POST, "/v1/responses".parse().expect("uri"));
        rejected
            .record_unhandled(store.as_ref(), None, StatusCode::SERVICE_UNAVAILABLE)
            .await;
        assert!(rejected.recorded.load(Ordering::Acquire));
        assert_eq!(store.events.lock().len(), 1);
    }
}
