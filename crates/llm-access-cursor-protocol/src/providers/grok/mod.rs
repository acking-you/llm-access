pub mod auth;
pub mod client;
pub mod count_tokens;
mod protocol;
#[cfg(test)]
mod protocol_tests;
pub mod translate;

use std::{
    borrow::Cow,
    convert::Infallible,
    sync::atomic::{AtomicU64, Ordering},
};

use async_trait::async_trait;
use axum::{
    Json,
    body::Body,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use llm_access_core::store::ManagedAccountProvider;

use self::translate::{
    accumulate::accumulate_response,
    model_allowlist::{assert_allowed_model, resolve_model},
    request::translate_request,
    stream::{SseDecoder, StreamTranslator},
};
use crate::{
    anthropic::{
        error::{json_error, json_error_with_upstream_details},
        schema::{CountTokensResponse, MessagesRequest},
    },
    monitor::{MonitorHandle, OpenAiResponsesUsageTracker, provider_usage_details},
    provider::{ManagedAccountPoolError, ManagedAccountSelection, Provider, RequestContext},
    registry::GROK_MODELS,
};

pub struct GrokProvider {
    base_url: String,
    client_version: String,
}

static GROK_ROUTE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl GrokProvider {
    pub fn new() -> Self {
        Self {
            base_url: crate::config::grok_base_url(),
            client_version: crate::config::grok_client_version(),
        }
    }

    async fn post_managed(
        &self,
        body: &[u8],
        extra_headers: &[(String, String)],
        ctx: &RequestContext,
        streaming: bool,
    ) -> Result<client::GrokResponse, client::GrokError> {
        let Some(managed) = ctx.managed_context.as_ref() else {
            return Err(client::GrokError::authentication(
                "Grok requests require an llm-access managed key and account route",
            ));
        };
        let candidates = managed.quota_ordered_candidates(
            &[ManagedAccountProvider::Grok],
            ctx.session_id.as_deref(),
            GROK_ROUTE_SEQUENCE.fetch_add(1, Ordering::Relaxed),
        );
        let max_swaps = candidates.len().saturating_sub(1).min(u32::MAX as usize) as u32;
        // Admission failures consume no upstream-attempt budget. Scan the
        // whole model pool before considering a different transport/model.

        let mut selected_any = false;
        let mut last_error = None;
        for candidate in candidates {
            let selection = if selected_any {
                match managed.select_failover(candidate, max_swaps) {
                    Ok(Some(selection)) => selection,
                    Ok(None) => continue,
                    Err(error) => {
                        last_error = Some(pool_error(error));
                        continue;
                    },
                }
            } else {
                match managed.select_initial(candidate) {
                    Ok(selection) => selection,
                    Err(error) => {
                        last_error = Some(pool_error(error));
                        continue;
                    },
                }
            };
            selected_any = true;
            if let Some(monitor) = ctx.monitor.as_ref() {
                monitor.account_selected(&ctx.req_id, &selection.credential.account_name);
            }

            match self
                .post_selected(selection, body, extra_headers, ctx, streaming)
                .await
            {
                Ok(response) => return Ok(response),
                Err(error) if grok_error_uses_account_failover(&error) => {
                    last_error = Some(error);
                },
                Err(error) => return Err(error),
            }
        }

        Err(last_error.unwrap_or_else(|| {
            client::GrokError::unavailable("No eligible Grok account is available for this key")
        }))
    }

    async fn post_selected(
        &self,
        selection: ManagedAccountSelection,
        body: &[u8],
        extra_headers: &[(String, String)],
        ctx: &RequestContext,
        streaming: bool,
    ) -> Result<client::GrokResponse, client::GrokError> {
        let managed = ctx
            .managed_context
            .as_ref()
            .expect("managed Grok selection requires managed context");
        let mut credential = selection.credential;
        let mut refreshed = false;
        if auth::grok_credential_needs_refresh(&credential) {
            credential = managed
                .refresh_current(&credential.access_token)
                .await
                .map_err(pool_error)?
                .ok_or_else(|| {
                    client::GrokError::authentication(
                        "Managed Grok credential is expired and cannot be refreshed",
                    )
                })?;
            refreshed = true;
        }

        let client = client::GrokClient::new(
            self.base_url.clone(),
            self.client_version.clone(),
            credential.proxy.as_ref(),
        )
        .map_err(|_| client::GrokError::unavailable("Grok transport is unavailable"))?
        .with_headers_timeout(managed.request_metadata.upstream_headers_timeout)
        .with_streaming(streaming);
        if let Some(monitor) = ctx.monitor.as_ref() {
            match client.usage_request(extra_headers) {
                Ok(upstream_request) => {
                    monitor.upstream_request_resolved(&ctx.req_id, upstream_request, Some(body));
                },
                Err(error) => {
                    tracing::warn!(
                        request_id = %ctx.req_id,
                        "failed to snapshot Grok upstream request metadata: {error:#}"
                    );
                },
            }
        }
        let first = client
            .post_bytes_with_headers(&credential.access_token, body, extra_headers)
            .await;
        let error = match first {
            Ok(response) => {
                if let Some(monitor) = ctx.monitor.as_ref() {
                    monitor.upstream_headers_received(&ctx.req_id);
                }
                return Ok(response);
            },
            Err(error) => error,
        };
        if error.status != StatusCode::UNAUTHORIZED
            || refreshed
            || error.should_retry == Some(false)
        {
            return Err(error);
        }

        // A 401 is the sole same-account replay: refreshing rotates the
        // credential, while all transport/capacity retries switch accounts.
        let Some(refreshed) = managed
            .refresh_current(&credential.access_token)
            .await
            .map_err(pool_error)?
        else {
            return Err(error);
        };
        if let Some(monitor) = ctx.monitor.as_ref() {
            monitor.same_account_retry(&ctx.req_id, "oauth_401_refresh");
        }
        let response = client
            .post_bytes_with_headers(&refreshed.access_token, body, extra_headers)
            .await?;
        if let Some(monitor) = ctx.monitor.as_ref() {
            monitor.upstream_headers_received(&ctx.req_id);
        }
        Ok(response)
    }

    pub async fn handle_responses_raw(
        &self,
        body: &[u8],
        model: String,
        ctx: RequestContext,
        inbound_headers: &HeaderMap,
    ) -> Response {
        let model = resolve_model(&model);
        if let Err(error) = assert_allowed_model(&model) {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
        }
        if let Some(monitor) = &ctx.monitor {
            monitor.model_resolved(&ctx.req_id, &model);
        }
        let mut extra_headers = grok_passthrough_request_headers(inbound_headers);
        let mut upstream_body = Cow::Borrowed(body);
        let mut streaming = false;
        if let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(body) {
            streaming = value["stream"] == true;
            for (name, value) in translate::request::grok_compaction_headers_from_value(
                value.get("context_management"),
            ) {
                if !extra_headers
                    .iter()
                    .any(|(existing, _)| existing.eq_ignore_ascii_case(&name))
                {
                    extra_headers.push((name, value));
                }
            }
            let normalized = (|| -> anyhow::Result<bool> {
                let mut changed = protocol::normalize_responses(&mut value)?;
                changed |= crate::openai::request::normalize_request(&mut value)?;
                let cached_searches = value["tools"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|tool| {
                        matches!(tool["type"].as_str(), Some("web_search" | "web_search_preview"))
                            && tool["external_web_access"] == false
                    })
                    .count();
                changed |= translate::request::normalize_responses_web_search(&mut value)?;
                if cached_searches != 0
                    && let Some(monitor) = &ctx.monitor
                {
                    monitor.web_search_adapted(&ctx.req_id, cached_searches);
                }
                changed |= translate::request::normalize_responses_tool_choice(&mut value)?;
                changed |= translate::request::normalize_responses_function_schemas(&mut value)?;
                let requested_effort = value.pointer("/reasoning/effort").cloned();
                if translate::request::normalize_responses_reasoning(&mut value, &model) {
                    changed = true;
                    if let Some(monitor) = &ctx.monitor {
                        monitor.reasoning_effort_adapted(
                            &ctx.req_id,
                            requested_effort.unwrap_or_default(),
                            value["reasoning"]["effort"].clone(),
                        );
                    }
                }
                if value.get("model").and_then(serde_json::Value::as_str) != Some(&model) {
                    value["model"] = serde_json::json!(&model);
                    changed = true;
                }
                changed |= protocol::request_context(&mut value, &model, &ctx, &mut extra_headers);
                Ok(changed)
            })();
            match normalized {
                Ok(true) => upstream_body = Cow::Owned(value.to_string().into_bytes()),
                Ok(false) => {},
                Err(error) => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        error.to_string(),
                    );
                },
            }
        }
        let upstream = match self
            .post_managed(&upstream_body, &extra_headers, &ctx, streaming)
            .await
        {
            Ok(response) => response,
            Err(error) => return map_error(error),
        };
        passthrough_response(
            upstream.into_response(),
            ctx.monitor.clone(),
            ctx.req_id.clone(),
            model,
        )
    }
}
impl Default for GrokProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Provider for GrokProvider {
    fn native_reasoning_prefixes(&self) -> &'static [&'static str] {
        &[translate::reasoning::PREFIX]
    }
    fn native_custom_tool_prefixes(&self) -> &'static [&'static str] {
        // Grok Build replays its server-owned x_keyword_search/x_semantic_search
        // items as CustomToolCall; they are not client function invocations.
        &["x_"]
    }
    fn error_policy(&self) -> llm_access_managed_protocol::error_policy::ErrorPolicy {
        llm_access_managed_protocol::error_policy::ErrorPolicy(
            crate::retry::classify_proxy_error_status,
        )
    }
    async fn handle_responses(
        &self,
        body: serde_json::Value,
        model: String,
        ctx: RequestContext,
        headers: http::HeaderMap,
    ) -> Response {
        self.handle_responses_raw(
            &serde_json::to_vec(&body).expect("JSON value"),
            model,
            ctx,
            &headers,
        )
        .await
    }
    fn name(&self) -> &'static str {
        "grok"
    }
    fn supported_models(&self) -> Vec<String> {
        GROK_MODELS
            .iter()
            .map(|model| (*model).to_string())
            .collect()
    }
    async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
        let requested = body.model.clone().unwrap_or_else(|| "grok-4.5".into());
        let resolved = resolve_model(&requested);
        if let Err(error) = assert_allowed_model(&resolved) {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
        }
        let translated = match translate_request(&body, resolved.clone()) {
            Ok(value) => value,
            Err(error) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    error.to_string(),
                );
            },
        };
        if let Some(monitor) = &ctx.monitor {
            monitor.model_resolved(&ctx.req_id, &resolved);
            if let Some(reasoning) = &translated.reasoning {
                let requested = body
                    .extra
                    .get("output_config")
                    .and_then(|config| config.get("effort"))
                    .cloned()
                    .unwrap_or_default();
                if requested != reasoning.effort {
                    monitor.reasoning_effort_adapted(
                        &ctx.req_id,
                        requested,
                        serde_json::json!(reasoning.effort),
                    );
                }
            }
        }
        let mut extra_headers = translate::request::grok_compaction_headers(&body);
        let mut value = match serde_json::to_value(&translated) {
            Ok(value) => value,
            Err(error) => return map_translation_error(error.into()),
        };
        if let Err(error) = protocol::normalize_responses(&mut value) {
            return map_translation_error(error);
        }
        protocol::request_context(&mut value, &resolved, &ctx, &mut extra_headers);
        let translated = serde_json::to_vec(&value).expect("JSON value");
        let upstream = match self
            .post_managed(&translated, &extra_headers, &ctx, true)
            .await
        {
            Ok(response) => response,
            Err(error) => return map_error(error),
        };
        let response_headers = upstream.headers().clone();
        let mut response = if body.stream {
            stream_response(
                upstream,
                format!("msg_{}", uuid::Uuid::new_v4().simple()),
                requested,
                ctx.monitor.clone(),
                ctx.req_id.clone(),
            )
        } else {
            let upstream_bytes = match upstream.into_bytes().await {
                Ok(bytes) => bytes,
                Err(error) => {
                    return map_error(error);
                },
            };
            if let Some(monitor) = ctx.monitor.as_ref()
                && let Some(details) = provider_usage_details(&upstream_bytes)
            {
                monitor.provider_usage_details_updated(&ctx.req_id, details);
            }
            match accumulate_response(
                &upstream_bytes,
                &format!("msg_{}", uuid::Uuid::new_v4().simple()),
                &requested,
            ) {
                Ok(value) => {
                    if let Some(monitor) = ctx.monitor.as_ref() {
                        monitor.usage_updated(
                            &ctx.req_id,
                            value
                                .pointer("/usage/input_tokens")
                                .and_then(|v| v.as_u64()),
                            value
                                .pointer("/usage/output_tokens")
                                .and_then(|v| v.as_u64()),
                        );
                    }
                    (StatusCode::OK, Json(value)).into_response()
                },
                Err(error) => map_translation_error(error),
            }
        };
        for name in PASSTHROUGH_RESPONSE_HEADERS {
            if let Some(value) = response_headers.get(*name) {
                response.headers_mut().insert(*name, value.clone());
            }
        }
        response
    }

    async fn handle_count_tokens(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
        let requested = body.model.clone().unwrap_or_else(|| "grok-4.5".into());
        let resolved = resolve_model(&requested);
        if let Err(error) = assert_allowed_model(&resolved) {
            return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
        }
        let translated = match translate_request(&body, resolved) {
            Ok(value) => value,
            Err(error) => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    error.to_string(),
                );
            },
        };
        let tokens = count_tokens::count_tokens(&translated);
        if let Some(monitor) = ctx.monitor.as_ref() {
            monitor.usage_updated(&ctx.req_id, Some(tokens), None);
        }
        (
            StatusCode::OK,
            Json(CountTokensResponse {
                input_tokens: tokens,
            }),
        )
            .into_response()
    }
}

const PASSTHROUGH_REQUEST_HEADERS: &[&str] = &[
    "x-grok-conv-id",
    "x-grok-req-id",
    "x-grok-session-id",
    "x-grok-agent-id",
    "x-grok-turn-idx",
    "x-grok-doom-loop-check",
    "x-grok-exact-repetition-check",
    "x-grok-transient-retry",
    "x-compaction-at",
    "x-compactions-remaining",
    "x-grok-model-override",
];

const PASSTHROUGH_RESPONSE_HEADERS: &[&str] = &[
    "x-grok-context-window",
    "x-grok-max-completion-tokens",
    "x-models-etag",
    "x-should-retry",
    "retry-after",
    "x-request-id",
];

pub use self::client::{extract_upstream_error_message, is_context_window_overflow};

pub fn is_passthrough_request_header(name: &str) -> bool {
    PASSTHROUGH_REQUEST_HEADERS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(name))
}

pub fn grok_passthrough_request_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for name in PASSTHROUGH_REQUEST_HEADERS {
        let Some(value) = headers.get(*name).and_then(|value| value.to_str().ok()) else {
            continue;
        };
        let value = value.trim();
        if !passthrough_header_value_ok(name, value) {
            continue;
        }
        out.push(((*name).to_string(), value.to_string()));
    }
    out
}

fn passthrough_header_value_ok(name: &str, value: &str) -> bool {
    if value.is_empty()
        || value.len() > 256
        || !value
            .chars()
            .all(|ch| ch.is_ascii() && !ch.is_ascii_control())
    {
        return false;
    }
    match name {
        "x-compactions-remaining" => {
            value.bytes().all(|byte| byte.is_ascii_digit()) && value.parse::<u8>().is_ok()
        },
        "x-grok-turn-idx"
        | "x-grok-transient-retry"
        | "x-compaction-at"
        | "x-grok-doom-loop-check"
        | "x-grok-exact-repetition-check" => {
            value.bytes().all(|byte| byte.is_ascii_digit()) && value.parse::<u64>().is_ok()
        },
        "x-grok-model-override" => {
            value.len() <= 128
                && !value.contains("..")
                && !value.contains('/')
                && value.chars().all(|ch| {
                    ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-' | ':' | '[' | ']')
                })
        },
        _ => true,
    }
}

pub fn grok_passthrough_failed_event(model: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "response.failed",
        "sequence_number": 0,
        "response": {
            "id": "resp_upstream",
            "object": "response",
            "created_at": 0,
            "model": model,
            "status": "failed",
            "output": [],
            "usage": {
                "input_tokens": 0,
                "output_tokens": 0,
                "total_tokens": 0,
                "input_tokens_details": { "cached_tokens": 0 },
                "output_tokens_details": { "reasoning_tokens": 0 }
            },
            "error": {
                "code": "server_error",
                "message": "Grok upstream stream failed"
            }
        }
    })
}

fn grok_passthrough_failed_sse(model: &str) -> Bytes {
    let event = grok_passthrough_failed_event(model);
    Bytes::from(format!("data: {event}\n\n"))
}

fn passthrough_response(
    upstream: reqwest::Response,
    monitor: Option<MonitorHandle>,
    req_id: String,
    model: String,
) -> Response {
    let is_sse = upstream
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
        });
    let mut builder = Response::builder().status(upstream.status());
    if let Some(content_type) = upstream.headers().get(http::header::CONTENT_TYPE) {
        builder = builder.header(http::header::CONTENT_TYPE, content_type);
    }
    if is_sse {
        builder = builder.header(http::header::CACHE_CONTROL, "no-cache");
    }
    for name in PASSTHROUGH_RESPONSE_HEADERS {
        if let Some(value) = upstream.headers().get(*name) {
            builder = builder.header(*name, value);
        }
    }
    // Inspect framing without rewriting valid upstream bytes. A clean TCP EOF
    // is not a successful Responses completion unless a terminal event arrived.
    let source = upstream
        .bytes_stream()
        .map(Some)
        .chain(futures_util::stream::once(async { None }));
    let stream = source.scan(
        (
            monitor,
            req_id,
            OpenAiResponsesUsageTracker::default(),
            SseDecoder::default(),
            false,
            false,
        ),
        move |(monitor, req_id, usage_tracker, decoder, terminal, failed), item| {
            if *failed {
                return std::future::ready(None);
            }
            let failure = match item {
                Some(Ok(chunk)) => if is_sse && !*terminal {
                    let parsed = decoder.push(&chunk).and_then(|events| {
                        for event in events {
                            let value: serde_json::Value = serde_json::from_str(&event.data)?;
                            if matches!(
                                value["type"].as_str(),
                                Some(
                                    "response.completed"
                                        | "response.incomplete"
                                        | "response.failed"
                                        | "error"
                                )
                            ) {
                                *terminal = true;
                                break;
                            }
                        }
                        Ok(())
                    });
                    if parsed.is_err() {
                        Some("Grok upstream SSE framing is invalid".to_string())
                    } else {
                        None
                    }
                } else {
                    None
                }
                .map_or_else(
                    || {
                        let (input_tokens, cache_read_tokens, output_tokens) =
                            usage_tracker.push(&chunk);
                        if let Some(monitor) = monitor.as_ref() {
                            if let Some(details) = usage_tracker.provider_usage_details() {
                                monitor.provider_usage_details_updated(req_id.as_str(), details);
                            }
                            monitor.stream_progress_with_cache(
                                req_id.as_str(),
                                chunk.len() as u64,
                                1,
                                input_tokens,
                                cache_read_tokens,
                                None,
                                output_tokens,
                            );
                        }
                        Ok(chunk)
                    },
                    Err,
                ),
                Some(Err(_)) if *terminal => return std::future::ready(None),
                Some(Err(error)) => Err(error.to_string()),
                None if is_sse && !*terminal => Err("Grok stream ended without completion".into()),
                None => return std::future::ready(None),
            };
            let output = failure.map_err(|message| {
                *failed = true;
                if let Some(monitor) = monitor.as_ref() {
                    monitor.provider_attempt_failed(
                        req_id.as_str(),
                        Some(StatusCode::BAD_GATEWAY.as_u16()),
                        &message,
                    );
                }
                std::io::Error::other(message)
            });
            let output = if is_sse {
                output.or_else(|_| Ok(grok_passthrough_failed_sse(&model)))
            } else {
                output
            };
            std::future::ready(Some(output))
        },
    );
    builder.body(Body::from_stream(stream)).unwrap_or_else(|_| {
        (
            [
                (http::header::CONTENT_TYPE, "text/event-stream"),
                (http::header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(futures_util::stream::once(async {
                Ok::<Bytes, Infallible>(grok_passthrough_failed_sse("grok"))
            })),
        )
            .into_response()
    })
}

fn stream_response(
    response: client::GrokResponse,
    message_id: String,
    model: String,
    monitor: Option<MonitorHandle>,
    req_id: String,
) -> Response {
    stream_body(response.into_stream(), message_id, model, monitor, req_id)
}

fn stream_body<S>(
    upstream: S,
    message_id: String,
    model: String,
    monitor: Option<MonitorHandle>,
    req_id: String,
) -> Response
where
    S: Stream<Item = Result<Bytes, client::GrokError>> + Unpin + Send + 'static,
{
    let state = GrokStreamState {
        upstream,
        decoder: SseDecoder::default(),
        reducer: translate::reducer::Reducer::default(),
        translator: StreamTranslator::new(message_id, model),
        provider_usage: OpenAiResponsesUsageTracker::default(),
        terminal: false,
        error_sent: false,
        monitor,
        req_id,
        bytes: 0,
        chunks: 0,
    };
    let stream = futures_util::stream::unfold(state, |mut state| async move {
        state
            .next_output()
            .await
            .map(|bytes| (Ok::<Bytes, Infallible>(Bytes::from(bytes)), state))
    });
    (
        [
            (http::header::CONTENT_TYPE, "text/event-stream"),
            (http::header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(stream),
    )
        .into_response()
}

struct GrokStreamState<S> {
    upstream: S,
    decoder: SseDecoder,
    reducer: translate::reducer::Reducer,
    translator: StreamTranslator,
    provider_usage: OpenAiResponsesUsageTracker,
    terminal: bool,
    error_sent: bool,
    monitor: Option<MonitorHandle>,
    req_id: String,
    bytes: u64,
    chunks: u64,
}

impl<S> GrokStreamState<S>
where
    S: Stream<Item = Result<Bytes, client::GrokError>> + Unpin,
{
    async fn next_output(&mut self) -> Option<Vec<u8>> {
        if self.terminal {
            return None;
        }
        if self.error_sent {
            self.terminal = true;
            return None;
        }
        loop {
            let chunk = match tokio::time::timeout(
                std::time::Duration::from_secs(15),
                self.upstream.next(),
            )
            .await
            {
                Err(_) => {
                    return Some(crate::anthropic::sse::encode_sse_event(
                        Some("ping"),
                        r#"{"type":"ping"}"#,
                    ));
                },
                Ok(Some(Ok(chunk))) => chunk,
                Ok(Some(Err(error))) => {
                    return Some(self.fail_at_with_details(
                        "transport",
                        "upstream_stream",
                        "api_error",
                        &error.message,
                    ));
                },
                Ok(None) => {
                    if self.decoder.finish().is_err() || !self.reducer.finished() {
                        return Some(self.fail_at("decoder", "incomplete_stream"));
                    }
                    self.terminal = true;
                    return None;
                },
            };
            self.bytes = self.bytes.saturating_add(chunk.len() as u64);
            self.chunks = self.chunks.saturating_add(1);
            if let Some(monitor) = self.monitor.as_ref() {
                monitor.stream_progress(&self.req_id, chunk.len() as u64, 1, None, None);
            }
            self.provider_usage.push(&chunk);
            if let Some(monitor) = self.monitor.as_ref()
                && let Some(details) = self.provider_usage.provider_usage_details()
            {
                monitor.provider_usage_details_updated(&self.req_id, details);
            }
            let events = match self.decoder.push(&chunk) {
                Ok(events) => events,
                Err(_) => return Some(self.fail_at("decoder", "malformed_sse")),
            };
            let mut out = Vec::new();
            for event in events {
                let value: serde_json::Value = match serde_json::from_str(&event.data) {
                    Ok(value) => value,
                    Err(_) => {
                        return Some(self.fail_at("json", "malformed_event"));
                    },
                };
                let reduced = match self.reducer.push(value) {
                    Ok(events) => events,
                    Err(error) => {
                        if let Some(details) =
                            error.downcast_ref::<translate::reducer::UpstreamStreamError>()
                        {
                            return Some(self.fail_at_with_details(
                                "reducer",
                                "upstream_failed",
                                &details.code,
                                &details.message,
                            ));
                        }
                        return Some(self.fail_at("reducer", "invalid_event"));
                    },
                };
                let usage = reduced.iter().find_map(|event| match event {
                    translate::reducer::ReducerEvent::Finish {
                        input_tokens,
                        cache_read_tokens,
                        output_tokens,
                        ..
                    } => Some((*input_tokens, *cache_read_tokens, *output_tokens)),
                    _ => None,
                });
                match self.translator.render(reduced) {
                    Ok(bytes) => out.extend(bytes),
                    Err(_) => return Some(self.fail_at("render", "invalid_event")),
                }
                if let Some((input_tokens, cache_read_tokens, output_tokens)) = usage
                    && let Some(monitor) = self.monitor.as_ref()
                {
                    monitor.usage_updated_with_cache(
                        &self.req_id,
                        Some(input_tokens),
                        Some(cache_read_tokens),
                        None,
                        Some(output_tokens),
                    );
                }
                if self.reducer.finished() {
                    self.terminal = true;
                    return if out.is_empty() { None } else { Some(out) };
                }
            }
            if !out.is_empty() {
                return Some(out);
            }
        }
    }

    fn fail_at(&mut self, stage: &str, kind: &str) -> Vec<u8> {
        self.fail_at_with_details(stage, kind, "api_error", "Grok stream is invalid")
    }

    fn fail_at_with_details(
        &mut self,
        stage: &str,
        kind: &str,
        error_code: &str,
        error_message: &str,
    ) -> Vec<u8> {
        self.error_sent = true;
        if let Some(monitor) = self.monitor.as_ref() {
            monitor.provider_attempt_failed(
                &self.req_id,
                Some(StatusCode::BAD_GATEWAY.as_u16()),
                error_message,
            );
        }
        let safe_error_message = client::sanitize_error_message(error_message);
        tracing::warn!(
            stage,
            kind,
            error_code,
            error_message = safe_error_message,
            bytes = self.bytes,
            chunks = self.chunks,
            "Grok stream failed"
        );
        translate::stream::stream_error_with_details(error_code, error_message)
    }
}

pub fn mapped_upstream_status(status: StatusCode) -> StatusCode {
    if status.is_client_error() { status } else { StatusCode::BAD_GATEWAY }
}

fn map_translation_error(error: anyhow::Error) -> Response {
    if let Some(details) = error.downcast_ref::<translate::reducer::UpstreamStreamError>() {
        return map_upstream_failure(&details.code, &details.message);
    }
    json_error(StatusCode::BAD_GATEWAY, "api_error", "Grok response is invalid")
}

fn map_upstream_failure(code: &str, message: &str) -> Response {
    let status = if is_context_window_overflow(message) || is_context_window_overflow(code) {
        StatusCode::PAYLOAD_TOO_LARGE
    } else {
        StatusCode::BAD_GATEWAY
    };
    let kind =
        if status == StatusCode::PAYLOAD_TOO_LARGE { "request_too_large" } else { "api_error" };
    json_error_with_upstream_details(
        status,
        kind,
        super::public_upstream_error_message(status, message),
        message,
    )
}

fn pool_error(error: ManagedAccountPoolError) -> client::GrokError {
    client::GrokError {
        status: StatusCode::from_u16(error.status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
        retry_after: error.retry_after_secs.map(|seconds| seconds.to_string()),
        should_retry: None,
        message: error.message,
    }
}

/// Classify failures that are safe to replay on a different managed account.
/// Invalid requests, context overflow, billing blocks, and global capacity
/// sheds stay terminal; no transport error is retried on the same account.
fn grok_error_uses_account_failover(error: &client::GrokError) -> bool {
    if error.should_retry == Some(false) {
        return false;
    }
    if error.status == StatusCode::UNAUTHORIZED {
        return true;
    }
    if is_context_window_overflow(&error.message)
        || crate::retry::is_billing_block(&error.message)
        || crate::retry::is_capacity_shed(&error.message)
    {
        return false;
    }
    error.status == StatusCode::TOO_MANY_REQUESTS
        || crate::retry::should_retry_upstream(error.status.as_u16(), &error.message)
}

fn map_error(error: client::GrokError) -> Response {
    let mut response = map_error_body(&error);
    if let Some(retry_after) = &error.retry_after
        && let Ok(value) = http::HeaderValue::from_str(retry_after)
    {
        response
            .headers_mut()
            .insert(http::header::RETRY_AFTER, value);
    }
    if let Some(retry) = error.should_retry {
        response.headers_mut().insert(
            "x-should-retry",
            http::HeaderValue::from_static(if retry { "true" } else { "false" }),
        );
    }
    response
}

fn map_error_body(error: &client::GrokError) -> Response {
    if error.status == StatusCode::PAYLOAD_TOO_LARGE || is_context_window_overflow(&error.message) {
        return json_error_with_upstream_details(
            StatusCode::PAYLOAD_TOO_LARGE,
            "request_too_large",
            super::public_upstream_error_message(StatusCode::PAYLOAD_TOO_LARGE, &error.message),
            error.message.as_str(),
        );
    }
    let status = mapped_upstream_status(error.status);
    let public = super::public_upstream_error_message(status, &error.message);
    let make = |status, kind| {
        json_error_with_upstream_details(status, kind, public, error.message.as_str())
    };
    match status {
        StatusCode::UNAUTHORIZED => make(status, "authentication_error"),
        StatusCode::TOO_MANY_REQUESTS => make(status, "rate_limit_error"),
        StatusCode::PAYMENT_REQUIRED | StatusCode::FORBIDDEN => make(status, "permission_error"),
        StatusCode::BAD_REQUEST => make(status, "invalid_request_error"),
        status if status.is_client_error() => make(status, "api_error"),
        _ => json_error_with_upstream_details(
            StatusCode::BAD_GATEWAY,
            "api_error",
            super::public_upstream_error_message(StatusCode::BAD_GATEWAY, &error.message),
            error.message.as_str(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    };

    use http_body_util::BodyExt;
    use tokio::sync::mpsc;

    use super::*;
    use crate::monitor::{EndpointKind, MonitorHandle};

    #[tokio::test]
    async fn raw_responses_preserve_json_and_sse_content_types_and_bytes() {
        for (content_type, payload) in [
            (
                "application/json",
                r#"{"id":"resp_1","status":"completed","output":[],"usage":{"input_tokens":9,"output_tokens":2}}"#,
            ),
            (
                "text/event-stream; charset=utf-8",
                "data: {\"type\":\"response.completed\",\"response\":{\"output\":[]}}\n\n",
            ),
        ] {
            let upstream = http::Response::builder()
                .status(StatusCode::OK)
                .header(http::header::CONTENT_TYPE, content_type)
                .header("x-request-id", "request_1")
                .body(payload)
                .unwrap();
            let response =
                passthrough_response(upstream.into(), None, "req_1".into(), "grok-4.6".into());
            assert_eq!(response.headers()[http::header::CONTENT_TYPE], content_type);
            assert_eq!(response.headers()["x-request-id"], "request_1");
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(bytes.as_ref(), payload.as_bytes());
        }
    }

    #[tokio::test]
    async fn raw_json_transport_failure_does_not_inject_sse_into_json() {
        let broken = futures_util::stream::iter([
            Ok(Bytes::from_static(b"{\"output\":")),
            Err(std::io::Error::other("broken transport")),
        ]);
        let upstream = http::Response::builder()
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(reqwest::Body::wrap_stream(broken))
            .unwrap();
        let response =
            passthrough_response(upstream.into(), None, "req_1".into(), "grok-4.6".into());
        assert!(response.into_body().collect().await.is_err());
    }

    struct ChannelStream(mpsc::Receiver<Result<Bytes, client::GrokError>>);

    impl Stream for ChannelStream {
        type Item = Result<Bytes, client::GrokError>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.0.poll_recv(cx)
        }
    }

    #[tokio::test]
    async fn streaming_usage_updates_completed_monitor_request() {
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        monitor.request_started("req_1", Some("session_1".into()), EndpointKind::Messages);
        monitor.provider_selected("req_1", "grok", "grok-4.5", None);

        let upstream = futures_util::stream::iter(vec![Ok(Bytes::from_static(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\ndata: {\"type\":\"response.output_text.done\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4},\"output_tokens\":3,\"output_tokens_details\":{\"reasoning_tokens\":2},\"server_side_tool_usage_details\":{\"web_search_calls\":1},\"cost_in_usd_ticks\":42}}}\n\n",
        ))]);
        let response = stream_body(
            upstream,
            "msg_1".into(),
            "grok-4.5".into(),
            Some(monitor.clone()),
            "req_1".into(),
        );
        let _ = response.into_body().collect().await.unwrap();
        monitor.request_completed("req_1", 200, None, None);
        let request = completions.try_recv().expect("completed request");
        assert_eq!(request.input_tokens, Some(8));
        assert_eq!(request.cache_read_tokens, Some(4));
        assert_eq!(request.output_tokens, Some(3));
        assert!(request.streamed_bytes > 0);
        assert!(request.stream_chunks > 0);
        let provider_usage = request
            .provider_usage_details
            .expect("raw provider usage details");
        assert_eq!(
            provider_usage["samples"][0]["usage"]["output_tokens_details"]["reasoning_tokens"],
            2
        );
        assert_eq!(
            provider_usage["samples"][0]["usage"]["server_side_tool_usage_details"]
                ["web_search_calls"],
            1
        );
        assert_eq!(provider_usage["samples"][0]["usage"]["cost_in_usd_ticks"], 42);
    }

    #[tokio::test]
    async fn downstream_event_arrives_before_upstream_completion() {
        let (tx, rx) = mpsc::channel(2);
        let response =
            stream_body(ChannelStream(rx), "msg_1".into(), "grok-4.5".into(), None, "req_1".into());
        let mut body = response.into_body();

        tx.send(Ok(Bytes::from_static(
            b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n",
        )))
        .await
        .unwrap();

        let first = tokio::time::timeout(Duration::from_millis(250), body.frame())
            .await
            .expect("downstream body waited for upstream completion")
            .expect("downstream body ended before its first event")
            .expect("downstream body frame failed")
            .into_data()
            .expect("first downstream frame was not data");
        let first = String::from_utf8(first.to_vec()).unwrap();
        assert!(first.contains("event: message_start"));
        assert!(first.contains("first"));

        tx.send(Ok(Bytes::from_static(
            b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{}}}\n\n",
        )))
        .await
        .unwrap();
        let terminal = tokio::time::timeout(Duration::from_millis(250), body.frame())
            .await
            .expect("downstream completion timed out")
            .expect("downstream completion was missing")
            .expect("downstream completion frame failed")
            .into_data()
            .expect("downstream completion frame was not data");
        assert!(
            String::from_utf8(terminal.to_vec())
                .unwrap()
                .contains("event: message_stop")
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(250), body.frame())
                .await
                .expect("downstream EOF waited for upstream EOF")
                .is_none()
        );
    }

    #[tokio::test]
    async fn streaming_failed_event_hides_upstream_error_details() {
        let response = stream_body(
            futures_util::stream::iter(vec![Ok(Bytes::from_static(
                b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"prompt is too long for the context window\"}}}\n\n",
            ))]),
            "msg_1".into(),
            "grok-4.6".into(),
            None,
            "req_1".into(),
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains("request_too_large"), "{body}");
        assert!(!body.contains("context_length_exceeded"), "{body}");
        assert!(body.contains("The request is too large for the selected model."), "{body}");
        assert!(!body.contains("prompt is too long for the context window"), "{body}");
    }

    #[tokio::test]
    async fn context_overflow_maps_to_request_too_large() {
        let response = map_error(client::GrokError {
            status: StatusCode::BAD_REQUEST,
            retry_after: None,
            should_retry: None,
            message: "prompt is too long for the context window".into(),
        });
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            response
                .extensions()
                .get::<llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails>()
                .map(|details| details.message.as_str()),
            Some("prompt is too long for the context window")
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["type"], "request_too_large");
        assert_eq!(body["error"]["message"], "The request is too large for the selected model.");

        let response = map_error(client::GrokError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            retry_after: None,
            should_retry: None,
            message: "payload too large".into(),
        });
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["type"], "request_too_large");
    }

    #[test]
    fn retryable_grok_failures_switch_accounts() {
        for (status, message) in [
            (StatusCode::UNAUTHORIZED, "expired bearer"),
            (StatusCode::TOO_MANY_REQUESTS, "account quota exhausted"),
            (StatusCode::BAD_GATEWAY, "upstream transport failed"),
            (StatusCode::SERVICE_UNAVAILABLE, "upstream unavailable"),
        ] {
            assert!(
                grok_error_uses_account_failover(&client::GrokError {
                    status,
                    retry_after: None,
                    should_retry: None,
                    message: message.into(),
                }),
                "{status} {message}"
            );
        }

        for (status, message) in [
            (StatusCode::BAD_REQUEST, "invalid request"),
            (StatusCode::PAYLOAD_TOO_LARGE, "context window exceeded"),
            (StatusCode::TOO_MANY_REQUESTS, "unpaid invoice"),
            (StatusCode::TOO_MANY_REQUESTS, "high load; switch to another model"),
        ] {
            assert!(
                !grok_error_uses_account_failover(&client::GrokError {
                    status,
                    retry_after: None,
                    should_retry: None,
                    message: message.into(),
                }),
                "{status} {message}"
            );
        }
    }
}
