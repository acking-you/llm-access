//! Same-model, key-authorized transport failover shared by both HTTP protocols.
//!
//! Each transport is visited once. An HTTP rejection or an explicit pre-output
//! SSE rejection can move to the other adapter. Only empty lifecycle frames
//! remain speculative; thinking, text, or tools permanently commit the node.
//! Heartbeat comments keep the downstream alive without leaking response ids.

use std::{sync::Arc, time::Duration};

use axum::{
    body::Body,
    http::{HeaderMap, StatusCode},
    response::Response,
};
use bytes::Bytes;
use http_body_util::BodyExt;
use llm_access_support::sse::{SseDecoder, SseEvent};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::{
    anthropic::{json_error, schema::MessagesRequest},
    provider::{Provider, RequestContext},
};

const MAX_PRELUDE_BYTES: usize = 1024 * 1024;
const HEARTBEAT: Duration = Duration::from_secs(10);
mod account_models;
mod account_stream;
static ACCOUNT_ROUTE_SEQUENCE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[derive(Clone)]
pub(super) enum ProviderRequest {
    Messages(MessagesRequest),
    Responses { body: Value, headers: HeaderMap },
}

impl ProviderRequest {
    fn with_model(mut self, model: &str) -> Self {
        match &mut self {
            Self::Messages(body) => body.model = Some(model.to_owned()),
            Self::Responses {
                body, ..
            } => body["model"] = json!(model),
        }
        self
    }
    fn portable(&self) -> bool {
        let value = match self {
            Self::Messages(body) => serde_json::to_value(body).expect("Messages JSON"),
            Self::Responses {
                body, ..
            } => body.clone(),
        };
        if value
            .get("previous_response_id")
            .is_some_and(|id| !id.is_null() && id.as_str() != Some(""))
        {
            return false;
        }
        let mut calls = std::collections::BTreeSet::new();
        let mut results = Vec::new();
        let mut inspect = |item: &Value| match item["type"].as_str() {
            Some("function_call" | "custom_tool_call") => {
                if let Some(id) = item["call_id"].as_str() {
                    calls.insert(id.to_string());
                }
            },
            Some("tool_use" | "server_tool_use") => {
                if let Some(id) = item["id"].as_str() {
                    calls.insert(id.to_string());
                }
            },
            Some("function_call_output" | "custom_tool_call_output") => {
                if let Some(id) = item["call_id"].as_str() {
                    results.push(id.to_string());
                }
            },
            Some("tool_result") => {
                if let Some(id) = item["tool_use_id"].as_str() {
                    results.push(id.to_string());
                }
            },
            _ => {},
        };
        for item in value["input"].as_array().into_iter().flatten() {
            // Ordinary encrypted continuations stay on their original adapter.
            // Authorized moderation fallback has already applied PlaintextOnly.
            if item
                .get("encrypted_content")
                .is_some_and(|value| !value.is_null())
            {
                return false;
            }
            inspect(item);
        }
        for message in value["messages"].as_array().into_iter().flatten() {
            for block in message["content"].as_array().into_iter().flatten() {
                inspect(block);
            }
        }
        results.iter().all(|id| calls.contains(id))
    }

    async fn call(self, provider: &dyn Provider, model: &str, ctx: RequestContext) -> Response {
        match self {
            Self::Messages(mut body) => {
                if ctx
                    .managed_context
                    .as_ref()
                    .is_some_and(|managed| managed.request_metadata.moderation_fallback.is_some())
                {
                    let omitted = match crate::anthropic::history::prepare_fallback_history(
                        &mut body,
                        provider.native_reasoning_prefixes(),
                    ) {
                        Ok(omitted) => omitted,
                        Err(error) => {
                            return crate::anthropic::json_error(
                                StatusCode::BAD_REQUEST,
                                "invalid_request_error",
                                error.to_string(),
                            );
                        },
                    };
                    if let Some(monitor) = &ctx.monitor {
                        monitor.provider_request_adapted(
                            &ctx.req_id,
                            "messages_history",
                            json!({
                                "omitted_encrypted_parts":omitted,
                            }),
                        );
                    }
                }
                provider.handle_messages(body, ctx).await
            },
            Self::Responses {
                body,
                headers,
            } => {
                provider
                    .handle_responses(body, model.to_string(), ctx, headers)
                    .await
            },
        }
    }

    fn error_event(&self, status: u16, message: &str) -> Bytes {
        let kind = crate::error_policy::anthropic_error_kind(status);
        let (event, data) = match self {
            Self::Messages(_) => {
                ("error", json!({"type":"error", "error":{"type":kind,"message":message}}))
            },
            Self::Responses {
                ..
            } => (
                "error",
                json!({"type":"error", "code":crate::error_policy::ErrorPolicy::default().responses_code(Some(kind),message),"message":message}),
            ),
        };
        Bytes::from(format!("event: {event}\ndata: {data}\n\n"))
    }
}

struct Dispatch {
    account_models: Option<account_models::Plan>,
    active: Arc<dyn Provider>,
    error_policy: crate::error_policy::ErrorPolicy,
    fallback: std::collections::VecDeque<crate::registry::FallbackRoute>,
    model: String,
    context: RequestContext,
    request: ProviderRequest,
    recovery_target: Option<RecoveryTarget>,
}

/// Tracks the transport that actually produced output, including a switch
/// occurring after HTTP headers. Tool correction must stay on that transport.
#[derive(Clone)]
pub(crate) struct RecoveryTarget(Arc<Mutex<RecoverySelection>>);

#[derive(Clone)]
pub(crate) struct RecoverySelection {
    pub(crate) provider: Arc<dyn Provider>,
    pub(crate) model: String,
    pub(crate) context: RequestContext,
}

impl RecoveryTarget {
    pub(crate) fn snapshot(&self) -> RecoverySelection {
        self.0.lock().clone()
    }
}

impl Dispatch {
    fn exhaust_account_errors(&self) -> bool {
        self.account_models.is_some()
            || self
                .context
                .managed_context
                .as_ref()
                .is_some_and(|managed| managed.request_metadata.moderation_fallback.is_some())
    }

    fn commit(&self) {
        if let Some(monitor) = &self.context.monitor {
            monitor.commit_transport(&self.context.req_id);
        }
    }

    fn switch(&mut self, status: u16, message: &str) -> Option<Arc<dyn Provider>> {
        // A 499 is produced after the downstream has gone away. Replaying the
        // request on another account/model can create a second upstream run
        // that the caller will never observe, and may duplicate side effects.
        // Treat the disconnect as terminal for every dispatch plan.
        if status == 499 || client_disconnect(message) {
            return None;
        }
        let classified_status = self.error_policy.classify(status, message);
        let retry_account = self
            .active
            .account_retryable_error(classified_status, message)
            && (self.exhaust_account_errors() || replay_safe(message));
        if let Some(plan) = &mut self.account_models {
            if !(400..600).contains(&status) {
                return None;
            }
            if !retry_account {
                plan.skip_model(&self.model, classified_status, &self.context);
            }
            let next = plan.select_next(&self.context)?;
            if let Some(monitor) = &self.context.monitor {
                monitor.transport_failover(
                    &self.context.req_id,
                    self.active.name(),
                    status,
                    message,
                );
                monitor.account_selected(
                    &self.context.req_id,
                    &next.0.current_selection()?.credential.account_name,
                );
                monitor.fallback_model_selected(&self.context.req_id, &next.1);
            }
            self.context.managed_context = Some(next.0);
            self.model = next.1;
            return Some(Arc::clone(&self.active));
        }
        if !(self.exhaust_account_errors() && (400..600).contains(&status))
            && !retryable(self.error_policy.classify(status, message), message)
        {
            return None;
        }
        let managed = self.context.managed_context.as_ref()?;
        if retry_account && let Some(next) = managed.next_account() {
            self.context.managed_context = Some(next);
            if let Some(monitor) = &self.context.monitor {
                monitor.transport_failover(
                    &self.context.req_id,
                    self.active.name(),
                    status,
                    message,
                );
            }
            return Some(Arc::clone(&self.active));
        }
        if !retry_account && let Some(monitor) = &self.context.monitor {
            monitor.account_route_decision(
                &self.context.req_id,
                json!({
                    "reason":"non_retryable_account_error", "retry_scope":"next_layer",
                    "model":self.model, "status_code":status, "classified_status":classified_status,
                }),
            );
        }
        let fallback = self.fallback.pop_front()?;
        let next_model = fallback.model;
        let fallback = fallback.provider;
        self.context.managed_context = Some(managed.next_transport(&next_model));
        if let Some(monitor) = &self.context.monitor {
            monitor.transport_failover(&self.context.req_id, fallback.name(), status, message);
            monitor.fallback_model_selected(&self.context.req_id, &next_model);
        }
        self.model = next_model;
        self.context.provider = fallback.name().to_string();
        self.error_policy = fallback.error_policy();
        self.active = Arc::clone(&fallback);
        Some(fallback)
    }

    async fn call(&self, provider: Arc<dyn Provider>) -> Response {
        if let Some(target) = &self.recovery_target {
            *target.0.lock() = RecoverySelection {
                provider: Arc::clone(&provider),
                model: self.model.clone(),
                context: self.context.clone(),
            };
        }
        self.request
            .clone()
            .with_model(&self.model)
            .call(provider.as_ref(), &self.model, self.context.clone())
            .await
    }
}

/// Only explicit pre-output rejections are replayed. Neither a disconnected
/// stream nor an ambiguous/active operation is proof that execution stopped.
fn retryable(status: u16, message: &str) -> bool {
    crate::error_policy::account_retryable_status(status) && replay_safe(message)
}

fn client_disconnect(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("client response stream disconnected")
        || lower.contains("downstream disconnected")
        || lower.contains("client disconnected")
}

fn replay_safe(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    !lower.contains("already active for this session")
        && !lower.contains("upstream response stream failed")
        && !lower.contains("stream ended without")
        && !lower.contains("stream is invalid")
        && !lower.contains("upstream stream failed")
}

pub(super) async fn dispatch(
    provider: Arc<dyn Provider>,
    fallback: Vec<crate::registry::FallbackRoute>,
    model: String,
    context: RequestContext,
    request: ProviderRequest,
) -> Response {
    dispatch_inner(provider, fallback, model, context, request, None).await
}

pub(super) async fn dispatch_with_recovery(
    provider: Arc<dyn Provider>,
    fallback: Vec<crate::registry::FallbackRoute>,
    model: String,
    context: RequestContext,
    request: ProviderRequest,
) -> Response {
    let target = RecoveryTarget(Arc::new(Mutex::new(RecoverySelection {
        provider: Arc::clone(&provider),
        model: model.clone(),
        context: context.clone(),
    })));
    let mut response =
        dispatch_inner(provider, fallback, model, context, request, Some(target.clone())).await;
    response.extensions_mut().insert(target);
    response
}

async fn dispatch_inner(
    provider: Arc<dyn Provider>,
    fallback: Vec<crate::registry::FallbackRoute>,
    model: String,
    context: RequestContext,
    request: ProviderRequest,
    recovery_target: Option<RecoveryTarget>,
) -> Response {
    // Preserve ordinary single-transport timing, errors and streaming.
    let exhaust_accounts = context.managed_context.is_some();
    if (fallback.is_empty() && !exhaust_accounts)
        || (!request.portable() && provider.name() != "antigravity")
    {
        return request.call(provider.as_ref(), &model, context).await;
    }
    if let Some(monitor) = &context.monitor {
        monitor.defer_transport_failure(&context.req_id);
    }
    let mut state = Dispatch {
        account_models: if provider.name() == "antigravity" {
            context.managed_context.as_ref().map(|managed| {
                account_models::Plan::new(
                    managed,
                    &model,
                    crate::provider::session_route_rotation(
                        context.session_id.as_deref(),
                        ACCOUNT_ROUTE_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                    ),
                )
            })
        } else {
            None
        },
        active: Arc::clone(&provider),
        error_policy: provider.error_policy(),
        fallback: fallback.into(),
        model,
        context,
        request,
        recovery_target,
    };
    if let Some(plan) = &mut state.account_models {
        match plan.select_next(&state.context) {
            Some((context, model)) => {
                if let Some(monitor) = &state.context.monitor {
                    if let Some(selected) = context.current_selection() {
                        monitor.account_selected(
                            &state.context.req_id,
                            &selected.credential.account_name,
                        );
                    }
                    monitor.model_resolved(&state.context.req_id, &model);
                }
                state.context.managed_context = Some(context);
                state.model = model;
            },
            None => {
                let (status, message) = plan.last_rejection.clone().unwrap_or((
                    503,
                    "No Antigravity account has an available model allowance".to_owned(),
                ));
                state.commit();
                return json_error(
                    StatusCode::from_u16(status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                    "overloaded_error",
                    message,
                );
            },
        }
    }
    let mut response = state.call(provider).await;
    while !response.status().is_success() {
        if retry_vetoed(&response) {
            break;
        }
        let (rebuilt, status, message) = inspect_error(response).await;
        let Some(next) = state.switch(status, &message) else {
            response = rebuilt;
            break;
        };
        response = state.call(next).await;
    }
    if !is_sse(&response) || !response.status().is_success() {
        state.commit();
        return response;
    }
    let (mut parts, body) = response.into_parts();
    // A second transport has its own request id/rate limits. Never publish
    // first-attempt provider headers as if they described the final account.
    parts.headers = parts
        .headers
        .iter()
        .filter(|(name, _)| {
            matches!(
                name.as_str(),
                "content-type" | "cache-control" | "access-control-allow-origin"
            )
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(1);
    tokio::spawn(async move {
        tokio::select! {
            _ = tx.closed() => {},
            _ = async {
                if state.exhaust_account_errors() {
                    account_stream::pump(&tx, body, state).await;
                } else {
                    pump(&tx, body, state).await;
                }
            } => {},
        }
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    });
    Response::from_parts(parts, Body::from_stream(stream))
}

fn is_sse(response: &Response) -> bool {
    response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/event-stream"))
}

async fn inspect_error(response: Response) -> (Response, u16, String) {
    let status = response.status();
    let (parts, body) = response.into_parts();
    let upstream_message = parts
        .extensions
        .get::<crate::anthropic::error::UpstreamErrorDetails>()
        .map(|details| details.message.clone());
    match axum::body::to_bytes(body, MAX_PRELUDE_BYTES).await {
        Ok(bytes) => {
            let message = upstream_message.unwrap_or_else(|| {
                serde_json::from_slice::<Value>(&bytes)
                    .ok()
                    .and_then(|value| {
                        value
                            .pointer("/error/message")
                            .or_else(|| value.get("message"))
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned())
            });
            (Response::from_parts(parts, Body::from(bytes)), status.as_u16(), message)
        },
        Err(_) => (
            json_error(
                StatusCode::BAD_GATEWAY,
                "api_error",
                "upstream error body could not be read",
            ),
            409,
            "upstream error body could not be read".into(),
        ),
    }
}

fn retry_vetoed(response: &Response) -> bool {
    response
        .headers()
        .get("x-should-retry")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("false"))
}

/// Whether a speculative SSE event can still be discarded for a provider
/// switch.
pub enum SsePreludeDecision {
    Prelude,
    Commit,
    Failure(u16, String),
}

/// Classify an event before any thinking, response text, or tool call is
/// forwarded.
pub fn classify_sse_prelude(
    event: &SseEvent,
    policy: crate::error_policy::ErrorPolicy,
) -> SsePreludeDecision {
    classify_sse_attempt(event, policy, false)
}

/// Classify failures and the first output that prevents replay. Callers must
/// bound empty lifecycle frames; reasoning and tools are never speculative.
pub fn classify_sse_attempt(
    event: &SseEvent,
    policy: crate::error_policy::ErrorPolicy,
    buffer_text: bool,
) -> SsePreludeDecision {
    if event.data.trim().is_empty() {
        return SsePreludeDecision::Prelude;
    }
    let Ok(value) = serde_json::from_str::<Value>(&event.data) else {
        return SsePreludeDecision::Commit;
    };
    classify_sse_json(&value, event.event.as_deref(), policy, buffer_text)
}

/// Classify an already decoded/generated payload without serializing it again.
pub fn classify_sse_json(
    value: &Value,
    event: Option<&str>,
    policy: crate::error_policy::ErrorPolicy,
    buffer_text: bool,
) -> SsePreludeDecision {
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .or(event)
        .unwrap_or("");
    if matches!(kind, "error" | "response.failed")
        || value.get("error").is_some_and(|error| !error.is_null())
    {
        let error = value
            .pointer("/response/error")
            .or_else(|| value.get("error"))
            .unwrap_or(value);
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("upstream rejected the request");
        let code = error
            .get("code")
            .filter(|code| code.as_str().is_some_and(|code| !code.is_empty()))
            .or_else(|| error.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let status = match code {
            "rate_limit_error" | "rate_limit" | "rate_limit_exceeded" => 429,
            "authentication_error" | "invalid_api_key" => 401,
            "permission_error" | "permission_denied" => 403,
            "invalid_request_error" | "invalid_request" | "context_length_exceeded" => 400,
            "overloaded_error" => 503,
            "stream_token_idle_timeout" => 504,
            "api_error" | "server_error" => 502,
            // Kiro's translated Runtime failures carry api_error plus a
            // more specific code. Keep their gateway status instead of
            // turning a known upstream failure into an unknown 409.
            "model_temporarily_unavailable"
            | "upstream_model_stream_error"
            | "upstream_model_timeout"
            | "upstream_model_not_ready"
            | "upstream_quota_exceeded"
            | "upstream_throttled"
            | "upstream_service_unavailable"
            | "upstream_internal_error" => 502,
            _ => 409, // Unknown failure semantics must not create a new Run.
        };
        return SsePreludeDecision::Failure(policy.classify(status, message), message.to_string());
    }
    // An empty role delta is speculative; reasoning is already visible output.
    if let Some(choices) = value.get("choices").and_then(Value::as_array) {
        return if choices.iter().all(|choice| {
            let delta = &choice["delta"];
            delta.is_object()
                && ["reasoning_content", "reasoning", "reasoning_details"]
                    .iter()
                    .all(|field| empty_content(&delta[field]))
                && choice.get("finish_reason").is_none_or(Value::is_null)
                && (buffer_text
                    || delta
                        .get("content")
                        .is_none_or(|content| content.is_null() || content.as_str() == Some("")))
                && delta.get("tool_calls").is_none_or(|calls| {
                    calls.is_null() || calls.as_array().is_some_and(Vec::is_empty)
                })
                && delta.get("function_call").is_none_or(Value::is_null)
        }) {
            SsePreludeDecision::Prelude
        } else {
            SsePreludeDecision::Commit
        };
    }
    let prelude = match kind {
        // Reached only while deciding a speculative prelude: any earlier
        // thinking/text/tool output has already committed the attempt permanently.
        "ping" | "content_block_stop" => true,
        "message_start" => value
            .pointer("/message/content")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty),
        "response.created" | "response.in_progress" => value
            .pointer("/response/output")
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty),
        "content_block_start" => {
            let block = &value["content_block"];
            (block["type"] == "thinking" && empty_content(&block["thinking"]))
                || (block["type"] == "text" && (buffer_text || block["text"].as_str() == Some("")))
        },
        "content_block_delta" => {
            (value["delta"]["type"] == "thinking_delta"
                && empty_content(&value["delta"]["thinking"]))
                || (value["delta"]["type"] == "signature_delta"
                    && empty_content(&value["delta"]["signature"]))
                || (value["delta"]["type"] == "text_delta"
                    && (buffer_text || value["delta"]["text"].as_str().is_none_or(str::is_empty)))
        },
        "response.output_item.added" => {
            (value["item"]["type"] == "reasoning"
                && empty_content(&value["item"]["summary"])
                && empty_content(&value["item"]["encrypted_content"]))
                || (value["item"]["type"] == "message"
                    && (value["item"]["content"]
                        .as_array()
                        .is_some_and(Vec::is_empty)
                        || (buffer_text && text_only_content(&value["item"]["content"]))))
        },
        "response.output_item.done" => {
            (value["item"]["type"] == "reasoning"
                && empty_content(&value["item"]["summary"])
                && empty_content(&value["item"]["encrypted_content"]))
                || (buffer_text
                    && value["item"]["type"] == "message"
                    && text_only_content(&value["item"]["content"]))
        },
        "response.content_part.added" => {
            value["part"]["type"] == "output_text"
                && (buffer_text || value["part"]["text"].as_str() == Some(""))
        },
        "message_delta" => true,
        "response.output_text.delta" => {
            buffer_text || value["delta"].as_str().is_none_or(str::is_empty)
        },
        "response.output_text.done" => {
            buffer_text || value["text"].as_str().is_none_or(str::is_empty)
        },
        "response.content_part.done" => buffer_text && value["part"]["type"] == "output_text",
        _ if kind.starts_with("response.reasoning") => {
            empty_content(&value["delta"])
                && empty_content(&value["text"])
                && empty_content(&value["part"]["text"])
        },
        _ => false,
    };
    if prelude { SsePreludeDecision::Prelude } else { SsePreludeDecision::Commit }
}

fn empty_content(value: &Value) -> bool {
    value.is_null()
        || value.as_str().is_some_and(str::is_empty)
        || value.as_array().is_some_and(Vec::is_empty)
}

fn text_only_content(content: &Value) -> bool {
    content
        .as_array()
        .is_some_and(|items| items.iter().all(|item| item["type"] == "output_text"))
}

async fn pump(
    tx: &mpsc::Sender<Result<Bytes, std::io::Error>>,
    mut body: Body,
    mut state: Dispatch,
) {
    let mut decoder = SseDecoder::new(MAX_PRELUDE_BYTES);
    let mut prelude = Vec::new();
    let mut committed = false;
    let mut heartbeat =
        tokio::time::interval_at(tokio::time::Instant::now() + HEARTBEAT, HEARTBEAT);
    loop {
        let frame = tokio::select! {
            frame = body.frame() => frame,
            _ = heartbeat.tick() => {
                // A transport chunk can end inside an SSE JSON string or
                // escape. Inserting a comment there corrupts the event. The
                // speculative prelude is buffered; after committing, emit
                // heartbeats only between complete upstream frames.
                if (!committed || decoder.finish().is_ok())
                    && tx.send(Ok(Bytes::from_static(b": keepalive\n\n"))).await.is_err() { return; }
                continue;
            },
        };
        let chunk = match frame {
            Some(Ok(frame)) => match frame.into_data() {
                Ok(chunk) => chunk,
                Err(_) => continue,
            },
            Some(Err(error)) => {
                state.commit();
                let _ = tx.send(Err(std::io::Error::other(error))).await;
                return;
            },
            None => {
                if !committed {
                    let message = "upstream stream ended without a committed response";
                    if let Some(monitor) = &state.context.monitor {
                        monitor.provider_attempt_failed(&state.context.req_id, Some(502), message);
                    }
                    prelude.extend_from_slice(&state.request.error_event(502, message));
                }
                state.commit();
                if !prelude.is_empty() {
                    let _ = tx.send(Ok(Bytes::from(prelude))).await;
                }
                return;
            },
        };
        if committed {
            if let Ok(events) = decoder.push(&chunk) {
                for event in events {
                    if let SsePreludeDecision::Failure(status, message) =
                        classify_sse_prelude(&event, state.error_policy)
                        && let Some(monitor) = &state.context.monitor
                    {
                        monitor.provider_attempt_failed(
                            &state.context.req_id,
                            Some(status),
                            message,
                        );
                    }
                }
            }
            if tx.send(Ok(chunk)).await.is_err() {
                return;
            }
            continue;
        }
        prelude.extend_from_slice(&chunk);
        let mut failure = None;
        match decoder.push(&chunk) {
            Ok(events) => {
                for event in events {
                    match classify_sse_attempt(&event, state.error_policy, false) {
                        SsePreludeDecision::Prelude => {},
                        SsePreludeDecision::Commit => {
                            if let Some(monitor) = &state.context.monitor
                                && let Ok(value) = serde_json::from_str::<Value>(&event.data)
                                && !matches!(
                                    value["type"].as_str(),
                                    Some(
                                        "response.completed"
                                            | "response.incomplete"
                                            | "message_stop"
                                    )
                                )
                            {
                                monitor.first_visible_output(&state.context.req_id);
                            }
                            committed = true;
                        },
                        SsePreludeDecision::Failure(status, message) => {
                            failure = Some((status, message));
                            break;
                        },
                    }
                }
            },
            Err(error) => {
                failure = Some((502, format!("Invalid upstream pre-output SSE: {error}")))
            },
        }
        if !committed && prelude.len() >= MAX_PRELUDE_BYTES {
            failure = Some((502, "Upstream pre-output buffer limit exceeded".to_owned()));
        }
        if let Some((status, message)) = failure {
            if !committed && let Some(mut next) = state.switch(status, &message) {
                // Drop the failed stream before acquiring any replacement account.
                drop(body);
                prelude.clear();
                decoder = SseDecoder::new(MAX_PRELUDE_BYTES);
                loop {
                    let response = {
                        let call = state.call(next);
                        tokio::pin!(call);
                        loop {
                            tokio::select! {
                                response = &mut call => break response,
                                _ = heartbeat.tick() => {
                                    if tx.send(Ok(Bytes::from_static(b": keepalive\n\n"))).await.is_err() { return; }
                                },
                            }
                        }
                    };
                    if response.status().is_success() && is_sse(&response) {
                        body = response.into_body();
                        break;
                    }
                    let vetoed = retry_vetoed(&response);
                    let (_, status, message) = inspect_error(response).await;
                    if !vetoed && let Some(retry) = state.switch(status, &message) {
                        next = retry;
                        continue;
                    }
                    if let Some(monitor) = &state.context.monitor {
                        monitor.provider_attempt_failed(
                            &state.context.req_id,
                            Some(status),
                            &message,
                        );
                    }
                    state.commit();
                    let _ = tx
                        .send(Ok(state.request.error_event(status, &message)))
                        .await;
                    return;
                }
                continue;
            }
            if !committed {
                prelude.clear();
                prelude.extend_from_slice(&state.request.error_event(status, &message));
            }
            if let Some(monitor) = &state.context.monitor {
                monitor.provider_attempt_failed(&state.context.req_id, Some(status), message);
            }
            committed = true;
        }
        if committed {
            committed = true;
            state.fallback.clear();
            state.commit();
            if tx
                .send(Ok(Bytes::from(std::mem::take(&mut prelude))))
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests;
