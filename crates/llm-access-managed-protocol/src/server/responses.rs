//! OpenAI Responses endpoint and Anthropic response adaptation.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    Json,
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    AppState,
    http::{
        RequestContextParts, claude_code_headers_from, header_text, read_json_request,
        request_context,
    },
    models::resolve_model_route,
    session::{
        resolve_responses_session_id, responses_session_id_from_body, scope_managed_session_id,
    },
    telemetry::{
        FailedResponseLogContext, RequestMonitorGuard, finish_provider_response, provider_selected,
        start_request_monitor,
    },
};
use crate::{anthropic::json_error, logging::create_logger, monitor::EndpointKind};

pub(super) async fn handler_responses(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
) -> Response {
    dispatch_responses(state, req, false).await
}

/// Providers without OpenAI-owned checkpoints compact through the existing
/// portable-summary operation. Only successful, complete summaries become
/// replayable checkpoints; tools and ordinary generation controls are disabled.
pub(super) async fn handler_compact(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
) -> Response {
    let (mut parts, body) = req.into_parts();
    let prepared = if let Some(prepared) = parts
        .extensions
        .remove::<crate::provider::PreparedJsonRequest>()
    {
        prepared
    } else {
        let mut request = Request::new(body);
        *request.headers_mut() = parts.headers.clone();
        match read_json_request(request).await {
            Ok(prepared) => prepared,
            Err(response) => return *response,
        }
    };
    let mut value = prepared.value;
    if let Err(message) = llm_access_support::provider_replay::validate_portable_history(&value) {
        return json_error(StatusCode::BAD_REQUEST, "invalid_request_error", message);
    }
    let Some(root) = value.as_object_mut() else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "compact request must be an object",
        );
    };
    if let Some(Value::String(text)) = root.get("input") {
        let text = text.clone();
        root.insert("input".into(), json!([{"role":"user","content":text}]));
    }
    let Some(input) = root.get_mut("input").and_then(Value::as_array_mut) else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "compact input must be text or an array",
        );
    };
    input.push(json!({"type":"compaction_trigger"}));
    root.insert("stream".into(), json!(false));
    root.insert("store".into(), json!(false));
    parts
        .extensions
        .insert(crate::provider::PreparedJsonRequest {
            bytes: bytes::Bytes::from(serde_json::to_vec(&value).expect("JSON value")),
            value,
        });
    dispatch_responses(state, Request::from_parts(parts, Body::empty()), true).await
}

async fn compact_response(response: Response) -> Response {
    if !response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let result = async {
        let bytes = axum::body::to_bytes(body, 8 * 1024 * 1024).await?;
        let mut value: Value = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(value["status"] == "completed", "compaction did not complete");
        value["object"] = json!("response.compaction");
        value
            .as_object_mut()
            .expect("completed response")
            .remove("status");
        Ok::<_, anyhow::Error>(serde_json::to_vec(&value)?)
    }
    .await;
    match result {
        Ok(bytes) => {
            parts.headers.remove(http::header::CONTENT_LENGTH);
            Response::from_parts(parts, Body::from(bytes))
        },
        Err(error) => json_error(
            StatusCode::BAD_GATEWAY,
            "api_error",
            format!("portable compaction failed: {error}"),
        ),
    }
}

async fn dispatch_responses(state: Arc<AppState>, req: Request<Body>, compact: bool) -> Response {
    let started_at = Instant::now();
    let log = create_logger("server");
    let req_id = Uuid::new_v4().to_string();
    let headers = req.headers().clone();
    let managed_context = req
        .extensions()
        .get::<crate::provider::ManagedRequestContext>()
        .cloned();
    let prepared_json = match read_json_request(req).await {
        Ok(prepared) => prepared,
        Err(response) => return *response,
    };
    drop(prepared_json.bytes);
    let value = prepared_json.value;
    if !value.is_object() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "request body must be a JSON object",
        );
    }
    if value
        .get("model")
        .is_some_and(|model| !model.is_null() && !model.is_string())
    {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "model must be a string",
        );
    }
    let converted = crate::openai::responses_to_messages(&value);
    let resolved_session = resolve_responses_session_id(&headers, &value, converted.as_ref().ok());
    drop(converted);
    // Read effort independently of tool lowering: namespace/custom requests
    // cannot be converted until ResponsesCompatibility has prepared them.
    let effort = value
        .pointer("/reasoning/effort")
        .and_then(Value::as_str)
        .map(str::to_string);
    let managed_context = managed_context.map(|managed| {
        managed
            .with_registry(Arc::clone(&state.registry))
            .with_model(
                crate::openai::responses_model(&value)
                    .as_deref()
                    .unwrap_or_default(),
                effort,
            )
    });
    let usage_id = managed_context
        .as_ref()
        .and_then(|context| context.request_metadata.usage_event_id.as_deref())
        .unwrap_or(&req_id)
        .to_owned();
    if resolved_session.fallback {
        log.info(
            "session_id_fallback",
            Some(serde_json::Map::from_iter([
                ("reqId".to_string(), json!(&req_id)),
                ("sessionId".to_string(), json!(&resolved_session.session_id)),
                ("reason".to_string(), json!("missing X-Claude-Code-Session-Id")),
                (
                    "hasPromptCacheKey".to_string(),
                    json!(responses_session_id_from_body(&value).is_some()),
                ),
            ])),
        );
    }
    let session_id = Some(scope_managed_session_id(
        resolved_session.session_id,
        managed_context
            .as_ref()
            .map(|context| context.route.key_id.as_str()),
    ));
    start_request_monitor(
        state.monitor.as_ref(),
        &req_id,
        session_id.clone(),
        EndpointKind::Responses,
        managed_context.as_ref(),
    );
    let mut request_guard = RequestMonitorGuard::new(state.monitor.clone(), req_id.clone());
    let route = match resolve_model_route(
        state.registry.as_ref(),
        crate::openai::responses_model(&value).as_deref(),
        managed_context.as_ref(),
        session_id.as_deref().unwrap_or_default(),
    ) {
        Ok(route) => route,
        Err(error) => {
            request_guard.failed(error.response.status(), error.monitor_message);
            return *error.response;
        },
    };
    let normalized_model = route.model;
    let provider = route.provider;
    log.info(
        "request",
        Some(serde_json::Map::from_iter([
            ("reqId".to_string(), json!(&req_id)),
            ("clientRequestId".to_string(), json!(header_text(&headers, "x-grok-req-id"))),
            ("grokConversationId".to_string(), json!(header_text(&headers, "x-grok-conv-id"))),
            ("method".to_string(), json!("POST")),
            ("path".to_string(), json!("/v1/responses")),
            ("query".to_string(), json!({})),
        ])),
    );
    if let Some(client_type) = state
        .registry
        .client_type(provider.name(), &normalized_model)
    {
        if let Some(monitor) = state.monitor.as_ref() {
            monitor.client_type_resolved(&req_id, client_type);
        }
    }
    provider_selected(state.monitor.as_ref(), &req_id, provider.name(), &normalized_model, None);
    let mut normalized = value;
    // Only the authenticated internal moderation hop opts into lossy context
    // conversion. A caller-supplied header alone must never enable it.
    let opaque_policy = if managed_context
        .as_ref()
        .is_some_and(|context| context.request_metadata.moderation_fallback.is_some())
    {
        crate::openai::compatibility::OpaqueContextPolicy::PlaintextOnly
    } else {
        crate::openai::compatibility::OpaqueContextPolicy::Reject
    };
    let compatibility =
        match crate::openai::compatibility::ResponsesCompatibility::prepare_with_native_tools(
            &mut normalized,
            opaque_policy,
            provider.native_reasoning_prefixes(),
            provider.native_custom_tool_prefixes(),
        ) {
            Ok(adapter) => adapter,
            Err(error) => {
                request_guard.failed(StatusCode::BAD_REQUEST, error.to_string());
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    error.to_string(),
                );
            },
        };
    if let Some(monitor) = &state.monitor {
        monitor.responses_adaptation_updated(&req_id, compatibility.diagnostics());
    }
    let context = request_context(&headers, RequestContextParts {
        req_id: &req_id,
        session_id,
        provider: provider.name(),
        monitor: state.monitor.clone(),
        managed_context,
        claude_code: claude_code_headers_from(&headers),
        // Responses must hold the status until pre-output errors are known.
        hold_http_until_live_open: true,
    });
    let recovery_request = compatibility
        .has_custom_tools()
        .then(|| (normalized.clone(), headers.clone()));
    let request = super::dispatch::ProviderRequest::Responses {
        body: normalized,
        headers,
    };
    let mut response = if recovery_request.is_some() {
        super::dispatch::dispatch_with_recovery(
            Arc::clone(&provider),
            route.fallback,
            normalized_model.clone(),
            context,
            request,
        )
        .await
    } else {
        super::dispatch::dispatch(
            Arc::clone(&provider),
            route.fallback,
            normalized_model.clone(),
            context,
            request,
        )
        .await
    };
    let recovery = recovery_request.and_then(|(body, headers)| {
        response
            .extensions_mut()
            .remove::<super::dispatch::RecoveryTarget>()
            .map(|target| {
                Box::new(super::tool_recovery::ToolRecovery::new(target, body, headers))
                    as Box<dyn crate::openai::compatibility::recovery::CustomToolRecovery>
            })
    });
    let response = compatibility
        .restore_response_with_recovery(response, state.monitor.clone(), req_id.clone(), recovery)
        .await;
    // Final compaction validation is part of this request's outcome, so finish
    // Usage only after it has produced a valid checkpoint or a failure.
    let response = if compact { compact_response(response).await } else { response };
    finish_provider_response(
        &log,
        FailedResponseLogContext {
            req_id: &req_id,
            usage_id: &usage_id,
            provider: Some(provider.name()),
            model: Some(&normalized_model),
            count_tokens: false,
            started_at,
        },
        response,
        request_guard,
    )
    .await
}

pub async fn wrap_anthropic_as_responses_with_functions(
    response: Response,
    model: &str,
    function_names: crate::openai::request::FunctionNames,
) -> Response {
    convert_messages_response(response, model, function_names, false).await
}

/// Convert a Messages reply for clients requiring a terminal upstream event.
pub async fn wrap_complete_messages_response(
    response: Response,
    model: &str,
    function_names: crate::openai::request::FunctionNames,
) -> Response {
    convert_messages_response(response, model, function_names, true).await
}

async fn convert_messages_response(
    response: Response,
    model: &str,
    function_names: crate::openai::request::FunctionNames,
    require_stop: bool,
) -> Response {
    let policy = response
        .extensions()
        .get::<crate::error_policy::ErrorPolicy>()
        .copied()
        .unwrap_or_default();
    // Anthropic response
    // ├─ JSON ─► one-shot Responses JSON
    // ├─ early classified SSE error ─► HTTP 4xx JSON (before headers commit)
    // └─ live SSE ─► translated prelude ─► streaming Responses events
    if !response.status().is_success() {
        return rewrite_classified_error_response(response).await;
    }
    let usage_provenance = response
        .extensions()
        .get::<crate::usage::UsageProvenanceHandle>()
        .cloned();
    let content_type = response
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !content_type.contains("text/event-stream") {
        let bytes = match axum::body::to_bytes(response.into_body(), 8 * 1024 * 1024).await {
            Ok(bytes) => bytes,
            Err(_) => {
                return json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    "upstream response exceeds the size limit",
                );
            },
        };
        let value: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(_) => {
                return json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    "upstream response is not JSON",
                );
            },
        };
        let id = format!("resp_{}", Uuid::new_v4().simple());
        return (
            StatusCode::OK,
            Json(crate::openai::messages_json_to_responses_with_usage(
                &value,
                &id,
                model,
                function_names,
                usage_provenance,
            )),
        )
            .into_response();
    }
    let id = format!("resp_{}", Uuid::new_v4().simple());
    let model = model.to_string();
    let (parts, mut body) = response.into_parts();
    let mut translator = crate::openai::AnthropicToResponses::new(id, model)
        .require_message_stop(require_stop)
        .with_error_policy(policy)
        .with_function_names(function_names)
        .with_usage_provenance(usage_provenance);
    let mut prelude = Vec::new();
    // Hold HTTP headers so pre-output Cursor policy errors can become JSON 4xx.
    // grok-build treats streamed response.failed as HTTP 500 "our side".
    let deadline = tokio::time::Instant::now() + responses_error_peek_timeout();
    let mut body_done = false;
    loop {
        if let Some(response) = responses_json_error_from_translator(&translator) {
            return response;
        }
        if translator.should_stop_error_peek() || translator.terminal() {
            break;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                let data = frame.into_data().ok().unwrap_or_else(bytes::Bytes::new);
                prelude.extend(translator.push(&data));
            },
            Ok(Some(Err(_))) => {
                prelude.extend(translator.fail("upstream stream failed"));
                body_done = true;
                break;
            },
            Ok(None) => {
                prelude.extend(translator.finish());
                body_done = true;
                break;
            },
            Err(_) => break,
        }
    }
    if let Some(response) = responses_json_error_from_translator(&translator) {
        return response;
    }
    let stream = futures_util::stream::unfold(
        (Some(prelude), body, translator, body_done),
        |(prelude, mut body, mut translator, done)| async move {
            if let Some(prelude) = prelude {
                return Some((
                    Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from(prelude)),
                    (None, body, translator, done),
                ));
            }
            if done || translator.terminal() {
                return None;
            }
            match body.frame().await {
                Some(Ok(frame)) => {
                    let data = frame.into_data().ok().unwrap_or_else(bytes::Bytes::new);
                    let out = translator.push(&data);
                    Some((
                        Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from(out)),
                        (None, body, translator, false),
                    ))
                },
                Some(Err(_)) => {
                    let out = translator.fail("upstream stream failed");
                    Some((
                        Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from(out)),
                        (None, body, translator, true),
                    ))
                },
                None => {
                    let out = translator.finish();
                    Some((
                        Ok::<bytes::Bytes, std::convert::Infallible>(bytes::Bytes::from(out)),
                        (None, body, translator, true),
                    ))
                },
            }
        },
    );
    let mut response = Response::from_parts(parts, Body::from_stream(stream));
    response.headers_mut().remove(http::header::CONTENT_LENGTH);
    response
        .headers_mut()
        .insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("text/event-stream"));
    response
}

fn responses_json_error_from_translator(
    translator: &crate::openai::AnthropicToResponses,
) -> Option<Response> {
    let status = translator.http_error_status()?;
    let message = translator
        .failure_message()
        .unwrap_or("upstream rate limited")
        .to_string();
    let kind = crate::error_policy::anthropic_error_kind(status);
    Some(json_error(
        StatusCode::from_u16(status).unwrap_or(StatusCode::TOO_MANY_REQUESTS),
        kind,
        message,
    ))
}

fn responses_error_peek_timeout() -> Duration {
    // grok-build maps every streamed `response.failed` to HTTP 500 and hides
    // the body. Hold headers until a pre-output 4xx is classifiable, first
    // model output arrives, or this cap. Cursor live often starts after 250ms.
    Duration::from_millis(
        std::env::var("CCP_RESPONSES_ERROR_PEEK_MS")
            .ok()
            .and_then(|raw| raw.trim().parse().ok())
            .filter(|ms| *ms > 0)
            .unwrap_or(8_000),
    )
}

async fn rewrite_classified_error_response(response: Response) -> Response {
    let policy = response
        .extensions()
        .get::<crate::error_policy::ErrorPolicy>()
        .copied()
        .unwrap_or_default();
    let status = response.status();
    let (parts, body) = response.into_parts();
    let upstream_message = parts
        .extensions
        .get::<crate::anthropic::error::UpstreamErrorDetails>()
        .map(|details| details.message.clone());
    let retry_after = parts.headers.get(http::header::RETRY_AFTER).cloned();
    let bytes = match axum::body::to_bytes(body, 8 * 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_error(
                StatusCode::BAD_GATEWAY,
                "api_error",
                "upstream error body exceeds the size limit",
            );
        },
    };
    let message = upstream_message
        .clone()
        .or_else(|| error_message_from_json_bytes(&bytes))
        .unwrap_or_default();
    let classified = policy.classify(status.as_u16(), &message);
    if classified == status.as_u16() {
        let mut response = Response::from_parts(parts, Body::from(bytes));
        response
            .headers_mut()
            .insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"));
        return response;
    }
    let kind = crate::error_policy::anthropic_error_kind(classified);
    let shown = if upstream_message.is_some() {
        crate::anthropic::error::public_upstream_error_message(
            StatusCode::from_u16(classified).unwrap_or(status),
        )
        .to_owned()
    } else if message.is_empty() {
        String::from_utf8_lossy(&bytes).into_owned()
    } else {
        message
    };
    let mut response = json_error(StatusCode::from_u16(classified).unwrap_or(status), kind, shown);
    if let Some(message) = upstream_message {
        response
            .extensions_mut()
            .insert(crate::anthropic::error::UpstreamErrorDetails {
                message,
            });
    }
    if let Some(value) = retry_after {
        response
            .headers_mut()
            .insert(http::header::RETRY_AFTER, value);
    }
    response
}

fn error_message_from_json_bytes(bytes: &[u8]) -> Option<String> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    // Connect/Responses adapters do not agree on where the useful upstream
    // diagnostic lives. The short `error.message` is often just
    // "Cursor upstream HTTP 502", while the actionable 413/429/ambiguity
    // marker is in `error.detail` or one of `error.details[]`. Combine the
    // bounded text fields before status classification so detail-only errors
    // cannot be rewritten as a misleading generic 502.
    let mut parts = Vec::<String>::new();
    let mut push = |value: Option<&Value>| {
        let Some(text) = value
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
        else {
            return;
        };
        if !parts.iter().any(|existing| existing == text) {
            parts.push(text.chars().take(16_384).collect());
        }
    };
    push(value.pointer("/error/message"));
    push(value.pointer("/error/detail"));
    push(value.pointer("/message"));
    push(value.pointer("/detail"));
    if let Some(details) = value.pointer("/error/details").and_then(Value::as_array) {
        for detail in details {
            push(Some(detail));
            for key in ["message", "detail", "debug", "description", "code"] {
                push(detail.get(key));
            }
        }
    }
    if parts.is_empty() { None } else { Some(parts.join(" ").chars().take(32_768).collect()) }
}

#[cfg(test)]
mod tests {
    use axum::{body::to_bytes, http::StatusCode};
    use serde_json::Value;

    use super::*;

    fn classify_as_rate_limit(status: u16, _message: &str) -> u16 {
        if status == 502 { 429 } else { status }
    }

    #[tokio::test]
    async fn reclassified_upstream_response_keeps_raw_usage_detail_private() {
        let mut response = crate::anthropic::error::json_error_with_upstream_details(
            StatusCode::BAD_GATEWAY,
            "api_error",
            "public placeholder",
            "quota project USER_PROJECT_DENIED: project-123",
        );
        response
            .extensions_mut()
            .insert(crate::error_policy::ErrorPolicy(classify_as_rate_limit));

        let response =
            wrap_anthropic_as_responses_with_functions(response, "grok-4.6", Default::default())
                .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            response
                .extensions()
                .get::<crate::anthropic::error::UpstreamErrorDetails>()
                .is_some_and(|details| details.message.contains("project-123"))
        );
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body");
        let body: Value = serde_json::from_slice(&body).expect("JSON response");
        assert_eq!(
            body["error"]["message"],
            "The upstream provider is rate limited. Please retry later."
        );
        assert!(!body.to_string().contains("project-123"));
    }
}
