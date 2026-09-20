use std::{
    sync::{Arc, LazyLock},
    time::Instant,
};

use axum::{
    Json, Router,
    body::Body,
    extract::State,
    http::{Request, StatusCode},
    response::Response,
    routing::{get, post},
};
use serde_json::json;

use crate::{
    anthropic::{json_error, schema::MessagesRequest},
    logging::create_logger,
    monitor::{EndpointKind, MonitorHandle},
    registry::ProviderRegistry,
};

// HTTP surface
// ├─ /v1/models       ───────────────► models
// ├─ /v1/messages     ─┐
// │                    ├─► parse ─► session ─► provider ─► telemetry
// ├─ /count_tokens    ─┘
// └─ /v1/responses    ───────────────► responses (Anthropic/OpenAI adapter)
//
// Header parsing, session identity, and terminal request accounting are shared
// modules so the Messages and Responses paths cannot silently drift apart.

static PROCESS_STARTED_AT: LazyLock<String> = LazyLock::new(|| jiff::Timestamp::now().to_string());
use uuid::Uuid;

pub fn app(registry: Arc<dyn ProviderRegistry>) -> Router {
    app_with_monitor(registry, None)
}

pub fn app_with_monitor(
    registry: Arc<dyn ProviderRegistry>,
    monitor: Option<MonitorHandle>,
) -> Router {
    let state = Arc::new(AppState {
        registry,
        monitor,
    });
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/models", get(handler_models))
        .route("/v1/messages", post(handler_messages))
        .route("/v1/messages/count_tokens", post(handler_count_tokens))
        .route("/v1/responses", post(handler_responses))
        .fallback(fallback_handler)
        .with_state(state)
}

#[derive(Clone)]
struct AppState {
    registry: Arc<dyn ProviderRegistry>,
    monitor: Option<MonitorHandle>,
}

async fn healthz() -> Json<serde_json::Value> {
    Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "started_at": PROCESS_STARTED_AT.as_str(),
    }))
}


mod dispatch;
pub mod stream_relay;
pub use dispatch::{SsePreludeDecision, classify_sse_attempt, classify_sse_prelude};
mod http;
pub mod models;
pub mod responses;
mod session;
pub mod telemetry;
mod tool_recovery;

use http::{
    RequestContextParts, claude_code_headers_from, header_text, read_json_request, redacted_query,
    request_context,
};
use models::{handler_models, resolve_model_route};
use responses::handler_responses;
use session::{
    metadata_user_id, resolve_session_id, scope_managed_session_id, working_directory_from_body,
};
pub use session::{responses_session_id_from_body, session_id_from_headers};
use telemetry::{
    FailedResponseLogContext, RequestMonitorGuard, finish_failed_request, finish_provider_response,
    provider_selected, reserve_request_completion, start_request_monitor,
};

async fn handler_messages(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    dispatch_request(state, req, false).await
}

async fn handler_count_tokens(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    dispatch_request(state, req, true).await
}

async fn dispatch_request(
    state: Arc<AppState>,
    mut req: Request<Body>,
    count_tokens: bool,
) -> Response {
    // Request lifecycle
    //
    // body ─► MessagesRequest ─► stable session ─► normalized model/provider
    //                                                    │
    //                         monitored response ◄───────┘
    //                         ├─ success: finish on body EOF
    //                         └─ failure: retain body, log, mark failed
    let started_at = Instant::now();
    let log = create_logger("server");
    let req_id = Uuid::new_v4().to_string();
    let completion =
        match reserve_request_completion(state.monitor.as_ref(), &mut req, &req_id).await {
            Ok(completion) => completion,
            Err(response) => return *response,
        };
    let method = req.method().clone();
    let uri = req.uri().clone();
    let headers = req.headers().clone();
    let managed_context = req
        .extensions()
        .get::<crate::provider::ManagedRequestContext>()
        .cloned();
    let usage_id = managed_context
        .as_ref()
        .and_then(|context| context.request_metadata.usage_event_id.as_deref())
        .unwrap_or(&req_id)
        .to_owned();
    let path = uri.path().to_string();
    let query = redacted_query(&uri);
    let endpoint = if count_tokens { EndpointKind::CountTokens } else { EndpointKind::Messages };
    log.info(
        "request",
        Some(serde_json::Map::from_iter([
            ("reqId".to_string(), json!(&req_id)),
            ("clientRequestId".to_string(), json!(header_text(&headers, "x-grok-req-id"))),
            ("grokConversationId".to_string(), json!(header_text(&headers, "x-grok-conv-id"))),
            ("method".to_string(), json!(method.as_str())),
            ("path".to_string(), json!(&path)),
            ("query".to_string(), json!(&query)),
        ])),
    );
    let header_session_id = session_id_from_headers(&headers);
    let claude_code = claude_code_headers_from(&headers);
    if claude_code.agent_id.is_some()
        || claude_code.parent_agent_id.is_some()
        || claude_code.app.is_some()
    {
        log.info(
            "claude_code_headers",
            Some(serde_json::Map::from_iter([
                ("reqId".to_string(), json!(&req_id)),
                ("app".to_string(), json!(&claude_code.app)),
                ("agentId".to_string(), json!(&claude_code.agent_id)),
                ("parentAgentId".to_string(), json!(&claude_code.parent_agent_id)),
            ])),
        );
    }
    let request_guard = RequestMonitorGuard::new(state.monitor.clone(), req_id.clone());
    let prepared_json = match read_json_request(req).await {
        Ok(prepared) => prepared,
        Err(response) => {
            start_request_monitor(
                state.monitor.as_ref(),
                completion.clone(),
                &req_id,
                header_session_id.clone(),
                endpoint,
                managed_context.as_ref(),
            );
            return finish_failed_request(
                &log,
                state.monitor.as_ref(),
                FailedResponseLogContext {
                    req_id: &req_id,
                    usage_id: &usage_id,
                    provider: None,
                    model: None,
                    count_tokens,
                    started_at,
                },
                *response,
                "Invalid JSON",
            )
            .await;
        },
    };
    drop(prepared_json.bytes);
    let mut body: MessagesRequest = match serde_json::from_value(prepared_json.value) {
        Ok(body) => body,
        Err(error) => {
            let response = Box::new(json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("Invalid JSON: {error}"),
            ));
            start_request_monitor(
                state.monitor.as_ref(),
                completion.clone(),
                &req_id,
                header_session_id.clone(),
                endpoint,
                managed_context.as_ref(),
            );
            return finish_failed_request(
                &log,
                state.monitor.as_ref(),
                FailedResponseLogContext {
                    req_id: &req_id,
                    usage_id: &usage_id,
                    provider: None,
                    model: None,
                    count_tokens,
                    started_at,
                },
                *response,
                "Invalid JSON",
            )
            .await;
        },
    };

    let resolved_session = resolve_session_id(header_session_id, &body);
    let effort = crate::translate::read_effort(&body)
        .ok()
        .flatten()
        .map(str::to_string);
    let managed_context = managed_context.map(|managed| {
        managed
            .with_registry(Arc::clone(&state.registry))
            .with_model(body.model.as_deref().unwrap_or_default(), effort.clone())
    });
    if resolved_session.fallback {
        log.info(
            "session_id_fallback",
            Some(serde_json::Map::from_iter([
                ("reqId".to_string(), json!(&req_id)),
                ("sessionId".to_string(), json!(&resolved_session.session_id)),
                ("reason".to_string(), json!("missing X-Claude-Code-Session-Id")),
                ("hasUserId".to_string(), json!(metadata_user_id(&body).is_some())),
                ("hasCwd".to_string(), json!(working_directory_from_body(&body).is_some())),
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
        completion.clone(),
        &req_id,
        session_id.clone(),
        endpoint,
        managed_context.as_ref(),
    );

    let route = match resolve_model_route(
        state.registry.as_ref(),
        body.model.as_deref(),
        managed_context.as_ref(),
        session_id.as_deref().unwrap_or_default(),
    ) {
        Ok(route) => route,
        Err(error) => {
            if let Some(model) = error.model.as_deref() {
                log.warn(
                    "unknown model",
                    Some(serde_json::Map::from_iter([
                        ("reqId".to_string(), json!(&req_id)),
                        ("model".to_string(), json!(model)),
                    ])),
                );
            }
            return finish_failed_request(
                &log,
                state.monitor.as_ref(),
                FailedResponseLogContext {
                    req_id: &req_id,
                    usage_id: &usage_id,
                    provider: None,
                    model: error.model.as_deref(),
                    count_tokens,
                    started_at,
                },
                *error.response,
                error.monitor_message,
            )
            .await;
        },
    };
    let normalized_model = route.model;
    let provider = route.provider;
    body.model = Some(normalized_model.clone());

    if let Some(client_type) = state
        .registry
        .client_type(provider.name(), &normalized_model)
    {
        if let Some(monitor) = state.monitor.as_ref() {
            monitor.client_type_resolved(&req_id, client_type);
        }
    }
    provider_selected(state.monitor.as_ref(), &req_id, provider.name(), &normalized_model, effort);

    let context = request_context(&headers, RequestContextParts {
        req_id: &req_id,
        session_id,
        provider: provider.name(),
        monitor: state.monitor.clone(),
        managed_context,
        claude_code,
        // Anthropic `/v1/messages` can commit its SSE lifecycle before the
        // Cursor live open finishes. Holding this response for an upstream
        // retry wave leaves Claude Code with no bytes and triggers its
        // stream idle watchdog.
        hold_http_until_live_open: false,
    });

    let response = if count_tokens {
        provider.handle_count_tokens(body, context).await
    } else {
        dispatch::dispatch(
            Arc::clone(&provider),
            route.fallback,
            normalized_model.clone(),
            context,
            dispatch::ProviderRequest::Messages(body),
        )
        .await
    };
    finish_provider_response(
        &log,
        FailedResponseLogContext {
            req_id: &req_id,
            usage_id: &usage_id,
            provider: Some(provider.name()),
            model: Some(&normalized_model),
            count_tokens,
            started_at,
        },
        response,
        request_guard,
    )
    .await
}

async fn fallback_handler(method: axum::http::Method, uri: axum::http::Uri) -> Response {
    json_error(StatusCode::NOT_FOUND, "not_found", format!("No route for {method} {}", uri.path()))
}

#[cfg(test)]
mod tests;
