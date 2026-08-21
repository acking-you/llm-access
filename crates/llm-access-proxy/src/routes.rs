//! Embeddable Axum route tables for the provider reverse proxy.

use axum::{
    extract::{State, WebSocketUpgrade},
    http::{HeaderMap, Uri},
    response::Response,
    routing::{any, get, post},
    Router,
};

use crate::provider::{codex_websocket_entry, provider_entry_handler, ProviderState};

fn codex_routes() -> Router<ProviderState> {
    Router::new()
        .route("/v1/chat/completions", post(provider_entry_handler))
        .route("/v1/responses", post(provider_entry_handler).get(codex_websocket_handler))
        .route("/v1/responses/compact", post(provider_entry_handler))
        .route("/v1/models", get(provider_entry_handler))
        .route("/v1/alpha/search", post(provider_entry_handler))
        .route("/v1/memories/trace_summarize", post(provider_entry_handler))
        .route("/v1/realtime/calls", post(provider_entry_handler))
        .route("/v1/realtime", get(codex_websocket_handler))
        .route("/v1/live", post(provider_entry_handler).get(codex_websocket_handler))
        .route("/v1/live/{call_id}", get(codex_websocket_handler))
        .route("/v1/files", post(provider_entry_handler))
        .route("/v1/files/{file_id}/uploaded", post(provider_entry_handler))
        .route("/v1/messages", post(provider_entry_handler))
        .route(
            "/api/llm-gateway/v1/responses",
            post(provider_entry_handler).get(codex_websocket_handler),
        )
        .route(
            "/api/llm-gateway/responses",
            post(provider_entry_handler).get(codex_websocket_handler),
        )
        .route(
            "/api/codex-gateway/v1/responses",
            post(provider_entry_handler).get(codex_websocket_handler),
        )
        .route(
            "/api/codex-gateway/responses",
            post(provider_entry_handler).get(codex_websocket_handler),
        )
        .route("/api/llm-gateway/v1/realtime", get(codex_websocket_handler))
        .route("/api/codex-gateway/v1/realtime", get(codex_websocket_handler))
        .route(
            "/api/llm-gateway/v1/live",
            post(provider_entry_handler).get(codex_websocket_handler),
        )
        .route(
            "/api/codex-gateway/v1/live",
            post(provider_entry_handler).get(codex_websocket_handler),
        )
        .route("/api/llm-gateway/v1/live/{call_id}", get(codex_websocket_handler))
        .route("/api/codex-gateway/v1/live/{call_id}", get(codex_websocket_handler))
        .route("/api/llm-gateway/{*path}", any(provider_entry_handler))
        .route("/api/codex-gateway/{*path}", any(provider_entry_handler))
}

/// Codex-only provider routes that a host can nest into its own Axum app.
pub fn codex_provider_router(state: ProviderState) -> Router {
    codex_routes().with_state(state)
}

/// Full provider route table including Kiro prefixes.
pub fn provider_router(state: ProviderState) -> Router {
    codex_routes()
        .route("/cc/v1/messages", post(provider_entry_handler))
        .route("/api/kiro-gateway/{*path}", any(provider_entry_handler))
        .route("/api/llm-access/{*path}", any(provider_entry_handler))
        .with_state(state)
}

async fn codex_websocket_handler(
    State(state): State<ProviderState>,
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    codex_websocket_entry(state, ws, headers, uri).await
}
