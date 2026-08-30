//! Axum routes: Cursor protocol plus llm-access operator APIs.

mod admin;
mod auth;
mod status;

use std::sync::Arc;

use axum::{
    extract::{Request, State},
    middleware::{from_fn_with_state, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use llm_access_cursor_protocol::registry::Registry;

use crate::AppState;

/// Build the HTTP router.
pub fn router(state: AppState) -> Router {
    let cursor = llm_access_cursor_protocol::server::app_with_monitor(
        Arc::new(Registry::with_default_alias()),
        Some(state.monitor.clone()),
    );
    let operator = Router::new()
        .route("/status", get(status::status))
        .route("/admin/cursor-gateway/status", get(status::status))
        .route("/admin/cursor-gateway/accounts", get(admin::accounts))
        .route("/admin/cursor-gateway/usage", get(admin::usage))
        .with_state(state.clone());
    cursor
        .merge(operator)
        .layer(from_fn_with_state(state, gate))
}

async fn gate(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let path = request.uri().path().to_string();
    if path == "/healthz" {
        return next.run(request).await;
    }
    if let Err(error) = auth::authorize(&state, request.headers()) {
        return error.into_response();
    }
    let limited =
        matches!(path.as_str(), "/v1/messages" | "/v1/responses" | "/v1/messages/count_tokens");
    let _permit = if limited {
        let runtime = state.runtime.read().await.clone();
        match state
            .limiter
            .acquire("cursor", runtime.rpm, "cursor", runtime.prompt_max_concurrency)
        {
            Ok(permit) => Some(permit),
            Err(error) => return error.into_response(),
        }
    } else {
        None
    };
    next.run(request).await
}
