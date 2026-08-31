//! Axum routes: Cursor protocol plus llm-access operator APIs.

mod admin;
mod auth;
mod status;

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{Request, State},
    middleware::{from_fn_with_state, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use llm_access_cursor_protocol::registry::Registry;

use crate::{error::CursorGatewayError, limit::PromptPermit, AppState};

const MODERATION_BODY_LIMIT: usize = 32 * 1024 * 1024;

/// Build the HTTP router.
pub fn router(state: AppState) -> Router {
    let cursor = llm_access_cursor_protocol::server::app_with_monitor_and_media(
        Arc::new(Registry::cursor_only()),
        Some(state.monitor.clone()),
        false,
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
    let permit = if limited {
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
    let request = if limited {
        match prepare_limited_request(&state, request).await {
            Ok(request) => request,
            Err(error) => return error.into_response(),
        }
    } else {
        request
    };
    let response = next.run(request).await;
    attach_permit(response, permit)
}

async fn prepare_limited_request(
    state: &AppState,
    request: Request,
) -> Result<Request, CursorGatewayError> {
    let fingerprint = crate::config::auth_fingerprint(
        &state
            .config
            .auth_token()
            .map_err(|error| CursorGatewayError::authentication(error.to_string()))?,
    );
    let session_header = session_id_from_headers(request.headers());
    let session_key = session_header
        .as_deref()
        .map(|session| format!("cursor:{fingerprint}:{session}"));
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, MODERATION_BODY_LIMIT).await.map_err(|_| {
        CursorGatewayError::invalid_request("request body exceeds the 32MiB moderation limit")
    })?;
    state
        .moderation
        .read()
        .await
        .enforce(&bytes, session_key.as_deref())?;
    Ok(Request::from_parts(parts, Body::from(bytes)))
}

fn session_id_from_headers(headers: &axum::http::HeaderMap) -> Option<String> {
    const NAMES: &[&str] =
        &["x-session-id", "anthropic-session-id", "x-claude-code-session-id", "x-grok-session-id"];
    NAMES.iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    })
}

fn attach_permit(response: Response, permit: Option<PromptPermit>) -> Response {
    let Some(permit) = permit else {
        return response;
    };
    response.map(|body| {
        Body::new(PermitBody {
            inner: body,
            _permit: permit,
        })
    })
}

struct PermitBody {
    inner: Body,
    _permit: PromptPermit,
}

impl HttpBody for PermitBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
