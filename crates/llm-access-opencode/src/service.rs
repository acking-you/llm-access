//! Narrow, authenticated HTTP bridge to an official OpenCode server.
//!
//! Only stateless generation and model discovery are forwarded. The bridge
//! never exposes the upstream server's general tool, file, or shell APIs.

use std::sync::Arc;

use axum::{
    extract::{
        rejection::{JsonRejection, QueryRejection},
        DefaultBodyLimit, Query, Request, State,
    },
    http::{header, HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{
    direct::DirectClient, Client, ClientError, DecisionRequest, ProviderErrorReason, TextRequest,
};

const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
const PUBLIC_ERROR: &str = "The request could not be processed. Please try again later.";

/// Private bridge configuration. Credentials are never included in `Debug`.
pub struct Bridge {
    upstream: Upstream,
    auth_digest: [u8; 32],
}

enum Upstream {
    Daemon(Client),
    Direct(DirectClient),
}

impl Bridge {
    /// Construct a bridge protected by HTTP Basic authentication.
    pub fn new(client: Client, username: &str, password: &str) -> Option<Self> {
        Self::with_upstream(Upstream::Daemon(client), username, password)
    }

    /// Construct a bridge backed directly by an OpenCode Console API key.
    pub fn direct(client: DirectClient, username: &str, password: &str) -> Option<Self> {
        Self::with_upstream(Upstream::Direct(client), username, password)
    }

    fn with_upstream(upstream: Upstream, username: &str, password: &str) -> Option<Self> {
        if username.is_empty() || username.contains(':') || password.is_empty() {
            return None;
        }
        let value = format!("Basic {}", STANDARD.encode(format!("{username}:{password}")));
        let auth_digest = Sha256::digest(value.as_bytes()).into();
        Some(Self {
            upstream,
            auth_digest,
        })
    }

    fn authorized(&self, headers: &HeaderMap) -> bool {
        let Some(value) = headers.get(header::AUTHORIZATION) else { return false };
        let actual = Sha256::digest(value.as_bytes());
        bool::from(self.auth_digest.as_slice().ct_eq(actual.as_slice()))
    }
}

/// Build the bridge router, without binding a network socket.
pub fn router(bridge: Bridge) -> Router {
    let bridge = Arc::new(bridge);
    Router::new()
        .route("/api/model", get(models))
        .route("/api/experimental/generate/decisions", post(decisions))
        .route("/api/experimental/generate/text", post(text))
        .route_layer(middleware::from_fn_with_state(bridge.clone(), authorize))
        .route("/healthz", get(health))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(bridge)
}

async fn health() -> StatusCode {
    StatusCode::NO_CONTENT
}

#[derive(Deserialize)]
struct ModelQuery {
    types: String,
}

async fn authorize(State(bridge): State<Arc<Bridge>>, request: Request, next: Next) -> Response {
    if !bridge.authorized(request.headers()) {
        return denied();
    }
    next.run(request).await
}

async fn models(
    State(bridge): State<Arc<Bridge>>,
    query: Result<Query<ModelQuery>, QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else { return bad_request() };
    let result = match &bridge.upstream {
        Upstream::Daemon(client) => client.models(&query.types).await,
        Upstream::Direct(client) => client.models(&query.types).await,
    };
    match result {
        Ok(models) => Json(json!({ "data": models })).into_response(),
        Err(error) => failure(error),
    }
}

async fn decisions(
    State(bridge): State<Arc<Bridge>>,
    request: Result<Json<DecisionRequest>, JsonRejection>,
) -> Response {
    let Ok(Json(request)) = request else { return bad_request() };
    let result = match &bridge.upstream {
        Upstream::Daemon(client) => client.decide(&request).await,
        Upstream::Direct(client) => client.decide(&request).await,
    };
    match result {
        Ok(result) => Json(json!({ "data": result })).into_response(),
        Err(error) => failure(error),
    }
}

async fn text(
    State(bridge): State<Arc<Bridge>>,
    request: Result<Json<TextRequest>, JsonRejection>,
) -> Response {
    let Ok(Json(request)) = request else { return bad_request() };
    let result = match &bridge.upstream {
        Upstream::Daemon(client) => client.generate_text(&request).await,
        Upstream::Direct(client) => client.generate_text(&request).await,
    };
    match result {
        Ok(result) => Json(json!({ "data": result })).into_response(),
        Err(error) => failure(error),
    }
}

fn denied() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({"error":{"type":"authentication_error","message":PUBLIC_ERROR}})),
    )
        .into_response()
}

fn bad_request() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error":{"type":"invalid_request_error","message":PUBLIC_ERROR}})),
    )
        .into_response()
}

fn failure(error: ClientError) -> Response {
    let retry_after_ms = match &error {
        ClientError::Server {
            retry_after_ms, ..
        } => *retry_after_ms,
        _ => None,
    };
    let status = match error {
        ClientError::InvalidRequest => StatusCode::BAD_REQUEST,
        ClientError::Timeout => StatusCode::GATEWAY_TIMEOUT,
        ClientError::Server {
            reason: Some(ProviderErrorReason::RateLimit), ..
        } => StatusCode::TOO_MANY_REQUESTS,
        ClientError::Server {
            reason: Some(ProviderErrorReason::ContentFilter), ..
        } => StatusCode::FORBIDDEN,
        ClientError::Server {
            status: 429, ..
        } => StatusCode::TOO_MANY_REQUESTS,
        _ => StatusCode::BAD_GATEWAY,
    };
    let mut response = (status, Json(json!({"error":{"type":"api_error","message":PUBLIC_ERROR}})))
        .into_response();
    if status == StatusCode::TOO_MANY_REQUESTS {
        if let Some(value) = retry_after_ms
            .and_then(|ms| ms.checked_add(999))
            .map(|ms| ms / 1000)
            .and_then(|seconds| seconds.to_string().parse().ok())
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
    }
    response
}
