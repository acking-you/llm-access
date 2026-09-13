//! Anthropic-compatible HTTP errors.

use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;

pub(crate) fn duration_secs_ceil(duration: std::time::Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
        .max(1)
}

/// Gateway error rendered in Anthropic's error envelope.
#[derive(Debug)]
pub struct ManagedGatewayError {
    /// HTTP status.
    pub status: StatusCode,
    /// Anthropic error type.
    pub error_type: &'static str,
    /// Safe client-facing message.
    pub message: String,
    /// Optional `Retry-After` value in seconds.
    pub retry_after: Option<u64>,
}

#[derive(Serialize)]
struct ErrorEnvelope {
    r#type: &'static str,
    error: ErrorBody,
}

#[derive(Serialize)]
struct ErrorBody {
    r#type: &'static str,
    message: String,
}

impl ManagedGatewayError {
    /// Invalid request (400).
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request_error", message)
    }

    /// Authentication failure (401).
    pub fn authentication(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "authentication_error", message)
    }

    /// Authorization or moderation rejection (403).
    pub fn permission(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "permission_error", message)
    }

    /// Shared policy state is temporarily unavailable (503).
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "api_error", message)
    }

    /// Shared request limit rejection (429).
    pub fn rate_limited(message: impl Into<String>, retry_after: u64) -> Self {
        let mut error = Self::new(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", message);
        error.retry_after = Some(retry_after.max(1));
        error
    }

    fn new(status: StatusCode, error_type: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            error_type,
            message: message.into(),
            retry_after: None,
        }
    }
}

impl IntoResponse for ManagedGatewayError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            Json(ErrorEnvelope {
                r#type: "error",
                error: ErrorBody {
                    r#type: self.error_type,
                    message: self.message,
                },
            }),
        )
            .into_response();
        if let Some(retry_after) = self.retry_after {
            if let Ok(value) = HeaderValue::from_str(&retry_after.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
        }
        response
    }
}
