//! Anthropic-compatible HTTP errors.

use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use llm_access_kiro::anthropic::types::ErrorResponse;

/// Gateway error that serializes as Anthropic `{error:{type,message}}`.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct CursorGatewayError {
    /// HTTP status.
    pub status: StatusCode,
    /// Anthropic error type (`invalid_request_error`, `rate_limit_error`, ...).
    pub error_type: &'static str,
    /// Human-readable message.
    pub message: String,
    /// Optional `Retry-After` seconds.
    pub retry_after: Option<u64>,
}

impl CursorGatewayError {
    /// Invalid request (400).
    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            error_type: "invalid_request_error",
            message: message.into(),
            retry_after: None,
        }
    }

    /// Authentication failure (401).
    pub fn authentication(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            error_type: "authentication_error",
            message: message.into(),
            retry_after: None,
        }
    }

    /// Conflict / recycled session (409).
    pub fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            error_type: "invalid_request_error",
            message: message.into(),
            retry_after: None,
        }
    }

    /// Rate limit or prompt-concurrency cap (429).
    pub fn rate_limited(message: impl Into<String>, retry_after: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            error_type: "rate_limit_error",
            message: message.into(),
            retry_after: Some(retry_after.max(1)),
        }
    }

    /// Policy / moderation rejection (403).
    pub fn permission(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            error_type: "permission_error",
            message: message.into(),
            retry_after: None,
        }
    }

    /// ACP child overloaded or hung (503).
    pub fn overloaded(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error_type: "api_error",
            message: message.into(),
            retry_after: Some(2),
        }
    }
}

impl IntoResponse for CursorGatewayError {
    fn into_response(self) -> Response {
        let mut response =
            (self.status, Json(ErrorResponse::new(self.error_type, self.message.clone())))
                .into_response();
        if let Some(retry_after) = self.retry_after {
            if let Ok(value) = HeaderValue::from_str(&retry_after.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
        }
        response
    }
}
