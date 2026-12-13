//! HTTP-shaped errors produced by Responses request normalization.

use http::StatusCode;

/// Error returned by Responses normalization before backend adaptation.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct ResponseError {
    /// HTTP status code that should be returned to the caller.
    pub status: StatusCode,
    /// Client-visible error message.
    pub message: String,
}

impl ResponseError {
    /// Build an error with a concrete status and message.
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

/// Result alias for Responses normalization.
pub type ResponseResult<T> = Result<T, ResponseError>;

/// Build a `400 Bad Request` error.
pub fn bad_request(message: &str) -> ResponseError {
    ResponseError::new(StatusCode::BAD_REQUEST, message)
}

/// Build a `400 Bad Request` error with structured detail text.
pub fn bad_request_with_detail(message: &str, detail: impl std::fmt::Display) -> ResponseError {
    ResponseError::new(StatusCode::BAD_REQUEST, format!("{message}: {detail}"))
}
