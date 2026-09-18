use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;

/// Original provider error retained for request accounting while the public
/// response carries a stable, provider-neutral message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamErrorDetails {
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ErrorEnvelope {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub error: ErrorDetail,
}

#[derive(Debug, Clone, Serialize)]
pub struct ErrorDetail {
    #[serde(rename = "type")]
    pub kind: String,
    pub message: String,
}

pub fn json_error(
    status: StatusCode,
    kind: impl Into<String>,
    message: impl Into<String>,
) -> Response {
    (
        status,
        Json(ErrorEnvelope {
            kind: "error",
            error: ErrorDetail {
                kind: kind.into(),
                message: message.into(),
            },
        }),
    )
        .into_response()
}

pub fn json_error_with_upstream_details(
    status: StatusCode,
    kind: impl Into<String>,
    public_message: impl Into<String>,
    upstream_message: impl Into<String>,
) -> Response {
    let mut response = json_error(status, kind, public_message);
    response.extensions_mut().insert(UpstreamErrorDetails {
        message: upstream_message.into(),
    });
    response
}
