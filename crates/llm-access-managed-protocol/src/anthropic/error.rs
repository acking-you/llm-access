use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;

/// A local protocol conversion rejected a capability before provider inference.
pub const UNSUPPORTED_CAPABILITY_HEADER: &str = "x-llm-access-unsupported-capability";

/// Convert a bridge error without retrying an unsupported tool on more
/// accounts.
pub fn request_conversion_error(error: anyhow::Error) -> Response {
    let unsupported_tool = error.is::<crate::openai::UnsupportedMessagesTool>();
    let mut response =
        json_error(StatusCode::BAD_REQUEST, "invalid_request_error", error.to_string());
    if unsupported_tool {
        response
            .headers_mut()
            .insert(UNSUPPORTED_CAPABILITY_HEADER, "tool".parse().expect("static capability"));
        response
            .headers_mut()
            .insert("x-should-retry", "false".parse().expect("static retry veto"));
    }
    response
}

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

/// Stable message used when a managed error response must be reclassified
/// after the provider boundary. The original text remains in the response
/// extension for Usage/monitoring and is never written into the public body.
pub fn public_upstream_error_message(status: StatusCode) -> &'static str {
    match status {
        StatusCode::PAYLOAD_TOO_LARGE => "The request is too large for the selected model.",
        StatusCode::UNAUTHORIZED => "The upstream provider authentication failed.",
        StatusCode::FORBIDDEN => "The upstream provider denied this request.",
        StatusCode::NOT_FOUND => "The requested upstream resource was not found.",
        StatusCode::CONFLICT => "The request conflicts with an active upstream operation.",
        StatusCode::TOO_MANY_REQUESTS => {
            "The upstream provider is rate limited. Please retry later."
        },
        status if status.is_client_error() => "The upstream provider rejected the request.",
        _ => "The upstream provider returned an error. Please retry later.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_typed_unsupported_tool_marks_local_capability_failure() {
        let unsupported = crate::openai::responses_to_messages(&serde_json::json!({
            "tools":[{"type":"image_generation"}], "input":"draw"
        }))
        .unwrap_err();
        let response = request_conversion_error(unsupported);
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.headers()[UNSUPPORTED_CAPABILITY_HEADER], "tool");
        assert_eq!(response.headers()["x-should-retry"], "false");
        let invalid =
            crate::openai::responses_to_messages(&serde_json::json!({"tools":42})).unwrap_err();
        let response = request_conversion_error(invalid);
        assert!(
            !response
                .headers()
                .contains_key(UNSUPPORTED_CAPABILITY_HEADER)
        );
    }
}
