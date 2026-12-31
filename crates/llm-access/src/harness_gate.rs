//! Request-only policy shared by the public provider and managed gateways.
//! Internal classification is set only by authenticated ingress.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

pub(crate) const CODE: &str = "unknown_harness_with_system";
pub(crate) const MESSAGE: &str = "This client tool catalog is not recognized. Requests with \
                                  system instructions from unknown clients are temporarily \
                                  restricted.";

pub(crate) fn enabled() -> bool {
    match std::env::var_os("LLM_ACCESS_BLOCK_UNKNOWN_HARNESS_WITH_SYSTEM").as_deref() {
        None => false,
        Some(v) if v == "1" => true,
        Some(v) if v == "0" => false,
        Some(_) => {
            tracing::error!(
                "invalid LLM_ACCESS_BLOCK_UNKNOWN_HARNESS_WITH_SYSTEM, restricting unknown \
                 clients with system instructions"
            );
            true
        },
    }
}

pub(crate) fn denial(responses: bool) -> Response {
    let mut body = json!({"error":{"type":"permission_error","code":CODE,"message":MESSAGE}});
    if !responses {
        body["type"] = json!("error");
    }
    (StatusCode::FORBIDDEN, Json(body)).into_response()
}
