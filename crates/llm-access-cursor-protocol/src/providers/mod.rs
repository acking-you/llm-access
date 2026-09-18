pub mod cursor;
pub mod grok;
pub mod grok_bot;
use http::StatusCode;
pub use llm_access_managed_protocol::translate as translate_shared;

/// Convert provider-specific failure text into a stable public message. The
/// original text is recorded through `UpstreamErrorDetails`/the request
/// monitor and must never be needed by an API client to decide how to retry.
pub(crate) fn public_upstream_error_message(status: StatusCode, raw: &str) -> &'static str {
    let lower = raw.to_ascii_lowercase();
    if status == StatusCode::PAYLOAD_TOO_LARGE
        || lower.contains("context window")
        || lower.contains("context_length_exceeded")
        || lower.contains("prompt too long")
        || lower.contains("input is too long")
        || lower.contains("kv blob")
    {
        return "The request is too large for the selected model.";
    }
    match status {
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
