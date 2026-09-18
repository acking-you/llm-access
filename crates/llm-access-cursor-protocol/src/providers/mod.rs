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
    llm_access_managed_protocol::anthropic::error::public_upstream_error_message(status)
}
