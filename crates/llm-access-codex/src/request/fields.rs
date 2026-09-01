//! Canonical top-level field sets for the current Codex Responses wire formats.

/// Fields serialized by `ResponsesApiRequest` on the HTTP `/responses` path.
pub(super) fn is_http_responses_field(name: &str) -> bool {
    matches!(
        name,
        "model"
            | "instructions"
            | "input"
            | "tools"
            | "tool_choice"
            | "parallel_tool_calls"
            | "reasoning"
            | "store"
            | "stream"
            | "stream_options"
            | "include"
            | "service_tier"
            | "prompt_cache_key"
            | "text"
            | "client_metadata"
            | "access_programs"
    )
}

/// HTTP fields accepted by the gateway, including one public API
/// compatibility field that is removed before Codex dispatch.
pub(super) fn is_accepted_http_responses_field(name: &str) -> bool {
    is_http_responses_field(name) || name == "max_output_tokens"
}

/// Fields serialized by `CompactionInput` on `/responses/compact`.
pub(super) fn is_compact_responses_field(name: &str) -> bool {
    matches!(
        name,
        "model"
            | "input"
            | "instructions"
            | "tools"
            | "parallel_tool_calls"
            | "reasoning"
            | "service_tier"
            | "prompt_cache_key"
            | "text"
            | "access_programs"
    )
}

/// Fields serialized by a WebSocket `response.create` frame.
pub(super) fn is_websocket_response_create_field(name: &str) -> bool {
    is_http_responses_field(name) || matches!(name, "type" | "previous_response_id" | "generate")
}
