//! Upstream request normalization: base-url, model/effort, field
//! filter/validate, JSON-mode + tool-call checks; hosts
//! normalize_responses_request.


use std::collections::BTreeSet;

use axum::body::Bytes;
use serde_json::{Map, Value};

use super::{
    extract_non_empty_string,
    fields::{is_compact_responses_field, is_http_responses_field},
};
use crate::{
    error::{bad_request, CodexGatewayResult},
    instructions::codex_default_instructions,
};

/// Default Codex upstream base used by StaticFlow deployments.
pub const DEFAULT_CODEX_UPSTREAM_BASE_URL: &str = "https://chatgpt.com/backend-api/codex";
/// Default Codex wire originator/user-agent prefix.
pub const DEFAULT_CODEX_WIRE_ORIGINATOR: &str = "codex_cli_rs";
const MAX_CODEX_CLIENT_VERSION_LEN: usize = 64;

/// Rewrite chat/completions requests onto the upstream responses endpoint.
pub fn rewrite_responses_path(path: &str, query: &str) -> String {
    let rewritten = if let Some(suffix) = path.strip_prefix("/v1/chat/completions") {
        format!("/v1/responses{suffix}")
    } else {
        path.to_string()
    };
    format!("{rewritten}{query}")
}
/// Normalize configured upstream base URLs into the Codex backend form.
pub fn normalize_upstream_base_url(base: &str) -> String {
    let mut normalized = base.trim().trim_end_matches('/').to_string();
    let lower = normalized.to_ascii_lowercase();
    if (lower.starts_with("https://chatgpt.com") || lower.starts_with("https://chat.openai.com"))
        && !lower.contains("/backend-api")
    {
        normalized = format!("{normalized}/backend-api/codex");
    }
    normalized
}
/// Resolve the configured Codex upstream base URL from supported environment
/// variables.
pub fn codex_upstream_base_url_from_env() -> String {
    std::env::var("CODEX_UPSTREAM_BASE_URL")
        .or_else(|_| std::env::var("STATICFLOW_LLM_GATEWAY_UPSTREAM_BASE_URL"))
        .map(|value| normalize_upstream_base_url(&value))
        .unwrap_or_else(|_| DEFAULT_CODEX_UPSTREAM_BASE_URL.to_string())
}

/// Join a normalized Codex upstream base with a public OpenAI-compatible path.
pub fn compute_codex_upstream_url(base: &str, path: &str) -> String {
    let base = base.trim_end_matches('/');
    // File reservations live beside /codex on ChatGPT's backend. Generic
    // OpenAI-compatible bases keep their normal /v1/files endpoint.
    if base.ends_with("/backend-api/codex")
        && (path.split('?').next() == Some("/v1/files") || path.starts_with("/v1/files/"))
    {
        return format!("{}{}", base.trim_end_matches("/codex"), path.trim_start_matches("/v1"));
    }
    if base.contains("/backend-api/codex") && path.starts_with("/v1/") {
        format!("{}{}", base, path.trim_start_matches("/v1"))
    } else if base.ends_with("/v1") && path.starts_with("/v1") {
        format!("{}{}", base.trim_end_matches("/v1"), path)
    } else {
        format!("{base}{path}")
    }
}

/// Validate and normalize the Codex client version used in wire headers.
pub fn normalize_codex_client_version(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_CODEX_CLIENT_VERSION_LEN {
        return None;
    }
    trimmed
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_'))
        .then(|| trimmed.to_string())
}

/// Build the Codex user-agent value for a normalized client version.
pub fn codex_user_agent(client_version: &str) -> String {
    format!("{DEFAULT_CODEX_WIRE_ORIGINATOR}/{client_version}")
}

/// Detect whether an upstream base URL points at an Azure OpenAI deployment.
///
/// Azure's `/responses` surface differs from chatgpt.com (notably it persists
/// responses, so `store` must be `true`). Recognizes the common Azure hostname
/// markers case-insensitively so callers can branch on those semantics.
pub fn is_azure_responses_upstream_base(base_url: &str) -> bool {
    let base_url = base_url.to_ascii_lowercase();
    const AZURE_MARKERS: [&str; 6] = [
        "openai.azure.",
        "cognitiveservices.azure.",
        "aoai.azure.",
        "azure-api.",
        "azurefd.",
        "windows.net/openai",
    ];
    AZURE_MARKERS.iter().any(|marker| base_url.contains(marker))
}
/// Normalize one user-facing reasoning effort without guessing future values.
pub fn normalize_reasoning_effort(value: &str) -> Option<String> {
    let value = value.trim().to_ascii_lowercase();
    if value.is_empty() {
        return None;
    }
    Some(match value.as_str() {
        "extra_high" => "xhigh".to_string(),
        "persistent" => "disabled".to_string(),
        _ => value,
    })
}
/// Reject model ids outside the native Codex model namespace.
pub fn normalize_codex_public_model(
    request_body: Bytes,
    model: Option<String>,
) -> CodexGatewayResult<(Bytes, Option<String>)> {
    let Some(model) = model else {
        return Ok((request_body, None));
    };
    if model.starts_with("gpt-") || model == "codex-auto-review" {
        return Ok((request_body, Some(model)));
    }
    Err(bad_request(&format!("unsupported Codex model `{model}`")))
}
/// Strip a `/responses` request body down to the upstream-supported fields.
///
/// Retains only the allow-listed top-level keys for the given path, dropping
/// anything else the client sent (the upstream rejects unknown fields). The
/// allow-list differs between `/v1/responses` and `/v1/responses/compact`; any
/// other path is left untouched.
pub fn filter_responses_request_fields(path: &str, root: &mut Map<String, Value>) {
    root.retain(|key, _| match path {
        "/v1/responses" => is_http_responses_field(key),
        "/v1/responses/compact" => is_compact_responses_field(key),
        _ => true,
    });
}
/// Structurally validate a `/responses` request before it leaves the gateway.
///
/// No-op for non-`/responses` paths. For `/v1/responses` it checks that any
/// JSON-object input messages are well formed. For other `/responses` paths
/// (e.g. `/compact`) it additionally validates tool-call/tool-result pairing in
/// the conversation history. Returns a `400` on the first violation.
pub fn validate_responses_request(path: &str, root: &Map<String, Value>) -> CodexGatewayResult<()> {
    if !path.starts_with("/v1/responses") {
        return Ok(());
    }

    validate_json_object_input_messages(root)?;
    if path == "/v1/responses" {
        return Ok(());
    }
    validate_tool_call_history(root)?;
    Ok(())
}

/// Reject a Responses request that has no prompt source before account routing.
///
/// The upstream accepts a fresh `input` or an explicit continuation anchor. An
/// empty adapted chat history is neither, and must not consume an account just
/// to receive a deterministic `400` from upstream.
pub fn validate_responses_prompt_source(
    path: &str,
    root: &Map<String, Value>,
) -> CodexGatewayResult<()> {
    if path != "/v1/responses" {
        return Ok(());
    }

    let has_input = match root.get("input") {
        Some(Value::String(value)) => !value.trim().is_empty(),
        Some(Value::Array(values)) => !values.is_empty(),
        Some(Value::Object(value)) => !value.is_empty(),
        _ => false,
    };
    let has_continuation = ["previous_response_id", "prompt", "conversation_id"]
        .iter()
        .any(|field| match root.get(*field) {
            Some(Value::String(value)) => !value.trim().is_empty(),
            Some(Value::Object(value)) => !value.is_empty(),
            _ => false,
        });
    if has_input || has_continuation {
        return Ok(());
    }

    Err(bad_request(
        "responses request requires non-empty `input`, `previous_response_id`, `prompt`, or \
         `conversation_id`",
    ))
}
pub(super) fn validate_responses_stream_options(
    root: &Map<String, Value>,
) -> CodexGatewayResult<()> {
    let Some(stream_options) = root.get("stream_options") else {
        return Ok(());
    };
    let Some(stream_options) = stream_options.as_object() else {
        return Err(bad_request("responses stream_options must be an object"));
    };
    if stream_options.len() != 1
        || stream_options
            .get("reasoning_summary_delivery")
            .and_then(Value::as_str)
            != Some("sequential_cutoff")
    {
        return Err(bad_request(
            "responses stream_options only supports reasoning_summary_delivery=sequential_cutoff",
        ));
    }
    Ok(())
}
fn normalize_codex_input_message_roles(root: &mut Map<String, Value>) {
    let Some(input) = root.get_mut("input") else {
        return;
    };
    normalize_codex_input_message_roles_value(input);
}
fn normalize_codex_input_message_roles_value(value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                normalize_codex_input_message_roles_value(item);
            }
        },
        Value::Object(obj)
            if obj.get("type").and_then(Value::as_str) == Some("message")
                && obj.get("role").and_then(Value::as_str) == Some("system") =>
        {
            obj.insert("role".to_string(), Value::String("developer".to_string()));
        },
        _ => {},
    }
}
fn validate_json_object_input_messages(root: &Map<String, Value>) -> CodexGatewayResult<()> {
    let format_type = root
        .get("text")
        .and_then(Value::as_object)
        .and_then(|text| text.get("format"))
        .and_then(Value::as_object)
        .and_then(|format| format.get("type"))
        .and_then(Value::as_str);
    if format_type != Some("json_object") {
        return Ok(());
    }

    if responses_input_messages_contain_json_keyword(root.get("input")) {
        return Ok(());
    }

    Err(bad_request(
        "responses text.format.type `json_object` requires at least one input message containing \
         `json`",
    ))
}
fn responses_input_messages_contain_json_keyword(input: Option<&Value>) -> bool {
    let Some(input) = input else {
        return false;
    };
    match input {
        Value::String(text) => text_contains_json_keyword(text),
        Value::Array(items) => items.iter().any(response_input_item_contains_json_keyword),
        Value::Object(_) => response_input_item_contains_json_keyword(input),
        _ => false,
    }
}
fn response_input_item_contains_json_keyword(item: &Value) -> bool {
    let Some(obj) = item.as_object() else {
        return false;
    };
    if obj.get("type").and_then(Value::as_str) != Some("message") {
        return false;
    }
    obj.get("content")
        .is_some_and(response_content_contains_json_keyword)
}
fn response_content_contains_json_keyword(value: &Value) -> bool {
    match value {
        Value::String(text) => text_contains_json_keyword(text),
        Value::Array(items) => items.iter().any(response_content_contains_json_keyword),
        Value::Object(obj) => {
            obj.get("content")
                .is_some_and(response_content_contains_json_keyword)
                || obj
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(text_contains_json_keyword)
        },
        _ => false,
    }
}
fn text_contains_json_keyword(text: &str) -> bool {
    text.to_ascii_lowercase().contains("json")
}
fn validate_tool_call_history(root: &Map<String, Value>) -> CodexGatewayResult<()> {
    let Some(input) = root.get("input") else {
        return Ok(());
    };
    let items = match input {
        Value::Array(items) => items.iter().collect::<Vec<_>>(),
        Value::Object(_) => vec![input],
        _ => return Ok(()),
    };
    let mut seen_calls = BTreeSet::new();
    let mut pending_calls = BTreeSet::new();
    let mut seen_outputs = BTreeSet::new();

    for (index, item) in items.iter().enumerate() {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let item_type = obj.get("type").and_then(Value::as_str).unwrap_or_default();
        match item_type {
            "function_call" | "custom_tool_call" => {
                let call_id =
                    extract_non_empty_string(obj.get("call_id").or_else(|| obj.get("id")))
                        .ok_or_else(|| {
                            bad_request(&format!(
                                "responses input item {index} ({item_type}) is missing call_id"
                            ))
                        })?;
                if !seen_calls.insert(call_id.to_string()) {
                    return Err(bad_request(&format!(
                        "responses input contains duplicate function call `{call_id}`"
                    )));
                }
                pending_calls.insert(call_id.to_string());
            },
            "function_call_output" | "custom_tool_call_output" => {
                let call_id = extract_non_empty_string(obj.get("call_id")).ok_or_else(|| {
                    bad_request(&format!(
                        "responses input item {index} ({item_type}) is missing call_id"
                    ))
                })?;
                if !seen_outputs.insert(call_id.to_string()) {
                    return Err(bad_request(&format!(
                        "responses input contains duplicate tool output for function call \
                         `{call_id}`"
                    )));
                }
                if pending_calls.remove(call_id) {
                    continue;
                }
                return Err(bad_request(&format!(
                    "responses input contains tool output for unknown function call `{call_id}`"
                )));
            },
            _ => {},
        }
    }

    if let Some(call_id) = pending_calls.into_iter().next() {
        return Err(bad_request(&format!("No tool output found for function call {call_id}")));
    }

    Ok(())
}
/// Fill defaults and normalize request shape for upstream responses endpoints.
pub fn normalize_responses_request(
    path: &str,
    root: &mut serde_json::Map<String, Value>,
    thread_anchor: Option<&str>,
) {
    normalize_codex_input_message_roles(root);

    if root
        .get("instructions")
        .and_then(Value::as_str)
        .is_some_and(|value| value.trim().is_empty())
        || matches!(root.get("instructions"), Some(Value::Null))
    {
        root.remove("instructions");
    }
    if path == "/v1/responses/compact" {
        root.insert("store".to_string(), Value::Bool(false));
    }
    if matches!(path, "/v1/responses" | "/v1/responses/compact") {
        root.entry("instructions".to_string())
            .or_insert_with(|| Value::String(codex_default_instructions().to_string()));
    }
    root.entry("tools".to_string())
        .or_insert_with(|| Value::Array(Vec::new()));

    if path == "/v1/responses" {
        root.entry("include".to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
    }

    let has_non_empty_tools = root
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|items| !items.is_empty());
    if !has_non_empty_tools {
        // `parallel_tool_calls` is a per-request caller preference. Only supply
        // the harmless no-tools default; never replace an explicit value here.
        root.entry("parallel_tool_calls".to_string())
            .or_insert(Value::Bool(false));
    }

    if matches!(path, "/v1/responses" | "/v1/responses/compact") {
        if let Some(thread_anchor) = thread_anchor
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let needs_prompt_cache_key = root
                .get("prompt_cache_key")
                .and_then(Value::as_str)
                .map(str::trim)
                .is_none_or(|value| value.is_empty());
            if needs_prompt_cache_key {
                root.insert(
                    "prompt_cache_key".to_string(),
                    Value::String(thread_anchor.to_string()),
                );
            }
        }
    }

    if let Some(input) = root.get_mut("input") {
        match input {
            Value::String(text) => {
                let mut content = serde_json::Map::new();
                content.insert("type".to_string(), Value::String("input_text".to_string()));
                content.insert("text".to_string(), Value::String(text.clone()));

                let mut message = serde_json::Map::new();
                message.insert("type".to_string(), Value::String("message".to_string()));
                message.insert("role".to_string(), Value::String("user".to_string()));
                message.insert("content".to_string(), Value::Array(vec![Value::Object(content)]));
                *input = Value::Array(vec![Value::Object(message)]);
            },
            Value::Object(_) => {
                *input = Value::Array(vec![input.clone()]);
            },
            _ => {},
        }
    }

    if path == "/v1/responses" {
        let has_reasoning = root.contains_key("reasoning");
        let include = root
            .entry("include".to_string())
            .or_insert_with(|| Value::Array(Vec::new()));
        if !include.is_array() {
            *include = Value::Array(Vec::new());
        }
        if has_reasoning {
            let include_array = include
                .as_array_mut()
                .expect("include array just initialized");
            if !include_array.iter().any(|value| {
                value
                    .as_str()
                    .map(|item| item == "reasoning.encrypted_content")
                    .unwrap_or(false)
            }) {
                include_array.push(Value::String("reasoning.encrypted_content".to_string()));
            }
        }
        if let Some(service_tier) = root.get_mut("service_tier") {
            if service_tier
                .as_str()
                .is_some_and(|raw| raw.eq_ignore_ascii_case("fast"))
            {
                *service_tier = Value::String("priority".to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_upstream_url_helpers_cover_backend_and_v1_bases() {
        assert_eq!(
            normalize_upstream_base_url("https://chatgpt.com"),
            DEFAULT_CODEX_UPSTREAM_BASE_URL
        );
        assert_eq!(
            compute_codex_upstream_url(DEFAULT_CODEX_UPSTREAM_BASE_URL, "/v1/responses"),
            "https://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(
            compute_codex_upstream_url("https://api.example.com/v1", "/v1/responses"),
            "https://api.example.com/v1/responses"
        );
        assert_eq!(normalize_codex_client_version(" 0.142.0 "), Some("0.142.0".to_string()));
        assert_eq!(normalize_codex_client_version("bad version"), None);
        assert_eq!(codex_user_agent("0.142.0"), "codex_cli_rs/0.142.0");
    }

    #[test]
    fn response_field_filter_matches_http_and_compact_wire_contracts() {
        let mut http = serde_json::json!({
            "model": "gpt-5.5",
            "input": [],
            "previous_response_id": "resp_1",
            "stream_options": {"reasoning_summary_delivery": "sequential_cutoff"}
        })
        .as_object()
        .expect("HTTP request object")
        .clone();
        filter_responses_request_fields("/v1/responses", &mut http);
        assert!(!http.contains_key("previous_response_id"));
        assert!(http.contains_key("stream_options"));

        let mut compact = serde_json::json!({
            "model": "gpt-5.5",
            "input": [],
            "stream_options": {"reasoning_summary_delivery": "sequential_cutoff"}
        })
        .as_object()
        .expect("compact request object")
        .clone();
        filter_responses_request_fields("/v1/responses/compact", &mut compact);
        assert!(!compact.contains_key("stream_options"));
    }
}
