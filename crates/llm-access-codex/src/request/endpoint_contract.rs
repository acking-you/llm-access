//! Strict contracts for native Codex endpoints outside Responses.

use axum::http::header;
use http::HeaderMap;
use serde_json::{Map, Value};

use crate::error::{bad_request, CodexGatewayResult};

const OPENAI_FILE_UPLOAD_LIMIT_BYTES: u64 = 512 * 1024 * 1024;

pub(super) fn validate_native_endpoint_contract(
    path: &str,
    headers: &HeaderMap,
    body: &[u8],
    json: Option<&Value>,
) -> CodexGatewayResult<()> {
    match path {
        "/v1/alpha/search" => validate_search(json),
        "/v1/memories/trace_summarize" => validate_memories(json),
        "/v1/realtime/calls" | "/v1/live" => validate_realtime_call(headers, body, json),
        "/v1/files" => validate_file_create(json),
        value if is_file_finalize_path(value) => validate_file_finalize(json),
        _ => Ok(()),
    }
}

fn validate_search(json: Option<&Value>) -> CodexGatewayResult<()> {
    let root = require_object(json, "search")?;
    reject_unknown_fields(
        root,
        &["id", "model", "reasoning", "input", "commands", "settings", "max_output_tokens"],
        "search",
    )?;
    require_non_empty_string(root, "id", "search")?;
    require_non_empty_string(root, "model", "search")?;
    if root.get("input").is_some_and(|value| {
        !value.is_string() && value.as_array().is_none_or(|items| items.is_empty())
    }) {
        return Err(bad_request("search `input` must be a string or non-empty array"));
    }
    if root.get("commands").is_some_and(|value| !value.is_object()) {
        return Err(bad_request("search `commands` must be an object"));
    }
    if root.get("settings").is_some_and(|value| !value.is_object()) {
        return Err(bad_request("search `settings` must be an object"));
    }
    Ok(())
}

fn validate_memories(json: Option<&Value>) -> CodexGatewayResult<()> {
    let root = require_object(json, "memories.trace_summarize")?;
    reject_unknown_fields(root, &["model", "traces", "reasoning"], "memories.trace_summarize")?;
    require_non_empty_string(root, "model", "memories.trace_summarize")?;
    let traces = root
        .get("traces")
        .and_then(Value::as_array)
        .filter(|traces| !traces.is_empty())
        .ok_or_else(|| {
            bad_request("memories.trace_summarize requires a non-empty `traces` array")
        })?;
    for (index, trace) in traces.iter().enumerate() {
        let trace = trace
            .as_object()
            .ok_or_else(|| bad_request(&format!("memories trace {index} must be an object")))?;
        reject_unknown_fields(trace, &["id", "metadata", "items"], "memory trace")?;
        require_non_empty_string(trace, "id", "memory trace")?;
        let metadata = trace
            .get("metadata")
            .and_then(Value::as_object)
            .ok_or_else(|| bad_request("memory trace requires object `metadata`"))?;
        reject_unknown_fields(metadata, &["source_path"], "memory trace metadata")?;
        require_non_empty_string(metadata, "source_path", "memory trace metadata")?;
        if !trace.get("items").is_some_and(Value::is_array) {
            return Err(bad_request("memory trace requires array `items`"));
        }
    }
    Ok(())
}

fn validate_realtime_call(
    headers: &HeaderMap,
    body: &[u8],
    json: Option<&Value>,
) -> CodexGatewayResult<()> {
    if body.is_empty() {
        return Err(bad_request("realtime call requires a request body"));
    }
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if content_type.starts_with("application/sdp") {
        return std::str::from_utf8(body)
            .ok()
            .filter(|sdp| !sdp.trim().is_empty())
            .map(|_| ())
            .ok_or_else(|| bad_request("realtime SDP must be non-empty UTF-8"));
    }
    if content_type.starts_with("multipart/form-data;") {
        if !content_type.contains("boundary=") {
            return Err(bad_request("realtime multipart request requires a boundary"));
        }
        return Ok(());
    }
    if content_type.starts_with("application/json") {
        let root = require_object(json, "realtime call")?;
        reject_unknown_fields(root, &["sdp", "session"], "realtime call")?;
        require_non_empty_string(root, "sdp", "realtime call")?;
        if !root.get("session").is_some_and(Value::is_object) {
            return Err(bad_request("realtime call requires object `session`"));
        }
        return Ok(());
    }
    Err(bad_request(
        "realtime call content-type must be application/sdp, multipart/form-data, or \
         application/json",
    ))
}

fn validate_file_create(json: Option<&Value>) -> CodexGatewayResult<()> {
    let root = require_object(json, "file create")?;
    let hosted_context_fields = ["codex_connector_id", "codex_action_name", "codex_model"];
    reject_unknown_fields(
        root,
        &[
            "file_name",
            "file_size",
            "use_case",
            "codex_connector_id",
            "codex_action_name",
            "codex_model",
        ],
        "file create",
    )?;
    require_non_empty_string(root, "file_name", "file create")?;
    let size = root
        .get("file_size")
        .and_then(Value::as_u64)
        .ok_or_else(|| bad_request("file create requires unsigned integer `file_size`"))?;
    if size > OPENAI_FILE_UPLOAD_LIMIT_BYTES {
        return Err(bad_request("file create exceeds the 512 MiB upload limit"));
    }
    if root.get("use_case").and_then(Value::as_str) != Some("codex") {
        return Err(bad_request("file create `use_case` must be `codex`"));
    }
    if hosted_context_fields
        .iter()
        .any(|field| root.contains_key(*field))
    {
        for field in hosted_context_fields {
            require_non_empty_string(root, field, "hosted file create")?;
        }
    }
    Ok(())
}

fn validate_file_finalize(json: Option<&Value>) -> CodexGatewayResult<()> {
    match json {
        None => Ok(()),
        Some(Value::Object(root)) if root.is_empty() => Ok(()),
        _ => Err(bad_request("file finalize body must be an empty JSON object")),
    }
}

fn require_object<'a>(
    json: Option<&'a Value>,
    endpoint: &str,
) -> CodexGatewayResult<&'a Map<String, Value>> {
    json.and_then(Value::as_object)
        .ok_or_else(|| bad_request(&format!("{endpoint} requires a JSON object body")))
}

fn require_non_empty_string(
    root: &Map<String, Value>,
    field: &str,
    endpoint: &str,
) -> CodexGatewayResult<()> {
    if root
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .is_some_and(|value| !value.is_empty())
    {
        Ok(())
    } else {
        Err(bad_request(&format!("{endpoint} requires non-empty string `{field}`")))
    }
}

fn reject_unknown_fields(
    root: &Map<String, Value>,
    allowed: &[&str],
    endpoint: &str,
) -> CodexGatewayResult<()> {
    let mut unknown = root
        .keys()
        .filter(|key| !allowed.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if unknown.is_empty() {
        return Ok(());
    }
    unknown.sort_unstable();
    Err(bad_request(&format!(
        "{endpoint} contains unsupported top-level field(s): {}",
        unknown.join(", ")
    )))
}

fn is_file_finalize_path(path: &str) -> bool {
    path.strip_prefix("/v1/files/")
        .and_then(|value| value.strip_suffix("/uploaded"))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'))
}
