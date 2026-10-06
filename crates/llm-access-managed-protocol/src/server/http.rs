//! HTTP request parsing and header helpers.

use axum::{
    body::Body,
    http::{Request, StatusCode},
    response::Response,
};
use serde_json::{Map, Value};

use crate::{
    anthropic::json_error,
    logging::REDACT_KEYS,
    monitor::MonitorHandle,
    provider::{
        ClaudeCodeAgentHeaders, ManagedRequestContext, PreparedJsonRequest, RequestContext,
    },
};

pub(super) fn header_text(headers: &http::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Read every occurrence of a potentially repeated textual header.
///
/// Anthropic's JavaScript SDK intentionally layers request options by appending
/// headers.  In particular, ToolRunner starts with `BetaToolRunner` and its
/// compaction pass appends `compaction` as a second field.  `HeaderMap::get`
/// exposes only the first value, so using it would silently lose the operation
/// marker depending on which HTTP stack combined the fields.  Preserve order
/// and join with commas (the same representation used by Fetch/undici).
pub(super) fn header_text_all(headers: &http::HeaderMap, name: &str) -> Option<String> {
    let values: Vec<String> = headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    (!values.is_empty()).then(|| values.join(", "))
}

pub(super) fn claude_code_headers_from(headers: &http::HeaderMap) -> ClaudeCodeAgentHeaders {
    ClaudeCodeAgentHeaders {
        agent_id: header_text(headers, "x-claude-code-agent-id"),
        parent_agent_id: header_text(headers, "x-claude-code-parent-agent-id"),
        app: header_text(headers, "x-app"),
    }
}

pub(super) struct RequestContextParts<'a> {
    pub(super) req_id: &'a str,
    pub(super) session_id: Option<String>,
    pub(super) provider: &'a str,
    pub(super) monitor: Option<MonitorHandle>,
    pub(super) managed_context: Option<ManagedRequestContext>,
    pub(super) claude_code: ClaudeCodeAgentHeaders,
    pub(super) hold_http_until_live_open: bool,
}

pub(super) fn request_context(
    headers: &http::HeaderMap,
    parts: RequestContextParts<'_>,
) -> RequestContext {
    RequestContext {
        req_id: parts.req_id.to_string(),
        client_request_id: header_text(headers, "x-grok-req-id"),
        // Anthropic's ToolRunner appends a second helper header for compaction.
        // Preserve every field instead of taking only HeaderMap::get's first.
        stainless_helper: header_text_all(headers, "x-stainless-helper"),
        session_id: parts.session_id,
        provider: parts.provider.to_string(),
        monitor: parts.monitor,
        managed_context: parts.managed_context,
        claude_code: parts.claude_code,
        hold_http_until_live_open: parts.hold_http_until_live_open,
    }
}

pub(super) fn redacted_query(uri: &http::Uri) -> Value {
    let mut out = Map::new();
    let Some(query) = uri.query() else {
        return Value::Object(out);
    };
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let key = key.into_owned();
        let lower = key.to_lowercase();
        let value = if REDACT_KEYS.contains(&lower.as_str()) {
            Value::String(format!("[redacted len={}]", value.len()))
        } else {
            Value::String(value.into_owned())
        };
        out.insert(key, value);
    }
    Value::Object(out)
}

pub(super) async fn read_json_request(
    mut request: Request<Body>,
) -> Result<PreparedJsonRequest, Box<Response>> {
    if let Some(prepared) = request.extensions_mut().remove::<PreparedJsonRequest>() {
        return Ok(prepared);
    }
    let bytes = axum::body::to_bytes(request.into_body(), 64 * 1024 * 1024)
        .await
        .map_err(|error| {
            Box::new(json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                format!("Invalid JSON: {error}"),
            ))
        })?;
    let mut value = serde_json::from_slice(&bytes).map_err(|error| {
        Box::new(json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            format!("Invalid JSON: {error}"),
        ))
    })?;
    let normalization = llm_access_core::client_instructions::normalize(&mut value);
    let bytes = if normalization.changed() {
        bytes::Bytes::from(serde_json::to_vec(&value).expect("JSON value"))
    } else {
        bytes
    };
    Ok(PreparedJsonRequest {
        bytes,
        value,
    })
}
