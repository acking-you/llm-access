//! Stable session identity for Anthropic Messages and OpenAI Responses.

use http::HeaderMap;
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::http::header_text;
use crate::{anthropic::schema::MessagesRequest, project};

/// Claude Code sends `X-Claude-Code-Session-Id`. grok-build's Messages client
/// sends `x-grok-session-id` / `x-grok-conv-id` instead. Without those, every
/// grok chat hashed to the same fallback live slot and 409'd each other.
const CLAUDE_SESSION_ID_HEADERS: &[&str] = &[
    "x-claude-code-session-id",
    "x-grok-conv-id",
    "x-grok-session-id",
    "x-session-id",
    "anthropic-session-id",
    "session-id",
    "session_id",
];

pub(super) struct ResolvedSessionId {
    pub(super) session_id: String,
    pub(super) fallback: bool,
}

/// Resolve client session headers with the same priority at both HTTP
/// boundaries.
pub fn session_id_from_headers(headers: &HeaderMap) -> Option<String> {
    CLAUDE_SESSION_ID_HEADERS
        .iter()
        .find_map(|name| header_text(headers, name))
}

pub(super) fn resolve_session_id(
    header_session_id: Option<String>,
    body: &MessagesRequest,
) -> ResolvedSessionId {
    if let Some(session_id) = header_session_id.filter(|id| !id.is_empty()).or_else(|| {
        body.extra
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
    }) {
        return ResolvedSessionId {
            session_id,
            fallback: false,
        };
    }
    ResolvedSessionId {
        session_id: derive_fallback_session_id(body),
        fallback: true,
    }
}

/// grok-build's Responses client puts `x_grok_conv_id` on `prompt_cache_key`
/// even when the `x-grok-*` headers are empty. Without a session, Cursor
/// skips live BiDi (`no_session`), XML/tool steal never runs, and the model
/// narrates the same "restore native tools / fan-out" turn until grok retries.
pub fn responses_session_id_from_body(body: &Value) -> Option<String> {
    body.get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub(super) fn resolve_responses_session_id(
    headers: &http::HeaderMap,
    body: &Value,
    messages: Option<&MessagesRequest>,
) -> ResolvedSessionId {
    if let Some(session_id) =
        session_id_from_headers(headers).or_else(|| responses_session_id_from_body(body))
    {
        return ResolvedSessionId {
            session_id,
            fallback: false,
        };
    }
    ResolvedSessionId {
        session_id: derive_fallback_session_id_from_responses(body, messages),
        fallback: true,
    }
}

pub(super) fn derive_fallback_session_id(body: &MessagesRequest) -> String {
    hash_fallback_session(
        metadata_user_id(body).unwrap_or(""),
        &working_directory_from_body(body).unwrap_or_default(),
        &first_user_message_fingerprint(body),
    )
}

fn derive_fallback_session_id_from_responses(
    body: &Value,
    messages: Option<&MessagesRequest>,
) -> String {
    let user_id = responses_metadata_user_id(body)
        .or_else(|| messages.and_then(metadata_user_id))
        .unwrap_or("");
    let cwd = messages
        .and_then(working_directory_from_body)
        .or_else(|| crate::project::cwd_from_system(body.get("instructions")))
        .unwrap_or_default();
    let first_user = messages
        .map(first_user_message_fingerprint)
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| first_user_text_from_responses_input(body));
    hash_fallback_session(user_id, &cwd, &first_user)
}

fn hash_fallback_session(user_id: &str, cwd: &str, first_user: &str) -> String {
    // Claude Desktop gateway health probes omit the session header, metadata,
    // working directory, and user content. A deterministic hash for that fully
    // empty identity makes every probe share one Cursor live slot; a cancelled
    // probe can then poison later checks with "live run is already active".
    // Preserve stable hashing for real headerless conversations, but isolate
    // context-free probes per request.
    let is_desktop_probe = first_user.is_empty() || first_user == ".";
    if user_id.is_empty() && cwd.is_empty() && is_desktop_probe {
        return format!("ccp-probe-{}", Uuid::new_v4().simple());
    }
    let mut hasher = Sha256::new();
    hasher.update(user_id.as_bytes());
    hasher.update([0]);
    hasher.update(cwd.as_bytes());
    hasher.update([0]);
    hasher.update(first_user.as_bytes());
    format!("ccp-fb-{:x}", hasher.finalize())
}

/// Scope every managed continuation to the authenticated key before it enters
/// process-wide live-run, tool-bridge, or checkpoint registries. Upstream
/// accounts are intentionally shared by multiple keys, so account identity
/// alone is not a tenant boundary.
pub(super) fn scope_managed_session_id(session_id: String, key_id: Option<&str>) -> String {
    let Some(key_id) = key_id.map(str::trim).filter(|value| !value.is_empty()) else {
        return session_id;
    };
    let mut hasher = Sha256::new();
    hasher.update(b"llm-access-cursor-session:v1\0");
    hasher.update(
        u64::try_from(key_id.len())
            .unwrap_or(u64::MAX)
            .to_be_bytes(),
    );
    hasher.update(key_id.as_bytes());
    hasher.update(
        u64::try_from(session_id.len())
            .unwrap_or(u64::MAX)
            .to_be_bytes(),
    );
    hasher.update(session_id.as_bytes());
    format!("ccp-managed-{:x}", hasher.finalize())
}

fn first_user_message_fingerprint(body: &MessagesRequest) -> String {
    body.messages
        .iter()
        .filter(|message| message.role.eq_ignore_ascii_case("user"))
        .map(|message| fingerprint_message_content(&message.content))
        .find(|text| !text.is_empty())
        .unwrap_or_default()
}

fn fingerprint_message_content(content: &Value) -> String {
    match content {
        serde_json::Value::String(text) => text.trim().to_string(),
        serde_json::Value::Array(parts) => {
            if parts.iter().all(part_is_tool_result) {
                return String::new();
            }
            parts
                .iter()
                .filter_map(|part| {
                    part.get("text")
                        .and_then(serde_json::Value::as_str)
                        .or_else(|| part.as_str())
                })
                .collect::<Vec<_>>()
                .join("\n")
                .trim()
                .to_string()
        },
        other => other.to_string(),
    }
}

fn part_is_tool_result(part: &Value) -> bool {
    part.get("type").and_then(Value::as_str) == Some("tool_result")
}

fn first_user_text_from_responses_input(body: &Value) -> String {
    let Some(input) = body.get("input") else {
        return String::new();
    };
    if let Some(text) = input.as_str() {
        return text.trim().to_string();
    }
    let Some(items) = input.as_array() else {
        return String::new();
    };
    for item in items {
        let kind = item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("message");
        if kind != "message" {
            continue;
        }
        let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
        if !role.eq_ignore_ascii_case("user") {
            continue;
        }
        let text = match item.get("content") {
            Some(Value::String(text)) => text.trim().to_string(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|part| {
                    part.get("text")
                        .and_then(Value::as_str)
                        .or_else(|| part.as_str())
                })
                .collect::<Vec<_>>()
                .join("\n")
                .trim()
                .to_string(),
            _ => String::new(),
        };
        if !text.is_empty() {
            return text;
        }
    }
    String::new()
}

pub(super) fn metadata_user_id(body: &MessagesRequest) -> Option<&str> {
    json_metadata_user_id(body.extra.get("metadata")?)
}

fn responses_metadata_user_id(body: &Value) -> Option<&str> {
    json_metadata_user_id(body.get("metadata")?)
}

fn json_metadata_user_id(metadata: &Value) -> Option<&str> {
    metadata
        .get("user_id")
        .or_else(|| metadata.get("userId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

pub(super) fn working_directory_from_body(body: &MessagesRequest) -> Option<String> {
    project::cwd_from_request(
        body.extra.get("system"),
        body.messages.iter().rev().map(|message| &message.content),
    )
}

#[cfg(test)]
mod cache_tests {
    use super::*;
    #[test]
    fn responses_sessions_and_messages_cache_keys_are_stable_and_tenant_scoped() {
        let mut headers = HeaderMap::new();
        headers.insert("session_id", "responses-session".parse().expect("valid test fixture"));
        assert_eq!(session_id_from_headers(&headers).as_deref(), Some("responses-session"));
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({"model":"grok-4.6","messages":[{"role":"user","content":"hello"}],"prompt_cache_key":"cache-session"})).expect("valid test fixture");
        let session = resolve_session_id(None, &request);
        assert!(!session.fallback);
        assert_eq!(session.session_id, "cache-session");
        let a = scope_managed_session_id(session.session_id.clone(), Some("a"));
        let b = scope_managed_session_id(session.session_id, Some("b"));
        assert_ne!(a, b);
        assert_eq!(
            crate::provider::session_route_rotation(Some(&a), 1),
            crate::provider::session_route_rotation(Some(&a), 9)
        );
    }
}
