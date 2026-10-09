//! Resolve explicit Codex session identity.
//!
//! Explicit session and thread identifiers are conversation state owned by the
//! client. CPA-derived request identities are added later by the request
//! adapter and kept distinct from explicit client state.

use axum::http::HeaderMap;
use serde_json::Value;

use super::extract_header_value;
use crate::{
    error::{bad_request, CodexGatewayResult},
    types::CodexResolvedSessionSource,
};

const SESSION_METADATA_HEADER: &str = "x-codex-turn-metadata";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCodexSession {
    pub id: String,
    pub source: CodexResolvedSessionSource,
}

impl ResolvedCodexSession {
    fn explicit(id: String, source: CodexResolvedSessionSource) -> Self {
        Self {
            id,
            source,
        }
    }
}

#[derive(Default)]
struct CodexTurnMetadataHeader {
    session_id: Option<String>,
    thread_id: Option<String>,
    forked_from_thread_id: Option<String>,
}

pub(super) fn resolve_codex_forked_from_thread_id(headers: &HeaderMap) -> Option<String> {
    parse_codex_turn_metadata_header(headers).forked_from_thread_id
}

/// Resolve a normalized explicit session or thread identity from request
/// headers.
pub fn resolve_codex_session(headers: &HeaderMap) -> Option<ResolvedCodexSession> {
    explicit_session(headers)
}

/// Resolve the concrete source thread independently from the root session.
///
/// Official Codex requests carry both values for subagents. Callers that spawn
/// a Guardian child need the thread id for parent metadata and cache scoping,
/// while continuing to send the root session id separately.
pub fn resolve_codex_thread_id(headers: &HeaderMap) -> Option<String> {
    first_header_value(headers, &["thread_id", "thread-id"])
        .or_else(|| parse_codex_turn_metadata_header(headers).thread_id)
}

/// Reject unsafe explicit identity values before any upstream request.
pub fn validate_codex_identity_headers(headers: &HeaderMap) -> CodexGatewayResult<()> {
    let session_id = validated_identity_header(headers, "session-id")?;
    let legacy_session_id = validated_identity_header(headers, "session_id")?;
    reject_conflicting_identity("session-id", session_id, legacy_session_id)?;
    let thread_id = validated_identity_header(headers, "thread-id")?;
    let legacy_thread_id = validated_identity_header(headers, "thread_id")?;
    reject_conflicting_identity("thread-id", thread_id, legacy_thread_id)?;
    let parent_thread = validated_identity_header(headers, "x-codex-parent-thread-id")?;
    validated_identity_header(headers, "x-client-request-id")?;

    let Some(raw_metadata) = headers.get(SESSION_METADATA_HEADER) else {
        return Ok(());
    };
    let raw_metadata = raw_metadata
        .to_str()
        .map_err(|_| bad_request("x-codex-turn-metadata must be valid ASCII JSON"))?;
    let metadata = serde_json::from_str::<Value>(raw_metadata)
        .map_err(|_| bad_request("x-codex-turn-metadata must be valid JSON"))?;
    let metadata = metadata
        .as_object()
        .ok_or_else(|| bad_request("x-codex-turn-metadata must be a JSON object"))?;
    for name in ["session_id", "thread_id", "forked_from_thread_id", "parent_thread_id"] {
        let Some(value) = metadata.get(name) else {
            continue;
        };
        let value = value.as_str().and_then(normalize_explicit_id);
        if value.is_none() {
            return Err(invalid_identity_error(&format!("x-codex-turn-metadata `{name}`")));
        }
    }
    // Responses session-id is a cache-routing header. Ephemeral root
    // forks deliberately reuse their parent's value while metadata retains
    // the new session identity. Only aliases of the same field must match.
    let metadata_thread = metadata
        .get("thread_id")
        .and_then(Value::as_str)
        .and_then(normalize_explicit_id);
    let direct_thread = thread_id.or(legacy_thread_id);
    reject_conflicting_identity(
        "thread-id and x-codex-turn-metadata thread_id",
        direct_thread,
        metadata_thread,
    )?;
    reject_conflicting_identity(
        "x-codex-parent-thread-id and x-codex-turn-metadata parent_thread_id",
        parent_thread,
        metadata
            .get("parent_thread_id")
            .and_then(Value::as_str)
            .and_then(normalize_explicit_id),
    )?;
    Ok(())
}

fn validated_identity_header<'a>(
    headers: &'a HeaderMap,
    name: &str,
) -> CodexGatewayResult<Option<&'a str>> {
    let Some(value) = headers.get(name) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .ok()
        .and_then(normalize_explicit_id)
        .ok_or_else(|| invalid_identity_error(&format!("Codex identity header `{name}`")))?;
    Ok(Some(value))
}

fn reject_conflicting_identity(
    name: &str,
    first: Option<&str>,
    second: Option<&str>,
) -> CodexGatewayResult<()> {
    if matches!((first, second), (Some(first), Some(second)) if first != second) {
        return Err(bad_request(&format!("conflicting Codex identity values for {name}")));
    }
    Ok(())
}

fn invalid_identity_error(name: &str) -> crate::error::CodexGatewayError {
    bad_request(&format!("{name} must be a printable, non-empty string of at most 256 bytes"))
}

fn normalize_explicit_id(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control))
        .then_some(value)
}

fn explicit_session(headers: &HeaderMap) -> Option<ResolvedCodexSession> {
    let metadata = parse_codex_turn_metadata_header(headers);
    if let Some(value) = metadata.session_id {
        return Some(ResolvedCodexSession::explicit(
            value,
            CodexResolvedSessionSource::MetadataSessionId,
        ));
    }
    if let Some(value) = first_header_value(headers, &["session_id", "session-id"]) {
        return Some(ResolvedCodexSession::explicit(
            value,
            CodexResolvedSessionSource::HeaderSessionId,
        ));
    }
    if let Some(value) = first_header_value(headers, &["thread_id", "thread-id"]) {
        return Some(ResolvedCodexSession::explicit(
            value,
            CodexResolvedSessionSource::HeaderThreadId,
        ));
    }
    if let Some(value) = metadata.thread_id {
        return Some(ResolvedCodexSession::explicit(
            value,
            CodexResolvedSessionSource::MetadataThreadId,
        ));
    }
    None
}

fn parse_codex_turn_metadata_header(headers: &HeaderMap) -> CodexTurnMetadataHeader {
    let Some(raw) = extract_header_value(headers, SESSION_METADATA_HEADER) else {
        return CodexTurnMetadataHeader::default();
    };
    let Ok(value) = serde_json::from_str::<Value>(&raw) else {
        return CodexTurnMetadataHeader::default();
    };
    CodexTurnMetadataHeader {
        session_id: json_string_field(&value, "session_id"),
        thread_id: json_string_field(&value, "thread_id"),
        forked_from_thread_id: json_string_field(&value, "forked_from_thread_id"),
    }
}

fn first_header_value(headers: &HeaderMap, names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| extract_header_value(headers, name))
        .and_then(|value| normalize_explicit_id(&value).map(ToString::to_string))
}

fn json_string_field(value: &Value, name: &str) -> Option<String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .and_then(normalize_explicit_id)
        .map(ToString::to_string)
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn resolves_only_normalized_explicit_identity() {
        let mut headers = HeaderMap::new();
        headers.insert("session-id", HeaderValue::from_static("  session-a  "));
        let resolved = resolve_codex_session(&headers).expect("explicit session should resolve");
        assert_eq!(resolved.id, "session-a");

        assert!(resolve_codex_session(&HeaderMap::new()).is_none());
    }

    #[test]
    fn rejects_malformed_or_conflicting_identity() {
        let mut headers = HeaderMap::new();
        headers.insert(SESSION_METADATA_HEADER, HeaderValue::from_static("not-json"));
        assert!(validate_codex_identity_headers(&headers).is_err());

        headers.insert(
            SESSION_METADATA_HEADER,
            HeaderValue::from_static(r#"{"session_id":"metadata-session"}"#),
        );
        headers.insert("session-id", HeaderValue::from_static("parent-cache"));
        validate_codex_identity_headers(&headers)
            .expect("fork cache routing may differ from identity");
        assert_eq!(
            resolve_codex_session(&headers)
                .expect("valid protocol regression fixture")
                .id,
            "metadata-session"
        );
        headers.insert("session_id", HeaderValue::from_static("conflicting-alias"));
        assert!(validate_codex_identity_headers(&headers).is_err());
    }

    #[test]
    fn accepts_matching_official_identity_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("session-id", HeaderValue::from_static("session-a"));
        headers.insert("thread-id", HeaderValue::from_static("thread-a"));
        headers.insert(
            SESSION_METADATA_HEADER,
            HeaderValue::from_static(
                r#"{"session_id":"session-a","thread_id":"thread-a","turn_id":"turn-a"}"#,
            ),
        );
        validate_codex_identity_headers(&headers).expect("matching official headers are valid");
        assert_eq!(resolve_codex_thread_id(&headers).as_deref(), Some("thread-a"));
    }
}
