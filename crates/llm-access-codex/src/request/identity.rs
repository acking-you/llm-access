//! Per-request identity takes precedence over connection compatibility headers.

use http::{HeaderMap, HeaderValue};
use serde_json::Value;

use super::{
    encode_codex_turn_metadata_header, resolve_codex_session, resolve_codex_thread_id,
    session::{resolve_codex_forked_from_thread_id, ResolvedCodexSession},
    validate_codex_identity_headers,
};
use crate::error::{bad_request, internal_error, CodexGatewayResult};

const TURN_METADATA: &str = "x-codex-turn-metadata";
const PARENT_THREAD: &str = "x-codex-parent-thread-id";

/// Client-owned conversation identity, independent of cache keys and response
/// IDs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CodexRequestIdentity {
    /// Session identity used by the calling thread.
    pub session: Option<ResolvedCodexSession>,
    /// Current thread, which may differ from its root session.
    pub thread_id: Option<String>,
    /// Parent thread used to inherit the account, never a response ID.
    pub parent_thread_id: Option<String>,
    /// Thread from which the current conversation was forked.
    pub forked_from_thread_id: Option<String>,
}

/// Resolve HTTP and WebSocket metadata using the same request-scoped contract.
/// A reused WebSocket can carry newer metadata than its handshake. Only the
/// routing projection is overlaid; the client's body and wire identity stay
/// intact.
pub fn resolve_codex_request_identity(
    headers: &HeaderMap,
    body: Option<&Value>,
) -> CodexGatewayResult<CodexRequestIdentity> {
    validate_codex_identity_headers(headers)?;
    let mut projected = headers.clone();
    if let Some(metadata) = body
        .and_then(|body| body.get("client_metadata"))
        .filter(|value| !value.is_null())
    {
        let metadata = metadata
            .as_object()
            .ok_or_else(|| bad_request("responses client_metadata must be an object"))?;
        if let Some(raw) = metadata.get(TURN_METADATA) {
            let raw = raw.as_str().ok_or_else(|| {
                bad_request("client_metadata x-codex-turn-metadata must be a JSON string")
            })?;
            let value: Value = serde_json::from_str(raw).map_err(|_| {
                bad_request("client_metadata x-codex-turn-metadata must be valid JSON")
            })?;
            // Flat and nested body metadata describe the same identity;
            // unlike the session-id cache-routing header they must agree.
            for field in ["session_id", "thread_id"] {
                if let (Some(direct), Some(nested)) = (metadata.get(field), value.get(field)) {
                    if direct != nested {
                        return Err(bad_request(&format!(
                            "conflicting Codex identity values for client_metadata {field}"
                        )));
                    }
                }
            }
            for (field, aliases) in [
                ("session_id", &["session-id", "session_id"][..]),
                ("thread_id", &["thread-id", "thread_id"][..]),
                ("parent_thread_id", &[PARENT_THREAD][..]),
            ] {
                if value.get(field).is_some() {
                    for alias in aliases {
                        projected.remove(*alias);
                    }
                }
            }
            // Body metadata is UTF-8 and may contain the full tool inventory.
            // Even this local routing projection must use the slim ASCII
            // header contract before passing through header validation.
            projected.insert(TURN_METADATA, turn_metadata_header(&value)?);
        }
        for (field, canonical, alias) in [
            ("session_id", "session-id", "session_id"),
            ("thread_id", "thread-id", "thread_id"),
            (PARENT_THREAD, PARENT_THREAD, PARENT_THREAD),
        ] {
            if let Some(value) = metadata.get(field) {
                let value = value.as_str().ok_or_else(|| {
                    bad_request(&format!("client_metadata {field} must be a string"))
                })?;
                projected.remove(alias);
                projected.insert(canonical, identity_header(value)?);
                // Request-scoped direct metadata also supersedes the nested
                // handshake value. Conflicts within the body remain errors.
                if !metadata.contains_key(TURN_METADATA) {
                    if let Some(raw) = projected
                        .get(TURN_METADATA)
                        .and_then(|value| value.to_str().ok())
                    {
                        let mut turn: Value = serde_json::from_str(raw)
                            .map_err(|_| bad_request("invalid Codex turn metadata"))?;
                        if let Some(turn) = turn.as_object_mut() {
                            turn.remove(if field == PARENT_THREAD {
                                "parent_thread_id"
                            } else {
                                field
                            });
                        }
                        projected.insert(TURN_METADATA, turn_metadata_header(&turn)?);
                    }
                }
            }
        }
    }
    validate_codex_identity_headers(&projected)?;
    let turn_metadata = projected
        .get(TURN_METADATA)
        .and_then(|raw| raw.to_str().ok())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let parent_thread_id = projected
        .get(PARENT_THREAD)
        .and_then(|value| value.to_str().ok())
        .or_else(|| turn_metadata.as_ref()?.get("parent_thread_id")?.as_str())
        .map(|value| value.trim().to_string());
    Ok(CodexRequestIdentity {
        session: resolve_codex_session(&projected),
        thread_id: resolve_codex_thread_id(&projected),
        parent_thread_id,
        forked_from_thread_id: resolve_codex_forked_from_thread_id(&projected),
    })
}

fn identity_header(value: &str) -> CodexGatewayResult<HeaderValue> {
    HeaderValue::from_str(value)
        .map_err(|_| bad_request("Codex identity metadata must be valid HTTP header text"))
}

fn turn_metadata_header(value: &Value) -> CodexGatewayResult<HeaderValue> {
    let turn = value.as_object().ok_or_else(|| {
        bad_request("client_metadata x-codex-turn-metadata must be a JSON object")
    })?;
    let encoded = encode_codex_turn_metadata_header(turn)
        .map_err(|error| internal_error("encode Codex turn header", error))?;
    identity_header(&encoded)
}
