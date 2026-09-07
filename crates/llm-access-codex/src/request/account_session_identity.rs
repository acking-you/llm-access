//! One account-scoped identity projection for HTTP headers and Responses
//! bodies.
//!
//! ```text
//! original client IDs ──┬─> affinity / moderation (original namespace)
//!                       └─> admission(account, gateway key, root, thread)
//!                                      │
//!                       account-scoped UUIDv5 assignment
//!                         ├─ normal: own root + own thread
//!                         └─ overflow: host root + independent child thread
//!                                      │
//!              headers + client_metadata + turn metadata + prompt_cache_key
//!                                      │
//!                               upstream response
//!                                      │
//!                restore echoed protocol ID fields ──> client
//! ```
//!
//! Fixed account installation identity is normalized before this projection.
//! Response IDs remain upstream-owned; model output is never text-replaced.

use http::{HeaderMap, HeaderValue};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{
    error::{bad_request, internal_error, CodexGatewayResult},
    types::PreparedGatewayRequest,
};

/// Final wire identity assigned after account/session admission.
#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq)]
pub struct CodexAccountSessionIdentity {
    /// Existing or newly admitted root session.
    pub session_id: String,
    /// Independent thread for this client conversation.
    pub thread_id: String,
    /// Mapped immediate parent, when this is a child thread.
    pub parent_thread_id: Option<String>,
    /// Whether the gateway attached this conversation beneath an existing root.
    pub synthetic_subagent: bool,
}

/// Stable per-account node namespace, shared by all references to a node.
pub fn codex_account_node_id(account: &str, owner: &str, node: &str) -> String {
    let name = serde_json::to_string(&["llm-access:codex:node:v1", account, owner, node])
        .expect("string tuple");
    Uuid::new_v5(&Uuid::NAMESPACE_OID, name.as_bytes()).to_string()
}

/// Rewrite only protocol identity, preserving the original client routing
/// state.
pub fn apply_account_session_identity(
    prepared: &mut PreparedGatewayRequest,
    headers: &HeaderMap,
    assignment: &CodexAccountSessionIdentity,
    account: &str,
    owner: &str,
) -> CodexGatewayResult<()> {
    let compact = prepared.upstream_path.split('?').next() == Some("/v1/responses/compact");
    let mut body: Value = serde_json::from_slice(&prepared.request_body)
        .map_err(|_| bad_request("invalid Responses body"))?;
    let root = body
        .as_object_mut()
        .ok_or_else(|| bad_request("Responses body must be an object"))?;
    let original_cache_key = root
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::to_string);
    let metadata = root
        .entry("client_metadata")
        .or_insert_with(|| Value::Object(Map::new()));
    let metadata = metadata
        .as_object_mut()
        .ok_or_else(|| bad_request("Responses client_metadata must be an object"))?;
    let raw_turn = metadata
        .get("x-codex-turn-metadata")
        .and_then(Value::as_str)
        .or_else(|| {
            headers
                .get("x-codex-turn-metadata")
                .and_then(|value| value.to_str().ok())
        });
    let mut turn = raw_turn
        .map(serde_json::from_str::<Map<String, Value>>)
        .transpose()
        .map_err(|_| bad_request("invalid Codex turn metadata"))?
        .unwrap_or_default();
    // Installation normalization runs before this projection. Even clients
    // without turn metadata need the same installation in the newly built turn.
    if let Some(installation) = metadata
        .get("x-codex-installation-id")
        .and_then(Value::as_str)
    {
        turn.insert("installation_id".into(), Value::String(installation.to_string()));
    }
    let mut projected = HeaderMap::new();
    for (field, header, value) in [
        ("session_id", "session-id", &assignment.session_id),
        ("thread_id", "thread-id", &assignment.thread_id),
    ] {
        if let Some(original) = metadata
            .get(field)
            .and_then(Value::as_str)
            .or_else(|| turn.get(field).and_then(Value::as_str))
            .or_else(|| headers.get(header).and_then(|value| value.to_str().ok()))
        {
            prepared
                .account_identity_restore_map
                .insert(format!("{field}:{value}"), original.to_string());
        }
        metadata.insert(field.into(), Value::String(value.clone()));
        turn.insert(field.into(), Value::String(value.clone()));
        projected.insert(
            header,
            HeaderValue::from_str(value)
                .map_err(|error| internal_error("invalid mapped Codex ID", error))?,
        );
    }
    projected.insert(
        "x-client-request-id",
        HeaderValue::from_str(&assignment.thread_id)
            .map_err(|error| internal_error("invalid mapped thread", error))?,
    );
    if let Some(parent) = &assignment.parent_thread_id {
        if let Some(original) = metadata
            .get("x-codex-parent-thread-id")
            .and_then(Value::as_str)
            .or_else(|| turn.get("parent_thread_id").and_then(Value::as_str))
            .or_else(|| {
                headers
                    .get("x-codex-parent-thread-id")
                    .and_then(|value| value.to_str().ok())
            })
        {
            for field in ["parent_thread_id", "x-codex-parent-thread-id"] {
                prepared
                    .account_identity_restore_map
                    .insert(format!("{field}:{parent}"), original.to_string());
            }
        }
        turn.insert("parent_thread_id".into(), Value::String(parent.clone()));
        metadata.insert("x-codex-parent-thread-id".into(), Value::String(parent.clone()));
        projected.insert(
            "x-codex-parent-thread-id",
            HeaderValue::from_str(parent)
                .map_err(|error| internal_error("invalid mapped parent", error))?,
        );
    } else {
        turn.remove("parent_thread_id");
        metadata.remove("x-codex-parent-thread-id");
    }
    if assignment.synthetic_subagent {
        turn.insert("subagent_kind".into(), Value::String("thread_spawn".into()));
        turn.insert("thread_source".into(), Value::String("subagent".into()));
        // This request was not spawned by a client parent turn. Do not invent
        // turn or response ancestry for the selected host.
        for field in [
            "parent_turn_id",
            "root_turn_id",
            "forked_from_thread_id",
            "forked_from_ordinal_exclusive",
        ] {
            turn.remove(field);
            metadata.remove(field);
        }
        metadata.insert("x-openai-subagent".into(), Value::String("collab_spawn".into()));
        projected.insert("x-openai-subagent", HeaderValue::from_static("collab_spawn"));
    } else if let Some(subagent) = metadata
        .get("x-openai-subagent")
        .and_then(Value::as_str)
        .or_else(|| {
            headers
                .get("x-openai-subagent")
                .and_then(|value| value.to_str().ok())
        })
    {
        projected.insert(
            "x-openai-subagent",
            HeaderValue::from_str(subagent).map_err(|_| bad_request("invalid subagent header"))?,
        );
    }
    for field in ["turn_id", "parent_turn_id", "root_turn_id", "forked_from_thread_id"] {
        let original = metadata
            .get(field)
            .and_then(Value::as_str)
            .or_else(|| turn.get(field).and_then(Value::as_str))
            .map(str::to_string);
        if let Some(original) = original {
            let mapped = codex_account_node_id(account, owner, &original);
            prepared
                .account_identity_restore_map
                .insert(format!("{field}:{mapped}"), original);
            turn.insert(field.into(), Value::String(mapped.clone()));
            if metadata.contains_key(field) {
                metadata.insert(field.into(), Value::String(mapped));
            }
        }
    }
    let window = metadata
        .get("x-codex-window-id")
        .and_then(Value::as_str)
        .or_else(|| turn.get("window_id").and_then(Value::as_str))
        .or_else(|| {
            headers
                .get("x-codex-window-id")
                .and_then(|value| value.to_str().ok())
        })
        .map(str::to_string);
    if let Some(original) = window {
        let mapped = original
            .rsplit_once(':')
            .filter(|(_, generation)| generation.parse::<u64>().is_ok())
            .map(|(_, generation)| format!("{}:{generation}", assignment.thread_id))
            .unwrap_or_else(|| codex_account_node_id(account, owner, &original));
        for field in ["window_id", "x-codex-window-id"] {
            prepared
                .account_identity_restore_map
                .insert(format!("{field}:{mapped}"), original.clone());
        }
        metadata.insert("x-codex-window-id".into(), Value::String(mapped.clone()));
        turn.insert("window_id".into(), Value::String(mapped.clone()));
        projected.insert(
            "x-codex-window-id",
            HeaderValue::from_str(&mapped)
                .map_err(|error| internal_error("invalid mapped window", error))?,
        );
    }
    let turn_json = serde_json::to_string(&turn)
        .map_err(|error| internal_error("encode Codex turn metadata", error))?;
    projected.insert(
        "x-codex-turn-metadata",
        HeaderValue::from_str(&turn_json)
            .map_err(|_| bad_request("Codex turn metadata is not valid header text"))?,
    );
    metadata.insert("x-codex-turn-metadata".into(), Value::String(turn_json));
    if let Some(original) = original_cache_key {
        prepared
            .account_identity_restore_map
            .insert(format!("prompt_cache_key:{}", assignment.session_id), original);
    }
    root.insert("prompt_cache_key".into(), Value::String(assignment.session_id.clone()));
    prepared.thread_anchor = Some(assignment.session_id.clone());
    prepared.upstream_session_id = Some(assignment.session_id.clone());
    prepared.upstream_identity_headers = Some(projected);
    if compact {
        return Ok(());
    }
    prepared.request_body = serde_json::to_vec(&body)
        .map_err(|error| internal_error("encode account-scoped Responses request", error))?
        .into();
    Ok(())
}

/// Restore exact echoed protocol identifiers without changing model text or
/// response IDs.
pub fn restore_account_session_identity(
    value: &mut Value,
    restore: &std::collections::BTreeMap<String, String>,
) {
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                if matches!(
                    key.as_str(),
                    "prompt_cache_key"
                        | "session_id"
                        | "thread_id"
                        | "parent_thread_id"
                        | "turn_id"
                        | "parent_turn_id"
                        | "root_turn_id"
                        | "forked_from_thread_id"
                        | "window_id"
                        | "x-codex-window-id"
                        | "x-codex-parent-thread-id"
                ) {
                    if let Some(original) = value
                        .as_str()
                        .and_then(|id| restore.get(&format!("{key}:{id}")))
                    {
                        *value = Value::String(original.clone());
                    }
                } else if key == "x-codex-turn-metadata" {
                    if let Some(mut turn) = value
                        .as_str()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    {
                        restore_account_session_identity(&mut turn, restore);
                        *value = Value::String(turn.to_string());
                    }
                } else {
                    restore_account_session_identity(value, restore);
                }
            }
        },
        Value::Array(values) => {
            for value in values {
                restore_account_session_identity(value, restore);
            }
        },
        _ => {},
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::types::GatewayResponseAdapter;

    fn prepared(value: Value) -> PreparedGatewayRequest {
        PreparedGatewayRequest {
            original_path: "/v1/responses".into(),
            upstream_path: "/v1/responses".into(),
            method: http::Method::POST,
            client_request_body: Some(value.to_string().into()),
            request_body: value.to_string().into(),
            model: Some("gpt-5.5".into()),
            client_visible_model: None,
            wants_stream: true,
            force_upstream_stream: false,
            content_type: "application/json".into(),
            response_adapter: GatewayResponseAdapter::Responses,
            use_responses_lite: false,
            thread_anchor: Some("cache-original".into()),
            resolved_session_id: Some("client-root".into()),
            resolved_session_source: None,
            upstream_session_id: Some("client-root".into()),
            upstream_identity_headers: None,
            account_identity_restore_map: Default::default(),
            forked_from_thread_id: None,
            affinity_thread_id: Some("client-thread".into()),
            affinity_parent_thread_id: None,
            tool_name_restore_map: Default::default(),
            billable_multiplier: 1,
            last_message_content: None,
        }
    }

    #[test]
    fn projection_preserves_context_and_aligns_all_identity_surfaces() {
        let original = json!({"model":"gpt-5.5", "input":[{"role":"user","content":"independent context"}], "previous_response_id":"resp-own", "prompt_cache_key":"cache-original", "client_metadata": {"session_id":"client-root", "thread_id":"client-thread", "turn_id":"turn-original", "x-codex-window-id":"client-thread:7", "x-codex-turn-metadata": json!({"installation_id":"account-installation", "session_id":"client-root", "thread_id":"client-thread", "turn_id":"turn-original", "window_id":"client-thread:7", "window_number":7, "sandbox":"external"}).to_string()}});
        let mut request = prepared(original.clone());
        let assignment = CodexAccountSessionIdentity {
            session_id: codex_account_node_id("a", "key", "host"),
            thread_id: codex_account_node_id("a", "key", "client-thread"),
            parent_thread_id: Some(codex_account_node_id("a", "key", "host")),
            synthetic_subagent: true,
        };
        apply_account_session_identity(&mut request, &HeaderMap::new(), &assignment, "a", "key")
            .expect("capacity test fixture");
        let body: Value =
            serde_json::from_slice(&request.request_body).expect("capacity test fixture");
        let metadata = &body["client_metadata"];
        let turn: Value = serde_json::from_str(
            metadata["x-codex-turn-metadata"]
                .as_str()
                .expect("capacity test fixture"),
        )
        .expect("capacity test fixture");
        let headers = request
            .upstream_identity_headers
            .as_ref()
            .expect("capacity test fixture");
        assert_eq!(body["input"], original["input"]);
        assert_eq!(body["previous_response_id"], "resp-own");
        assert_eq!(metadata["session_id"], assignment.session_id);
        assert_eq!(metadata["thread_id"], assignment.thread_id);
        assert_eq!(headers["session-id"], assignment.session_id);
        assert_eq!(headers["thread-id"], assignment.thread_id);
        assert_eq!(turn["session_id"], metadata["session_id"]);
        assert_eq!(turn["thread_id"], metadata["thread_id"]);
        assert_eq!(turn["turn_id"], metadata["turn_id"]);
        assert_ne!(turn["turn_id"], "turn-original");
        assert_eq!(turn["window_id"], format!("{}:7", assignment.thread_id));
        assert_eq!(turn["window_number"], 7);
        assert_eq!(turn["sandbox"], "external");
        assert_eq!(turn["subagent_kind"], "thread_spawn");
        assert_eq!(headers["x-openai-subagent"], "collab_spawn");
        assert_eq!(request.resolved_session_id.as_deref(), Some("client-root"));
        assert_eq!(request.affinity_thread_id.as_deref(), Some("client-thread"));
        let mut echo = body;
        restore_account_session_identity(&mut echo, &request.account_identity_restore_map);
        assert_eq!(echo["prompt_cache_key"], "cache-original");
        assert_eq!(echo["client_metadata"]["session_id"], "client-root");
        assert_eq!(echo["client_metadata"]["thread_id"], "client-thread");
        assert_eq!(echo["client_metadata"]["turn_id"], "turn-original");
        assert_eq!(echo["previous_response_id"], "resp-own");
    }

    #[test]
    fn generated_turn_uses_account_installation_and_compact_body_stays_unchanged() {
        let mut request = prepared(
            json!({"input":[], "client_metadata":{"x-codex-installation-id":"account-installation"}}),
        );
        let assignment = CodexAccountSessionIdentity {
            session_id: codex_account_node_id("a", "key", "root"),
            thread_id: codex_account_node_id("a", "key", "thread"),
            parent_thread_id: None,
            synthetic_subagent: false,
        };
        apply_account_session_identity(&mut request, &HeaderMap::new(), &assignment, "a", "key")
            .expect("capacity test fixture");
        let body: Value =
            serde_json::from_slice(&request.request_body).expect("capacity test fixture");
        let turn: Value = serde_json::from_str(
            body["client_metadata"]["x-codex-turn-metadata"]
                .as_str()
                .expect("capacity test fixture"),
        )
        .expect("capacity test fixture");
        assert_eq!(turn["installation_id"], "account-installation");
        let mut compact =
            prepared(json!({"model":"gpt-5.5", "input":[], "instructions":"compact"}));
        compact.upstream_path = "/v1/responses/compact".into();
        let original_body = compact.request_body.clone();
        apply_account_session_identity(&mut compact, &HeaderMap::new(), &assignment, "a", "key")
            .expect("capacity test fixture");
        assert_eq!(compact.request_body, original_body);
        assert_eq!(
            compact
                .upstream_identity_headers
                .expect("capacity test fixture")["session-id"],
            assignment.session_id
        );
    }

    #[test]
    fn account_namespaces_are_stable_and_separate() {
        let node = codex_account_node_id("account-a", "key", "root");
        assert_eq!(node, codex_account_node_id("account-a", "key", "root"));
        assert_ne!(node, codex_account_node_id("account-b", "key", "root"));
        assert_ne!(node, codex_account_node_id("account-a", "other-key", "root"));
        assert!(Uuid::parse_str(&node).is_ok());
    }
}
