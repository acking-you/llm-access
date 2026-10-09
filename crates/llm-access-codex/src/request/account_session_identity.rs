//! One account-scoped identity projection for HTTP headers and Responses
//! bodies.
//!
//! ```text
//! original client IDs ──┬─> affinity / moderation (original namespace)
//!                       └─> admission(account, gateway key, root, thread)
//!                                      │
//!                       account-scoped cached UUIDv7 assignment
//!                         ├─ normal: own root + own thread
//!                         └─ packed: host root + independent child thread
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

use std::collections::BTreeMap;

use http::{HeaderMap, HeaderValue};
use serde_json::{Map, Value};
#[cfg(test)]
use uuid::Uuid;

use super::{
    encode_codex_turn_metadata_header,
    raw_object::{RawFragment, RawObject},
    CodexIdentityScope,
};
use crate::{
    error::{bad_request, internal_error, CodexGatewayResult},
    types::PreparedGatewayRequest,
};

/// Final wire identity assigned after account/session admission.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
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

impl CodexAccountSessionIdentity {
    /// Allocate a coherent family using a shared, bounded UUIDv7 resolver.
    pub fn allocate(
        ids: &mut CodexIdentityScope,
        account: &str,
        owner: &str,
        root: &str,
        thread: &str,
        parent: Option<&str>,
    ) -> CodexGatewayResult<Self> {
        Ok(Self {
            session_id: ids.account_node(account, owner, root)?,
            thread_id: ids.account_node(account, owner, thread)?,
            parent_thread_id: parent
                .map(|parent| ids.account_node(account, owner, parent))
                .transpose()?,
            synthetic_subagent: false,
        })
    }
}

// References to a thread or turn use the same namespace as the referenced
// node. Keep body-item turn references and the response restore map in sync.
const NODE_REFERENCE_FIELDS: &[&str] = &[
    "turn_id",
    "parent_turn_id",
    "root_turn_id",
    "forked_from_thread_id",
    "context_window_id",
    "guardian_classifier_source_thread_id",
];

fn map_node_reference(
    field: &str,
    original: &str,
    account: &str,
    owner: &str,
    restore: &mut BTreeMap<String, String>,
    ids: &mut CodexIdentityScope,
) -> CodexGatewayResult<String> {
    let mapped = ids.account_node(account, owner, original)?;
    restore.insert(format!("{field}:{mapped}"), original.to_string());
    Ok(mapped)
}

fn map_input_turn_references(
    root: &mut RawObject<'_>,
    account: &str,
    owner: &str,
    restore: &mut BTreeMap<String, String>,
    ids: &mut CodexIdentityScope,
) -> CodexGatewayResult<()> {
    let Some(input) = root
        .original("input")
        .filter(|raw| raw.get().starts_with('['))
    else {
        return Ok(());
    };
    let input: Vec<&serde_json::value::RawValue> = serde_json::from_str(input.get())
        .map_err(|error| internal_error("decode Responses input references", error))?;
    let mut mapped_input = Vec::with_capacity(input.len());
    let mut changed = false;
    for raw in input {
        // Only this typed protocol field is an identity reference. Content,
        // tool arguments/results and encrypted checkpoints remain opaque.
        if !raw.get().starts_with('{') {
            mapped_input.push(RawFragment::Borrowed(raw));
            continue;
        }
        let mut item = RawObject::parse(raw.get().as_bytes())
            .map_err(|error| internal_error("decode Responses input item", error))?;
        let mut metadata = item
            .value("internal_chat_message_metadata_passthrough")
            .map_err(|error| internal_error("decode Responses input metadata", error))?;
        let Some(turn_id) = metadata
            .as_mut()
            .and_then(Value::as_object_mut)
            .and_then(|metadata| metadata.get_mut("turn_id"))
        else {
            mapped_input.push(RawFragment::Borrowed(raw));
            continue;
        };
        if let Some(original) = turn_id.as_str().filter(|id| !id.is_empty()) {
            *turn_id = Value::String(map_node_reference(
                "turn_id", original, account, owner, restore, ids,
            )?);
            item.set("internal_chat_message_metadata_passthrough", &metadata)
                .map_err(|error| internal_error("encode Responses input metadata", error))?;
            mapped_input.push(RawFragment::Object(item));
            changed = true;
        } else {
            mapped_input.push(RawFragment::Borrowed(raw));
        }
    }
    if changed {
        root.set_array("input", mapped_input);
    }
    Ok(())
}

/// Rewrite only protocol identity, preserving the original client routing
/// state.
pub fn apply_account_session_identity(
    prepared: &mut PreparedGatewayRequest,
    headers: &HeaderMap,
    assignment: &CodexAccountSessionIdentity,
    account: &str,
    owner: &str,
    ids: &mut CodexIdentityScope,
) -> CodexGatewayResult<()> {
    let compact = prepared.upstream_path.split('?').next() == Some("/v1/responses/compact");
    let mut root = RawObject::parse(&prepared.request_body)
        .map_err(|_| bad_request("invalid Responses body"))?;
    let original_cache_key = root
        .value("prompt_cache_key")
        .map_err(|_| bad_request("invalid Responses prompt cache key"))?
        .as_ref()
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut metadata_value = root
        .value("client_metadata")
        .map_err(|_| bad_request("invalid Responses client metadata"))?
        .unwrap_or_else(|| Value::Object(Map::new()));
    let metadata = &mut metadata_value;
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
    let original_session = metadata
        .get("session_id")
        .and_then(Value::as_str)
        .or_else(|| turn.get("session_id").and_then(Value::as_str))
        .or_else(|| {
            headers
                .get("session-id")
                .or_else(|| headers.get("session_id"))
                .and_then(|value| value.to_str().ok())
        })
        .or(prepared.resolved_session_id.as_deref());
    let non_root = assignment.synthetic_subagent
        || assignment.parent_thread_id.is_some()
        || prepared.guardian_role.is_some()
        || metadata.contains_key("x-openai-subagent")
        || headers.contains_key("x-openai-subagent")
        || turn
            .get("thread_source")
            .and_then(Value::as_str)
            .is_some_and(|source| matches!(source, "subagent" | "internal"));
    let cache_key = match original_cache_key.as_deref() {
        Some(original) if Some(original) != original_session => {
            if non_root {
                ids.resolve(&["account-cache", account, owner, original], false)?
            } else {
                // A fork's inherited cache uses exactly the same alias as
                // its parent session, still scoped to account and gateway key.
                ids.account_node(account, owner, original)?
            }
        },
        _ => assignment.session_id.clone(),
    };
    let routing_session = if non_root { assignment.session_id.clone() } else { cache_key.clone() };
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
    for &field in NODE_REFERENCE_FIELDS {
        let original = metadata
            .get(field)
            .and_then(Value::as_str)
            .or_else(|| turn.get(field).and_then(Value::as_str))
            .map(str::to_string);
        if let Some(original) = original {
            let mapped = map_node_reference(
                field,
                &original,
                account,
                owner,
                &mut prepared.account_identity_restore_map,
                ids,
            )?;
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
            .map(|(_, generation)| Ok(format!("{}:{generation}", assignment.thread_id)))
            .unwrap_or_else(|| ids.account_node(account, owner, &original))?;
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
    let header_json = encode_codex_turn_metadata_header(&turn)
        .map_err(|error| internal_error("encode Codex turn header", error))?;
    let turn_json = serde_json::to_string(&turn)
        .map_err(|error| internal_error("encode Codex turn metadata", error))?;
    projected.insert(
        "x-codex-turn-metadata",
        HeaderValue::from_str(&header_json)
            .map_err(|_| bad_request("Codex turn metadata is not valid header text"))?,
    );
    metadata.insert("x-codex-turn-metadata".into(), Value::String(turn_json));
    if let Some(original) = original_cache_key {
        prepared
            .account_identity_restore_map
            .insert(format!("prompt_cache_key:{cache_key}"), original);
    }
    root.set("prompt_cache_key", &cache_key)
        .map_err(|error| internal_error("encode account cache key", error))?;
    root.set("client_metadata", &metadata_value)
        .map_err(|error| internal_error("encode account metadata", error))?;
    prepared.thread_anchor = Some(cache_key);
    projected.insert(
        "session-id",
        HeaderValue::from_str(&routing_session)
            .map_err(|error| internal_error("invalid mapped cache routing ID", error))?,
    );
    prepared.upstream_session_id = Some(routing_session);
    prepared.upstream_identity_headers = Some(projected);
    map_input_turn_references(
        &mut root,
        account,
        owner,
        &mut prepared.account_identity_restore_map,
        ids,
    )?;
    if compact {
        // Compact accepts prompt_cache_key and input references, but its body
        // has no client_metadata field. Commit the body changes as well as the
        // header projection so both transports use the same account identity.
        root.remove("client_metadata");
    }
    prepared.request_body = root
        .encode()
        .map_err(|error| internal_error("encode account-scoped Responses request", error))?
        .into();
    Ok(())
}

/// Restore only Responses envelope metadata and typed item turn references.
/// Schemas, content, tool arguments/results and arbitrary nested JSON are
/// opaque.
pub fn restore_account_session_identity(value: &mut Value, restore: &BTreeMap<String, String>) {
    if let Some(response) = value.get_mut("response") {
        restore_response_identity(response, restore);
    } else {
        restore_response_identity(value, restore);
    }
    // response.output_item.added/done carry a single item outside the response.
    if value
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| {
            matches!(kind, "response.output_item.added" | "response.output_item.done")
        })
    {
        if let Some(item) = value.get_mut("item") {
            restore_item_identity(item, restore);
        }
    }
}

fn restore_response_identity(value: &mut Value, restore: &BTreeMap<String, String>) {
    let Some(response) = value.as_object_mut() else {
        return;
    };
    restore_field(response, "prompt_cache_key", restore);
    if let Some(metadata) = response
        .get_mut("client_metadata")
        .and_then(Value::as_object_mut)
    {
        restore_metadata_identity(metadata, restore);
        if let Some(raw) = metadata.get_mut("x-codex-turn-metadata") {
            if let Some(mut turn) = raw
                .as_str()
                .and_then(|raw| serde_json::from_str::<Map<String, Value>>(raw).ok())
            {
                if restore_metadata_identity(&mut turn, restore) {
                    *raw = Value::String(Value::Object(turn).to_string());
                }
            }
        }
    }
    for field in ["input", "output"] {
        if let Some(items) = response.get_mut(field).and_then(Value::as_array_mut) {
            for item in items {
                restore_item_identity(item, restore);
            }
        }
    }
}

fn restore_item_identity(value: &mut Value, restore: &BTreeMap<String, String>) {
    if let Some(metadata) = value
        .get_mut("internal_chat_message_metadata_passthrough")
        .and_then(Value::as_object_mut)
    {
        restore_field(metadata, "turn_id", restore);
    }
}

fn restore_metadata_identity(
    metadata: &mut Map<String, Value>,
    restore: &BTreeMap<String, String>,
) -> bool {
    let mut changed = false;
    for field in [
        "session_id",
        "thread_id",
        "parent_thread_id",
        "x-codex-parent-thread-id",
        "window_id",
        "x-codex-window-id",
    ]
    .into_iter()
    .chain(NODE_REFERENCE_FIELDS.iter().copied())
    {
        changed |= restore_field(metadata, field, restore);
    }
    changed
}

fn restore_field(
    object: &mut Map<String, Value>,
    field: &str,
    restore: &BTreeMap<String, String>,
) -> bool {
    let Some(value) = object.get_mut(field) else {
        return false;
    };
    let Some(original) = value
        .as_str()
        .and_then(|id| restore.get(&format!("{field}:{id}")))
    else {
        return false;
    };
    *value = Value::String(original.clone());
    true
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
            strip_account_bound_turn_state: false,
            account_identity_restore_map: Default::default(),
            forked_from_thread_id: None,
            affinity_thread_id: Some("client-thread".into()),
            affinity_parent_thread_id: None,
            tool_name_restore_map: Default::default(),
            billable_multiplier: 1,
            last_message_content: None,
            guardian_role: None,
        }
    }

    #[test]
    fn projection_preserves_context_and_aligns_all_identity_surfaces() {
        let cache = crate::request::CodexIdentityCache::default();
        let codex_account_node_id = |account: &str, owner: &str, node: &str| {
            cache
                .scope()
                .account_node(account, owner, node)
                .expect("mapped identity")
        };
        let original = json!({"model":"gpt-5.5", "input":[{"role":"user","content":"independent context"}], "previous_response_id":"resp-own", "prompt_cache_key":"cache-original", "client_metadata": {"session_id":"client-root", "thread_id":"client-thread", "turn_id":"turn-original", "x-codex-window-id":"client-thread:7", "x-codex-turn-metadata": json!({"installation_id":"account-installation", "session_id":"client-root", "thread_id":"client-thread", "turn_id":"turn-original", "window_id":"client-thread:7", "window_number":7, "sandbox":"external"}).to_string()}});
        let mut request = prepared(original.clone());
        let assignment = CodexAccountSessionIdentity {
            session_id: codex_account_node_id("a", "key", "host"),
            thread_id: codex_account_node_id("a", "key", "client-thread"),
            parent_thread_id: Some(codex_account_node_id("a", "key", "host")),
            synthetic_subagent: true,
        };
        apply_account_session_identity(
            &mut request,
            &HeaderMap::new(),
            &assignment,
            "a",
            "key",
            &mut cache.scope(),
        )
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
    fn generated_turn_uses_account_installation_and_compact_commits_supported_fields() {
        let cache = crate::request::CodexIdentityCache::default();
        let codex_account_node_id = |account: &str, owner: &str, node: &str| {
            cache
                .scope()
                .account_node(account, owner, node)
                .expect("mapped identity")
        };
        let mut request = prepared(
            json!({"input":[], "client_metadata":{"x-codex-installation-id":"account-installation"}}),
        );
        let assignment = CodexAccountSessionIdentity {
            session_id: codex_account_node_id("a", "key", "root"),
            thread_id: codex_account_node_id("a", "key", "thread"),
            parent_thread_id: None,
            synthetic_subagent: false,
        };
        apply_account_session_identity(
            &mut request,
            &HeaderMap::new(),
            &assignment,
            "a",
            "key",
            &mut cache.scope(),
        )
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
        let mut compact = prepared(json!({
            "model":"gpt-5.5", "input":[], "instructions":"compact",
            "prompt_cache_key":"client-root",
        }));
        compact.upstream_path = "/v1/responses/compact".into();
        apply_account_session_identity(
            &mut compact,
            &HeaderMap::new(),
            &assignment,
            "a",
            "key",
            &mut cache.scope(),
        )
        .expect("capacity test fixture");
        let body: Value = serde_json::from_slice(&compact.request_body).expect("compact body JSON");
        assert_eq!(body["prompt_cache_key"], assignment.session_id);
        assert_eq!(body["instructions"], "compact");
        assert!(body.get("client_metadata").is_none());
        assert!(body
            .as_object()
            .expect("compact body object")
            .keys()
            .all(|key| super::super::fields::is_compact_responses_field(key)));
        assert_eq!(
            compact
                .upstream_identity_headers
                .expect("capacity test fixture")["session-id"],
            assignment.session_id
        );
    }

    #[test]
    fn packed_child_projection_keeps_root_prompt_cache_and_parent_identity() {
        let cache = crate::request::CodexIdentityCache::default();
        let codex_account_node_id = |account: &str, owner: &str, node: &str| {
            cache
                .scope()
                .account_node(account, owner, node)
                .expect("mapped identity")
        };
        let mut request = prepared(json!({
            "input": [],
            "prompt_cache_key": "client-root",
            "client_metadata": {"session_id": "client-root", "thread_id": "packed_child"}
        }));
        let assignment = CodexAccountSessionIdentity {
            session_id: codex_account_node_id("a", "key", "root"),
            thread_id: codex_account_node_id("a", "key", "packed_child"),
            parent_thread_id: Some(codex_account_node_id("a", "key", "root")),
            synthetic_subagent: true,
        };
        apply_account_session_identity(
            &mut request,
            &HeaderMap::new(),
            &assignment,
            "a",
            "key",
            &mut cache.scope(),
        )
        .expect("packed_child identity projection");
        let body: Value = serde_json::from_slice(&request.request_body).expect("body JSON");
        assert_eq!(body["prompt_cache_key"], assignment.session_id);
        assert_eq!(body["client_metadata"]["session_id"], assignment.session_id);
        assert_eq!(body["client_metadata"]["thread_id"], assignment.thread_id);
        assert_eq!(
            body["client_metadata"]["x-codex-parent-thread-id"].as_str(),
            assignment.parent_thread_id.as_deref()
        );
        assert_eq!(body["client_metadata"]["x-openai-subagent"], "collab_spawn");
    }

    #[test]
    fn account_namespaces_are_stable_and_separate() {
        let cache = crate::request::CodexIdentityCache::default();
        let codex_account_node_id = |account: &str, owner: &str, node: &str| {
            cache
                .scope()
                .account_node(account, owner, node)
                .expect("mapped identity")
        };
        let node = codex_account_node_id("account-a", "key", "root");
        assert_eq!(node, codex_account_node_id("account-a", "key", "root"));
        assert_ne!(node, codex_account_node_id("account-b", "key", "root"));
        assert_ne!(node, codex_account_node_id("account-a", "other-key", "root"));
        assert_eq!(Uuid::parse_str(&node).expect("UUID").get_version_num(), 7);
    }

    #[test]
    fn custom_cache_partitions_are_stable_across_threads_but_isolated_by_account_and_key() {
        let cache = crate::request::CodexIdentityCache::default();
        let codex_account_node_id = |account: &str, owner: &str, node: &str| {
            cache
                .scope()
                .account_node(account, owner, node)
                .expect("mapped identity")
        };
        let project = |account: &str, owner: &str, thread: &str, cache_key: &str| {
            let mut request = prepared(json!({
                "input": [], "prompt_cache_key": cache_key,
                "client_metadata": {"session_id":"client-root", "thread_id":thread},
            }));
            let assignment = CodexAccountSessionIdentity {
                session_id: codex_account_node_id(account, owner, "host-root"),
                thread_id: codex_account_node_id(account, owner, thread),
                parent_thread_id: Some(codex_account_node_id(account, owner, "host-thread")),
                synthetic_subagent: false,
            };
            apply_account_session_identity(
                &mut request,
                &HeaderMap::new(),
                &assignment,
                account,
                owner,
                &mut cache.scope(),
            )
            .expect("account identity projection");
            let body: Value =
                serde_json::from_slice(&request.request_body).expect("mapped body JSON");
            let upstream_cache_key = body["prompt_cache_key"]
                .as_str()
                .expect("cache key string")
                .to_string();
            let mut echo = body;
            restore_account_session_identity(&mut echo, &request.account_identity_restore_map);
            assert_eq!(echo["prompt_cache_key"], cache_key);
            (upstream_cache_key, assignment.session_id)
        };
        let (cache, session) = project("a", "key", "classifier-1", "guardian-v2:parent");
        assert_ne!(cache, session);
        assert_ne!(cache, "guardian-v2:parent");
        assert_eq!(cache, project("a", "key", "classifier-2", "guardian-v2:parent").0);
        assert_ne!(cache, project("a", "key", "classifier-1", "guardian-v2:other-parent").0);
        assert_ne!(cache, project("b", "key", "classifier-1", "guardian-v2:parent").0);
        assert_ne!(cache, project("a", "other-key", "classifier-1", "guardian-v2:parent").0);
        let (default_cache, host_root) = project("a", "key", "child", "client-root");
        assert_eq!(default_cache, host_root, "ordinary child traffic still shares its host cache");
    }

    #[test]
    fn typed_turn_references_round_trip_without_rewriting_content_or_response_ids() {
        let cache = crate::request::CodexIdentityCache::default();
        let codex_account_node_id = |account: &str, owner: &str, node: &str| {
            cache
                .scope()
                .account_node(account, owner, node)
                .expect("mapped identity")
        };
        let original = json!({
            "input": [
                {"type":"message", "id":"msg_keep", "role":"user", "content":"current-turn",
                 "internal_chat_message_metadata_passthrough":{"turn_id":"current-turn","create_time":123.5}},
                {"type":"function_call", "id":"fc_keep", "call_id":"call-keep", "arguments":"{\"turn_id\":\"older-turn\"}",
                 "internal_chat_message_metadata_passthrough":{"turn_id":"older-turn"}},
                {"type":"compaction", "id":"cmp_keep", "encrypted_content":"opaque-checkpoint"},
            ],
            "previous_response_id":"resp-keep",
            "client_metadata": {
                "session_id":"client-root", "thread_id":"client-thread", "turn_id":"current-turn",
                "parent_response_id":"resp-parent",
                "x-codex-turn-metadata":json!({
                    "session_id":"client-root", "thread_id":"client-thread", "turn_id":"current-turn",
                    "parent_turn_id":"older-turn", "root_turn_id":"root-turn",
                    "forked_from_thread_id":"parent-thread", "guardian_classifier_source_thread_id":"parent-thread",
                    "context_window_id":"context-window",
                }).to_string(),
            },
        });
        let mut request = prepared(original.clone());
        let assignment = CodexAccountSessionIdentity {
            session_id: codex_account_node_id("a", "key", "client-root"),
            thread_id: codex_account_node_id("a", "key", "client-thread"),
            parent_thread_id: Some(codex_account_node_id("a", "key", "parent-thread")),
            synthetic_subagent: false,
        };
        apply_account_session_identity(
            &mut request,
            &HeaderMap::new(),
            &assignment,
            "a",
            "key",
            &mut cache.scope(),
        )
        .expect("account identity projection");
        let mut body: Value =
            serde_json::from_slice(&request.request_body).expect("mapped body JSON");
        let turn: Value = serde_json::from_str(
            body["client_metadata"]["x-codex-turn-metadata"]
                .as_str()
                .expect("serialized turn metadata"),
        )
        .expect("mapped turn metadata JSON");
        assert_eq!(
            body["input"][0]["internal_chat_message_metadata_passthrough"]["turn_id"],
            turn["turn_id"]
        );
        assert_eq!(
            body["input"][1]["internal_chat_message_metadata_passthrough"]["turn_id"],
            turn["parent_turn_id"]
        );
        assert_eq!(
            turn["guardian_classifier_source_thread_id"],
            assignment
                .parent_thread_id
                .clone()
                .expect("assigned parent thread")
        );
        assert_eq!(turn["forked_from_thread_id"], turn["guardian_classifier_source_thread_id"]);
        assert_ne!(turn["context_window_id"], "context-window");
        assert_eq!(body["input"][0]["content"], original["input"][0]["content"]);
        assert_eq!(body["input"][1]["arguments"], original["input"][1]["arguments"]);
        assert_eq!(body["input"][2], original["input"][2]);
        assert_eq!(body["previous_response_id"], "resp-keep");
        assert_eq!(body["client_metadata"]["parent_response_id"], "resp-parent");
        restore_account_session_identity(&mut body, &request.account_identity_restore_map);
        assert_eq!(body["input"], original["input"]);
        let restored: Value = serde_json::from_str(
            body["client_metadata"]["x-codex-turn-metadata"]
                .as_str()
                .expect("serialized restored metadata"),
        )
        .expect("restored metadata JSON");
        let original_turn: Value = serde_json::from_str(
            original["client_metadata"]["x-codex-turn-metadata"]
                .as_str()
                .expect("serialized original metadata"),
        )
        .expect("original metadata JSON");
        for &field in NODE_REFERENCE_FIELDS {
            assert_eq!(restored[field], original_turn[field], "{field}");
        }
    }
    #[test]
    fn response_restore_is_limited_to_protocol_paths() {
        let restore = BTreeMap::from([
            ("thread_id:upstream-thread".into(), "client-thread".into()),
            ("turn_id:upstream-turn".into(), "client-turn".into()),
        ]);
        let opaque = json!({"thread_id":"upstream-thread","turn_id":"upstream-turn"});
        let mut response = json!({
            "id":"resp_keep", "previous_response_id":"resp_previous",
            "client_metadata": {"thread_id":"upstream-thread","custom":opaque,
                "x-codex-turn-metadata":json!({"turn_id":"upstream-turn","custom":opaque}).to_string()},
            "text":{"format":{"type":"json_schema","schema":{"const":opaque}}},
            "tools":[{"parameters":{"default":opaque}}],
            "output":[{"id":"fc_keep","call_id":"call_keep","type":"function_call",
                "arguments":opaque.to_string(), "content":[opaque],
                "internal_chat_message_metadata_passthrough":{"turn_id":"upstream-turn","custom":opaque}}]
        });
        let original = response.clone();
        restore_account_session_identity(&mut response, &restore);
        assert_eq!(response["client_metadata"]["thread_id"], "client-thread");
        let turn: Value = serde_json::from_str(
            response["client_metadata"]["x-codex-turn-metadata"]
                .as_str()
                .expect("turn"),
        )
        .expect("JSON");
        assert_eq!(turn["turn_id"], "client-turn");
        assert_eq!(turn["custom"], opaque);
        assert_eq!(response["client_metadata"]["custom"], opaque);
        assert_eq!(response["text"], original["text"]);
        assert_eq!(response["tools"], original["tools"]);
        let mut expected_item = original["output"][0].clone();
        expected_item["internal_chat_message_metadata_passthrough"]["turn_id"] =
            json!("client-turn");
        assert_eq!(response["output"][0], expected_item);
        assert_eq!(response["id"], "resp_keep");
        assert_eq!(response["previous_response_id"], "resp_previous");
        for kind in ["response.output_item.added", "response.output_item.done"] {
            let mut event = json!({"type":kind,"item":original["output"][0]});
            restore_account_session_identity(&mut event, &restore);
            assert_eq!(event["item"], expected_item);
        }
    }
}
