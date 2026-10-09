//! Native /responses handling: instruction injection, field stripping,
//! tool-role repair, validation.


use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    fields::{
        is_accepted_http_responses_field, is_compact_responses_field,
        is_websocket_response_create_field,
    },
    normalize_reasoning_effort,
    tools::normalize_strict_output_format,
    NATIVE_RESPONSES_MESSAGE_ROLES, NATIVE_RESPONSES_UPSTREAM_UNSUPPORTED_FIELDS,
};
use crate::{
    error::{bad_request, CodexGatewayResult},
    models::{
        codex_model_is_version_compatible, codex_model_transport_profile,
        CodexModelTransportProfile,
    },
};

const DEFAULT_CODEX_ACCESS_PROGRAM: &str = "standard";
/// Gateway-wide fallback when a client omits `reasoning.effort`.
///
/// The model catalog still carries upstream defaults for discovery, but the
/// request contract is intentionally stable across models and compatibility
/// surfaces. This also keeps chat/messages adapters from inheriting a stale
/// per-model default when they synthesize a native Responses request.
const DEFAULT_CODEX_REASONING_EFFORT: &str = "high";

/// Keep access selection server-owned for every Codex request surface.
///
/// The upstream field is part of the wire contract, but callers must not be
/// able to select an alternate treatment. Always replacing the complete value
/// also handles malformed or otherwise unexpected client input safely.
pub fn force_default_access_programs(root: &mut Map<String, Value>) {
    root.insert("access_programs".to_string(), json!({"cyber": DEFAULT_CODEX_ACCESS_PROGRAM}));
}

/// Apply the registered model's reasoning and Responses Lite transport
/// contract.
///
/// `preserve_instructions` keeps a client-owned system prompt intact. Guardian
/// requests set it because their policy prompt is the request's whole point;
/// the caller decides this from the resolved Guardian role rather than the
/// path, since current Codex sends Guardian traffic to `/responses`.
pub fn apply_codex_model_transport_profile(
    path: &str,
    root: &mut Map<String, Value>,
    profile: Option<&CodexModelTransportProfile>,
    responses_lite_enabled: bool,
    synthesize_lite_prefix: bool,
    preserve_instructions: bool,
) -> CodexGatewayResult<bool> {
    let has_history_tools = validate_history_tools(root)?;
    let lite =
        responses_lite_enabled && profile.map_or(has_history_tools, |p| p.use_responses_lite);
    if let Some(profile) = profile {
        normalize_reasoning_for_profile(root, profile)?;
        if let Some(input) = root.get_mut("input").and_then(Value::as_array_mut) {
            if !lite || !profile.supports_reasoning_effort_updates {
                input.retain(|item| item["type"] != "configuration_update");
            } else {
                for item in input {
                    if item["type"] == "configuration_update"
                        && item.pointer("/reasoning/effort").is_some()
                    {
                        normalize_reasoning_for_profile(
                            item.as_object_mut().expect("configuration object"),
                            profile,
                        )?;
                    }
                }
            }
        }
        normalize_image_details(root, lite, profile.supports_image_detail_original);
        if path == "/v1/responses" {
            ensure_encrypted_reasoning_content(root);
        }
        if !profile.supports_reasoning_summary_parameter {
            root.remove("stream_options");
        }
    }
    if !lite {
        // Converting historical visibility changes to a single global catalog
        // is not lossless. The explicit non-Lite mode still rejects that case.
        lift_responses_lite_prefix_for_standard(root)?;
    } else {
        validate_responses_lite_tool_choice(root)?;
        let tools = take_responses_lite_tools(root)?;
        if !tools.is_empty() {
            if has_history_tools {
                return Err(bad_request(
                    "cannot mix historical additional_tools with top-level tools",
                ));
            }
            let input = root
                .get_mut("input")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| bad_request("Responses Lite requires an input array"))?;
            input.insert(0, json!({"type":"additional_tools", "role":"developer", "tools":tools}));
        }
        root.insert("parallel_tool_calls".into(), Value::Bool(false));
        let reasoning = root
            .entry("reasoning".to_string())
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .ok_or_else(|| bad_request("responses reasoning must be an object"))?;
        reasoning.insert("context".into(), json!("all_turns"));
    }
    // Modern native requests already carry their base instructions in input.
    // Never identify them by position: a neighboring developer message can be
    // a durable tool update, permission, or user-authored context fragment.
    // Compatibility adapters and explicit legacy instructions retain the
    // server-owned prompt policy, but use the current input-message wire form.
    let legacy = take_responses_lite_instructions(root)?;
    let instructions = if preserve_instructions || profile.is_none() {
        legacy
    } else if synthesize_lite_prefix || legacy.is_some() {
        profile.map(|p| p.base_instructions.clone())
    } else {
        None
    };
    if let Some(instructions) = instructions.filter(|text| !text.is_empty()) {
        if path == "/v1/responses/compact" {
            root.insert("instructions".into(), Value::String(instructions));
        } else {
            let input = root
                .get_mut("input")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| bad_request("responses input must be an array"))?;
            let index = usize::from(
                input
                    .first()
                    .is_some_and(|item| item["type"] == "additional_tools"),
            );
            input.insert(index, responses_lite_instruction_item(&instructions));
        }
    }
    Ok(lite)
}

fn validate_history_tools(root: &Map<String, Value>) -> CodexGatewayResult<bool> {
    let mut found = false;
    if let Some(input) = root.get("input").and_then(Value::as_array) {
        for item in input
            .iter()
            .filter(|item| item["type"] == "additional_tools")
        {
            found = true;
            if item["role"] != "developer" || !item.get("tools").is_some_and(Value::is_array) {
                return Err(bad_request(
                    "Responses Lite additional_tools must use developer role and an array of tools",
                ));
            }
        }
    }
    Ok(found)
}

fn validate_responses_lite_tool_choice(root: &Map<String, Value>) -> CodexGatewayResult<()> {
    match root.get("tool_choice") {
        None => Ok(()),
        Some(Value::String(choice)) if matches!(choice.as_str(), "auto" | "none") => Ok(()),
        _ => {
            Err(bad_request("Responses Lite only supports top-level tool_choice `auto` or `none`"))
        },
    }
}

fn ensure_encrypted_reasoning_content(root: &mut Map<String, Value>) {
    let include = root
        .entry("include".to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    if !include.is_array() {
        *include = Value::Array(Vec::new());
    }
    let include = include
        .as_array_mut()
        .expect("include was normalized to an array");
    if !include
        .iter()
        .any(|item| item.as_str() == Some("reasoning.encrypted_content"))
    {
        include.push(Value::String("reasoning.encrypted_content".to_string()));
    }
}

fn normalize_reasoning_for_profile(
    root: &mut Map<String, Value>,
    profile: &CodexModelTransportProfile,
) -> CodexGatewayResult<()> {
    let reasoning = root
        .entry("reasoning".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| bad_request("responses reasoning must be an object"))?;
    if !reasoning.contains_key("effort") {
        reasoning.insert(
            "effort".to_string(),
            Value::String(DEFAULT_CODEX_REASONING_EFFORT.to_string()),
        );
    }
    if let Some(raw_effort) = reasoning.get("effort") {
        // Codex serializes custom unsigned budgets as JSON integers. They are
        // not named catalog levels and must retain their numeric wire type.
        if raw_effort.as_u64().is_some() {
            if !profile.supports_reasoning_summary_parameter {
                reasoning.remove("summary");
            }
            return Ok(());
        }
        let raw_effort = raw_effort.as_str().ok_or_else(|| {
            bad_request("responses reasoning.effort must be a string or unsigned integer")
        })?;
        let normalized = normalize_reasoning_effort(raw_effort)
            .ok_or_else(|| bad_request("responses reasoning.effort must not be empty"))?;
        let wire_effort = if normalized == "max"
            && !profile.supported_reasoning_efforts.contains("max")
            && profile.supported_reasoning_efforts.contains("xhigh")
        {
            "xhigh"
        } else if normalized == "disabled"
            || profile.supported_reasoning_efforts.is_empty()
            || profile.supported_reasoning_efforts.contains(&normalized)
        {
            if normalized == "ultra" {
                profile
                    .multi_agent_reasoning_effort
                    .as_deref()
                    .filter(|effort| {
                        *effort != "ultra" && profile.supported_reasoning_efforts.contains(*effort)
                    })
                    .or_else(|| {
                        profile
                            .supported_reasoning_efforts
                            .contains("max")
                            .then_some("max")
                    })
                    .or_else(|| {
                        profile
                            .supported_reasoning_levels
                            .iter()
                            .rev()
                            .filter_map(|level| level.get("effort").and_then(Value::as_str))
                            .find(|effort| *effort != "ultra")
                    })
                    .unwrap_or("medium")
            } else {
                normalized.as_str()
            }
        } else {
            return Err(bad_request(&format!(
                "model `{}` does not support reasoning effort `{normalized}`",
                profile.slug
            )));
        };
        reasoning.insert("effort".to_string(), Value::String(wire_effort.to_string()));
    }
    if !profile.supports_reasoning_summary_parameter {
        reasoning.remove("summary");
    }
    Ok(())
}

fn normalize_image_details(root: &mut Map<String, Value>, lite: bool, supports_original: bool) {
    visit_media_parts_mut(root, |part| {
        if part["type"] == "input_image" {
            if lite {
                part.as_object_mut().expect("image object").remove("detail");
            } else if !supports_original && part["detail"] == "original" {
                part["detail"] = json!("high");
            }
        }
    });
}

/// Only protocol-defined message/tool-output content contains media. Tool
/// schemas, arguments, telemetry and arbitrary JSON values are opaque data.
fn visit_media_parts_mut(root: &mut Map<String, Value>, mut visit: impl FnMut(&mut Value)) {
    if let Some(input) = root.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            let Some(field) = media_content_field(item) else {
                continue;
            };
            if let Some(parts) = item.get_mut(field).and_then(Value::as_array_mut) {
                for part in parts {
                    visit(part);
                }
            }
        }
    }
}

fn media_content_field(item: &Value) -> Option<&'static str> {
    match item.get("type").and_then(Value::as_str) {
        Some("message") | None if item.get("role").is_some() => Some("content"),
        Some("function_call_output" | "custom_tool_call_output") => Some("output"),
        _ => None,
    }
}

fn media_parts(root: &Map<String, Value>) -> impl Iterator<Item = &Value> {
    root.get("input")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            item.get(media_content_field(item)?)
                .and_then(Value::as_array)
        })
        .flatten()
}

/// Give the generated Responses Lite prefix items the same deterministic IDs
/// as the Codex client. The namespace is derived from the upstream thread
/// identity, while each suffix is derived from the visible item payload.
pub(super) fn align_responses_lite_prefix_item_ids(
    root: &mut Map<String, Value>,
    thread_id: &str,
) -> bool {
    let thread_id = thread_id.trim();
    if thread_id.is_empty() {
        return false;
    }
    let Some(input) = root.get_mut("input").and_then(Value::as_array_mut) else {
        return false;
    };
    let prefix_namespace = Uuid::new_v5(&Uuid::NAMESPACE_OID, thread_id.as_bytes());
    let mut changed = false;
    let has_tools = input
        .first()
        .is_some_and(|item| item["type"] == "additional_tools");
    if has_tools && input[0].get("id").is_none() {
        let tools_payload = serde_json::to_vec(&input[0]["tools"]).expect("JSON tools");
        input[0]["id"] = json!(format!("at_{}", Uuid::new_v5(&prefix_namespace, &tools_payload)));
        changed = true;
    }
    let index = usize::from(has_tools);
    if let Some(item) = input.get_mut(index) {
        if is_responses_lite_instruction_item(item) && item.get("id").is_none() {
            if let Some(text) = item.pointer("/content/0/text").and_then(Value::as_str) {
                let id = format!("msg_{}", Uuid::new_v5(&prefix_namespace, text.as_bytes()));
                item["id"] = json!(id);
                changed = true;
            }
        }
    }
    changed
}

fn take_responses_lite_instructions(
    root: &mut Map<String, Value>,
) -> CodexGatewayResult<Option<String>> {
    match root.remove("instructions") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(instructions)) if instructions.trim().is_empty() => Ok(None),
        Some(Value::String(instructions)) => Ok(Some(instructions)),
        Some(_) => Err(bad_request("Responses Lite instructions must be a string")),
    }
}

fn take_responses_lite_tools(root: &mut Map<String, Value>) -> CodexGatewayResult<Vec<Value>> {
    match root.remove("tools") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(tools)) => Ok(tools),
        Some(_) => Err(bad_request("Responses Lite tools must be an array")),
    }
}

fn lift_responses_lite_prefix_for_standard(
    root: &mut Map<String, Value>,
) -> CodexGatewayResult<()> {
    let Some(input) = root.get("input").and_then(Value::as_array) else {
        return Ok(());
    };
    let Some(index) = standard_tool_prefix_index(input)? else {
        return Ok(());
    };
    match root.get("tools") {
        None | Some(Value::Null) => {},
        Some(Value::Array(tools)) if tools.is_empty() => {},
        Some(Value::Array(_)) => {
            return Err(bad_request(
                "cannot mix a Responses Lite additional_tools prefix with top-level tools",
            ));
        },
        Some(_) => return Err(bad_request("responses tools must be an array")),
    }

    let tools = {
        let input = root
            .get_mut("input")
            .and_then(Value::as_array_mut)
            .expect("Responses Lite prefix was found in an input array");
        let tools = input[index]
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .expect("Lite tool inventory was validated");
        input.remove(index);
        tools
    };

    root.insert("tools".to_string(), Value::Array(tools));
    if let Some(reasoning) = root.get_mut("reasoning").and_then(Value::as_object_mut) {
        reasoning.remove("context");
    }
    Ok(())
}

/// A standard Responses request has one global tool catalog. Only a single
/// catalog before conversation history can be lifted without changing
/// visibility.
fn standard_tool_prefix_index(input: &[Value]) -> CodexGatewayResult<Option<usize>> {
    let mut indices = input.iter().enumerate().filter_map(|(index, item)| {
        (item.get("type").and_then(Value::as_str) == Some("additional_tools")).then_some(index)
    });
    let Some(start) = indices.next() else {
        return Ok(None);
    };
    if indices.next().is_some()
        || !input[..start]
            .iter()
            .all(is_responses_lite_instruction_item)
    {
        return Err(bad_request(
            "Non-Lite conversion requires exactly one additional_tools item before conversation \
             history",
        ));
    }
    let additional_tools = &input[start];
    if additional_tools.get("role").and_then(Value::as_str) != Some("developer")
        || !additional_tools.get("tools").is_some_and(Value::is_array)
    {
        return Err(bad_request(
            "Responses Lite additional_tools must use developer role and an array of tools",
        ));
    }
    Ok(Some(start))
}

fn is_responses_lite_instruction_item(item: &Value) -> bool {
    let Some(item) = item.as_object() else {
        return false;
    };
    matches!(item.get("type").and_then(Value::as_str), None | Some("message"))
        && item.get("role").and_then(Value::as_str) == Some("developer")
}

fn responses_lite_instruction_item(instructions: &str) -> Value {
    json!({
        "type": "message",
        "role": "developer",
        "content": [{
            "type": "input_text",
            "text": instructions,
        }],
    })
}

/// Normalize a native `/responses` request body in place for the upstream.
///
/// The strict contract validator runs first. The public Responses string-input
/// shorthand is expanded to the array shape required by Codex upstream, then
/// known compatibility-only fields are removed before dispatch.
pub fn normalize_native_responses_request(
    path: &str,
    root: &mut Map<String, Value>,
) -> CodexGatewayResult<()> {
    force_default_access_programs(root);
    normalize_native_responses_string_input(root);
    normalize_native_responses_text_format(root)?;
    if path == "/v1/responses" {
        remove_native_responses_upstream_unsupported_fields(root);
    }
    if path == "/v1/responses/compact" {
        retain_native_compact_fields(root);
    }
    normalize_native_responses_input_roles(root);
    Ok(())
}

/// Validate the current Codex HTTP contract and recognized compatibility
/// fields.
///
/// The HTTP transport accepts the public Responses string-input shorthand, but
/// continuation state belongs to the WebSocket request. Unknown fields are
/// rejected locally instead of silently discarded before upstream dispatch.
pub fn validate_native_responses_contract(
    path: &str,
    root: &Map<String, Value>,
) -> CodexGatewayResult<()> {
    let is_allowed: fn(&str) -> bool = match path {
        "/v1/responses" => is_accepted_http_responses_field,
        "/v1/responses/compact" => is_compact_responses_field,
        _ => return Ok(()),
    };
    let mut unknown = root
        .keys()
        .filter(|key| !is_allowed(key))
        .cloned()
        .collect::<Vec<_>>();
    unknown.sort();
    if !unknown.is_empty() {
        if unknown.iter().any(|field| field == "previous_response_id") {
            return Err(bad_request(
                "native HTTP responses does not accept `previous_response_id`; continuation is a \
                 WebSocket response.create field",
            ));
        }
        return Err(bad_request(&format!(
            "native {path} request contains unsupported top-level field(s): {}",
            unknown.join(", ")
        )));
    }
    if root
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(|model| model.is_empty())
    {
        return Err(bad_request("native responses requires a non-empty string `model`"));
    }
    match root.get("input") {
        Some(Value::String(input)) if !input.trim().is_empty() => {},
        Some(Value::Array(input)) if !input.is_empty() => {},
        Some(Value::String(_)) | Some(Value::Array(_)) => {
            return Err(bad_request("native responses requires non-empty `input`"));
        },
        _ => {
            return Err(bad_request("native responses requires `input` to be a string or array"));
        },
    }
    Ok(())
}

fn normalize_native_responses_string_input(root: &mut Map<String, Value>) {
    let Some(input) = root.get_mut("input") else {
        return;
    };
    let Value::String(text) = input else {
        return;
    };
    let text = std::mem::take(text);
    *input = json!([{
        "type": "message",
        "role": "user",
        "content": [{
            "type": "input_text",
            "text": text,
        }],
    }]);
}

/// Validate one current Codex Responses WebSocket `response.create` frame.
///
/// WebSocket continuation is the sole native surface that accepts
/// `previous_response_id`. The gateway validates the complete envelope before
/// opening an upstream turn so deterministic client mistakes never consume an
/// account request.
pub fn validate_responses_websocket_request(
    value: &Value,
    client_version: &str,
) -> CodexGatewayResult<()> {
    let root = value
        .as_object()
        .ok_or_else(|| bad_request("responses websocket frame must be a JSON object"))?;
    if root.get("type").and_then(Value::as_str) != Some("response.create") {
        return Err(bad_request("responses websocket only accepts `response.create` frames"));
    }
    let mut unknown = root
        .keys()
        .filter(|key| !is_websocket_response_create_field(key))
        .cloned()
        .collect::<Vec<_>>();
    unknown.sort();
    if !unknown.is_empty() {
        return Err(bad_request(&format!(
            "response.create contains unsupported top-level field(s): {}",
            unknown.join(", ")
        )));
    }
    let model = root
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .ok_or_else(|| bad_request("response.create requires a non-empty string `model`"))?;
    let profile = codex_model_transport_profile(model)
        .map_err(|err| crate::error::internal_error("Failed to load Codex model profiles", err))?;
    let profile = profile.as_deref();
    if profile.is_none() && model != "gpt-reserve" {
        return Err(bad_request(&format!("unsupported Codex model `{model}`")));
    }
    if let Some(profile) =
        profile.filter(|profile| !codex_model_is_version_compatible(profile, client_version))
    {
        return Err(bad_request(&format!(
            "model `{model}` requires Codex client version {} or newer",
            profile.minimal_client_version
        )));
    }
    let input = root
        .get("input")
        .and_then(Value::as_array)
        .ok_or_else(|| bad_request("response.create requires `input` to be an array"))?;
    let has_previous = match root.get("previous_response_id") {
        None | Some(Value::Null) => false,
        Some(Value::String(value)) if !value.trim().is_empty() => true,
        Some(Value::String(_)) => {
            return Err(bad_request("response.create `previous_response_id` must not be empty"));
        },
        Some(_) => {
            return Err(bad_request("response.create `previous_response_id` must be a string"));
        },
    };
    if input.is_empty() && !has_previous {
        return Err(bad_request(
            "response.create requires non-empty `input` without `previous_response_id`",
        ));
    }
    if root
        .get("generate")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err(bad_request("response.create `generate` must be a boolean"));
    }
    validate_native_responses_request("/v1/responses", root)?;
    validate_responses_media_urls(root)?;
    Ok(())
}

/// Reject remote media references before they consume an upstream account.
/// Native Codex sends inline data URLs or uploaded file ids; arbitrary network
/// fetches are neither deterministic nor part of that contract.
pub fn validate_responses_media_urls(root: &Map<String, Value>) -> CodexGatewayResult<()> {
    for part in media_parts(root) {
        if part["type"] != "input_image" {
            continue;
        }
        if let Some(url) = part.get("image_url").and_then(Value::as_str) {
            if !url.starts_with("data:image/") {
                return Err(bad_request(
                    "remote input_image URL is not supported; use an inline data:image URL or \
                     file_id",
                ));
            }
            if !url.split_once(',').is_some_and(|(metadata, payload)| {
                metadata.ends_with(";base64") && !payload.is_empty()
            }) {
                return Err(bad_request("input_image must be a non-empty base64 data URL"));
            }
        }
    }
    Ok(())
}

// Context-window decisions belong to the upstream and the client's local
// history estimator. The gateway enforces decoded wire-byte limits instead;
// serialized telemetry, escaping and audio/image bytes are not token counts.
fn normalize_native_responses_text_format(root: &mut Map<String, Value>) -> CodexGatewayResult<()> {
    let Some(format) = root
        .get_mut("text")
        .and_then(Value::as_object_mut)
        .and_then(|text| text.get_mut("format"))
        .and_then(Value::as_object_mut)
    else {
        return Ok(());
    };
    normalize_strict_output_format(format)
}
fn remove_native_responses_upstream_unsupported_fields(root: &mut Map<String, Value>) {
    for field in NATIVE_RESPONSES_UPSTREAM_UNSUPPORTED_FIELDS {
        root.remove(*field);
    }
}
fn normalize_native_responses_input_roles(root: &mut Map<String, Value>) {
    let Some(input) = root.get_mut("input") else {
        return;
    };
    match input {
        Value::Array(items) => {
            for item in items {
                normalize_native_responses_input_item_role(item);
            }
        },
        Value::Object(_) => normalize_native_responses_input_item_role(input),
        _ => {},
    }
}
fn normalize_native_responses_input_item_role(value: &mut Value) {
    let Some(obj) = value.as_object_mut() else {
        return;
    };
    if obj.get("role").and_then(Value::as_str) == Some("system") {
        obj.insert("role".to_string(), Value::String("developer".to_string()));
    }
}
/// Validate input-item roles in a native `/responses` request body.
///
/// No-op for non-`/v1/responses` paths. Returns a `400` if any input item
/// carries an unsupported role: a Chat-Completions `tool` role gets a targeted
/// message pointing at `function_call_output`, and any other unknown role is
/// rejected with the list of supported roles. Items without a role are left for
/// the upstream.
pub fn validate_native_responses_request(
    path: &str,
    root: &Map<String, Value>,
) -> CodexGatewayResult<()> {
    if path != "/v1/responses" {
        return Ok(());
    }
    validate_native_responses_input_roles(root.get("input"))
}
fn validate_native_responses_input_roles(input: Option<&Value>) -> CodexGatewayResult<()> {
    let Some(Value::Array(items)) = input else {
        return Ok(());
    };

    for (index, item) in items.iter().enumerate() {
        let Some(item_obj) = item.as_object() else {
            continue;
        };
        let Some(role) = item_obj.get("role").and_then(Value::as_str) else {
            continue;
        };
        if NATIVE_RESPONSES_MESSAGE_ROLES.contains(&role) {
            continue;
        }
        if role == "tool" {
            let message = format!(
                "responses input item {index} uses Chat Completions role `tool`; send tool \
                 outputs as `function_call_output` items with `call_id` and `output`"
            );
            return Err(bad_request(&message));
        }
        let message = format!(
            "responses input item {index} has unsupported role `{role}`; supported roles are \
             `assistant`, `developer`, and `user`"
        );
        return Err(bad_request(&message));
    }

    Ok(())
}
/// Normalize malformed replay items at the Codex upstream boundary.
///
/// Codex's `ResponseItem::id_prefix` defines typed IDs (`rs`, `fc`, etc.).
/// A generic `item_*` ID is prefixed but still rejected for those variants.
/// Preserve plaintext by omitting invalid optional IDs (including IDs longer
/// than the upstream's 64-character limit). Malformed encrypted
/// reasoning/compaction items are discarded: opaque provider state cannot be
/// reconstructed here. Valid IDs and unknown future types remain untouched,
/// as do valid tool `call_id`s. Overlong call IDs use a deterministic digest
/// shared by calls and results, including output-only continuations. An ID
/// prefix does not prove payload authenticity.
pub(super) fn normalize_input_replay_items(root: &mut Map<String, Value>) -> bool {
    let Some(Value::Array(items)) = root.get_mut("input") else {
        return false;
    };
    let mut changed = false;
    items.retain_mut(|item| {
        let Some(item_obj) = item.as_object_mut() else {
            return true;
        };
        // Older stream continuations appended -fallback-N to every item ID,
        // including IDs authenticated by an opaque reasoning/checkpoint payload.
        // The new ID can still fit the schema's 64-character limit, but cannot
        // verify against the original ciphertext. Discard the corrupted item;
        // stripping the suffix would guess at a cryptographically bound identity.
        if matches!(
            item_obj.get("type").and_then(Value::as_str),
            Some("reasoning" | "compaction" | "context_compaction")
        ) && item_obj
            .get("encrypted_content")
            .and_then(Value::as_str)
            .is_some_and(|content| !content.trim().is_empty())
            && item_obj
                .get("id")
                .and_then(Value::as_str)
                .and_then(|id| id.rsplit_once("-fallback-"))
                .is_some_and(|(_, attempt)| {
                    !attempt.is_empty() && attempt.bytes().all(|byte| byte.is_ascii_digit())
                })
        {
            changed = true;
            return false;
        }
        if matches!(
            item_obj.get("type").and_then(Value::as_str),
            Some(
                "function_call"
                    | "function_call_output"
                    | "custom_tool_call"
                    | "custom_tool_call_output"
                    | "local_shell_call"
                    | "tool_search_call"
                    | "tool_search_output"
            )
        ) {
            if let Some(Value::String(call_id)) = item_obj.get_mut("call_id") {
                if call_id.len() > 64 && call_id.chars().nth(64).is_some() {
                    // Hash the complete provider ID, including any run suffix.
                    // Truncation would merge distinct tool calls sharing a prefix.
                    // No per-request mapping: partial WS histories need the same ID.
                    *call_id = format!(
                        "call_{}",
                        URL_SAFE_NO_PAD.encode(Sha256::digest(call_id.as_bytes()))
                    );
                    changed = true;
                }
            }
        }
        if item_obj.get("type").and_then(Value::as_str) == Some("reasoning") {
            // Our managed Responses adapter names its reasoning items
            // rs_resp_<UUID-simple>_<output-index>. Their signatures belong
            // to that provider, never to Codex, even when the rs_ prefix is
            // schema-valid. Preserve readable history as an assistant message.
            let managed_item = item_obj
                .get("id")
                .and_then(Value::as_str)
                .and_then(|id| id.strip_prefix("rs_resp_"))
                .and_then(|id| id.split_once('_'))
                .is_some_and(|(id, index)| {
                    id.len() == 32
                        && id.bytes().all(|byte| byte.is_ascii_hexdigit())
                        && !index.is_empty()
                        && index.bytes().all(|byte| byte.is_ascii_digit())
                });
            if managed_item
                || item_obj.get("encrypted_content").and_then(Value::as_str) == Some("cursor-proxy")
            {
                let content: Vec<_> = ["summary", "content"]
                    .into_iter()
                    .flat_map(|field| {
                        item_obj
                            .get(field)
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                    })
                    .filter_map(|part| part.get("text").and_then(Value::as_str))
                    .filter(|text| !text.is_empty())
                    .map(|text| json!({"type":"output_text", "text":text}))
                    .collect();
                changed = true;
                if content.is_empty() {
                    return false;
                }
                *item = json!({"type":"message", "role":"assistant", "content":content});
                return true;
            }
            // Current Codex serializes reasoning_text content. Only known
            // foreign-provider formats above require conversion.
        }
        let item_type = item_obj.get("type").and_then(Value::as_str);
        let expected_prefix = match item_type {
            Some("additional_tools") => Some("at"),
            Some("message") => Some("msg"),
            None if item_obj.contains_key("role") => Some("msg"),
            Some("agent_message") => Some("amsg"),
            Some("reasoning") => Some("rs"),
            Some("local_shell_call") => Some("lsh"),
            Some("function_call") => Some("fc"),
            Some("function_call_output") => Some("fco"),
            Some("custom_tool_call") => Some("ctc"),
            Some("custom_tool_call_output") => Some("ctco"),
            Some("tool_search_call") => Some("tsc"),
            Some("tool_search_output") => Some("tso"),
            Some("web_search_call") => Some("ws"),
            Some("image_generation_call") => Some("ig"),
            Some("compaction" | "context_compaction") => Some("cmp"),
            _ => None,
        };
        if item_obj
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|id| {
                id.chars().nth(64).is_some()
                    || !id.split_once('_').is_some_and(|(prefix, suffix)| {
                        !prefix.is_empty()
                            && !suffix.is_empty()
                            && expected_prefix.is_none_or(|expected| prefix == expected)
                    })
            })
        {
            changed = true;
            // References require a real upstream-owned ID. An invalid one
            // cannot be repaired by inventing a different server-side ID.
            if item_type == Some("item_reference") {
                return false;
            }
            if matches!(item_type, Some("reasoning" | "compaction" | "context_compaction"))
                && item_obj
                    .get("encrypted_content")
                    .and_then(Value::as_str)
                    .is_some_and(|content| !content.trim().is_empty())
            {
                return false;
            }
            item_obj.remove("id");
        }
        true
    });
    changed
}
fn retain_native_compact_fields(root: &mut Map<String, Value>) {
    root.retain(|key, _| is_compact_responses_field(key));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_image_detail_follows_model_capability_and_lite_transport() {
        let request = json!({"input":[
            {"role":"user","content":[{"type":"input_image","image_url":"data:image/png;base64,AA==","detail":"original"}]},
            {"type":"function_call_output","output":[{"type":"input_image","image_url":"data:image/png;base64,AA==","detail":"high"}]}
        ]});
        for (lite, supports_original, expected) in
            [(false, true, Some("original")), (false, false, Some("high")), (true, true, None)]
        {
            let mut root = request.as_object().expect("request object").clone();
            normalize_image_details(&mut root, lite, supports_original);
            assert_eq!(root["input"][0]["content"][0]["detail"].as_str(), expected);
            assert_eq!(
                root["input"][1]["output"][0]["detail"].as_str(),
                if lite { None } else { Some("high") }
            );
        }
    }
}
