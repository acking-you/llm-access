//! Native /responses handling: instruction injection, field stripping,
//! tool-role repair, validation.


use std::ops::Range;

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
    instructions::codex_default_instructions,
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

/// Set the native Codex instructions used by the upstream model preset.
///
/// The upstream Codex client resolves this text from model metadata rather than
/// taking it from the user's request. The gateway mirrors that boundary by
/// replacing any client-supplied `instructions`.
pub fn set_codex_default_instructions(root: &mut Map<String, Value>) {
    root.insert(
        "instructions".to_string(),
        Value::String(codex_default_instructions().to_string()),
    );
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
    let Some(profile) = profile else {
        if root.get("model").and_then(Value::as_str) == Some("gpt-reserve") {
            // The client resolves this account-specific model. Do not invent a
            // normal-model alias or overwrite its instructions and capabilities.
            let lite = root
                .get("input")
                .and_then(Value::as_array)
                .is_some_and(|input| {
                    input.iter().any(|item| {
                        item.get("type").and_then(Value::as_str) == Some("additional_tools")
                    })
                });
            if lite {
                validate_responses_lite_tool_choice(root)?;
            }
            if lite && !responses_lite_enabled {
                lift_responses_lite_prefix_for_standard(root, true)?;
            } else if lite {
                let input = root
                    .get_mut("input")
                    .and_then(Value::as_array_mut)
                    .expect("Lite input is an array");
                if let Some(prefix) = responses_lite_prefix_range(input)? {
                    input[..prefix.end].rotate_left(prefix.start);
                }
            }
            return Ok(lite && responses_lite_enabled);
        }
        if synthesize_lite_prefix {
            root.entry("reasoning".to_string())
                .or_insert_with(|| json!({"effort": DEFAULT_CODEX_REASONING_EFFORT}));
        }
        return Ok(false);
    };
    normalize_reasoning_for_profile(root, profile)?;
    if let Some(input) = root.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            if item.get("type").and_then(Value::as_str) == Some("configuration_update")
                && item.pointer("/reasoning/effort").is_some()
            {
                normalize_reasoning_for_profile(
                    item.as_object_mut().expect("configuration object"),
                    profile,
                )?;
            }
        }
    }
    normalize_image_details(
        root,
        profile.use_responses_lite && responses_lite_enabled,
        profile.supports_image_detail_original,
    );
    if path == "/v1/responses" {
        ensure_encrypted_reasoning_content(root);
    }
    if !profile.supports_reasoning_summary_parameter {
        root.remove("stream_options");
    }
    if !profile.use_responses_lite || !responses_lite_enabled {
        lift_responses_lite_prefix_for_standard(root, preserve_instructions)?;
        if !preserve_instructions {
            root.insert(
                "instructions".to_string(),
                Value::String(profile.base_instructions.clone()),
            );
        }
        return Ok(false);
    }

    validate_responses_lite_tool_choice(root)?;
    if !matches!(path, "/v1/responses" | "/v1/responses/compact") {
        return Err(bad_request("Responses Lite requires a responses endpoint"));
    }
    if synthesize_lite_prefix {
        synthesize_adapted_responses_lite_prefix(root, profile)?;
    } else {
        normalize_native_responses_lite_prefix(root, profile, preserve_instructions)?;
    }
    // Current Codex always disables top-level parallel tool calls for Responses
    // Lite. Code Mode can still run nested tools concurrently inside one `exec`
    // call; standard Responses requests retain the caller's explicit setting.
    root.insert("parallel_tool_calls".to_string(), Value::Bool(false));
    let reasoning = root
        .entry("reasoning".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| bad_request("responses reasoning must be an object"))?;
    reasoning.insert("context".to_string(), Value::String("all_turns".to_string()));
    Ok(true)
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

/// Remove response-only namespace metadata from historical tool-call items.
///
/// Codex returns `namespace` so the client can dispatch a live tool call, but
/// the Responses request schema does not accept that field when the item is
/// replayed as conversation input. Tool definitions remain untouched.
pub fn strip_responses_input_item_namespaces(root: &mut Map<String, Value>) {
    let Some(input) = root.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    for item in input {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        if matches!(
            item.get("type").and_then(Value::as_str),
            Some("function_call" | "custom_tool_call")
        ) {
            item.remove("namespace");
        }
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
    fn strip(value: &mut Value, lite: bool, supports_original: bool) {
        match value {
            Value::Array(items) => items
                .iter_mut()
                .for_each(|item| strip(item, lite, supports_original)),
            Value::Object(object) => {
                if object.get("type").and_then(Value::as_str) == Some("input_image") {
                    if lite {
                        object.remove("detail");
                    } else if !supports_original
                        && object.get("detail").and_then(Value::as_str) == Some("original")
                    {
                        object.insert("detail".into(), json!("high"));
                    }
                }
                object
                    .values_mut()
                    .for_each(|child| strip(child, lite, supports_original));
            },
            _ => {},
        }
    }

    if let Some(input) = root.get_mut("input") {
        strip(input, lite, supports_original);
    }
}

fn synthesize_adapted_responses_lite_prefix(
    root: &mut Map<String, Value>,
    profile: &CodexModelTransportProfile,
) -> CodexGatewayResult<()> {
    let tools = take_responses_lite_tools(root)?;
    take_responses_lite_instructions(root)?;
    prepend_responses_lite_prefix(root, tools, profile.base_instructions.clone())
}

fn synthesize_native_responses_lite_prefix(
    root: &mut Map<String, Value>,
    profile: &CodexModelTransportProfile,
) -> CodexGatewayResult<()> {
    let tools = take_responses_lite_tools(root)?;
    take_responses_lite_instructions(root)?;
    prepend_responses_lite_prefix(root, tools, profile.base_instructions.clone())
}

fn prepend_responses_lite_prefix(
    root: &mut Map<String, Value>,
    tools: Vec<Value>,
    instructions: String,
) -> CodexGatewayResult<()> {
    let input = root
        .entry("input".to_string())
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or_else(|| bad_request("responses input must be an array"))?;
    if input
        .iter()
        .any(|item| item.get("type").and_then(Value::as_str) == Some("additional_tools"))
    {
        return Err(bad_request(
            "adapted Responses Lite input contains an unexpected additional_tools item",
        ));
    }
    let mut prefix = vec![json!({
        "type": "additional_tools",
        "role": "developer",
        "tools": tools,
    })];
    if !instructions.trim().is_empty() {
        prefix.push(json!({
            "type": "message",
            "role": "developer",
            "content": [{
                "type": "input_text",
                "text": instructions,
            }],
        }));
    }
    input.splice(0..0, prefix);
    Ok(())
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
    let Some(tools) = input
        .first()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("additional_tools"))
        .and_then(|item| item.get("tools"))
    else {
        return false;
    };
    let Ok(tools_payload) = serde_json::to_vec(tools) else {
        return false;
    };
    let prefix_namespace = Uuid::new_v5(&Uuid::NAMESPACE_OID, thread_id.as_bytes());
    let tools_id = format!("at_{}", Uuid::new_v5(&prefix_namespace, &tools_payload));
    let mut changed = false;
    if input[0].get("id").and_then(Value::as_str) != Some(tools_id.as_str()) {
        input[0]
            .as_object_mut()
            .expect("additional_tools is an object")
            .insert("id".to_string(), Value::String(tools_id));
        changed = true;
    }

    let instruction_text = input.get(1).and_then(|item| {
        if !is_responses_lite_instruction_item(item) {
            return None;
        }
        item.get("content")
            .and_then(Value::as_array)
            .and_then(|content| content.first())
            .and_then(|content| content.get("text"))
            .and_then(Value::as_str)
    });
    if let Some(instruction_text) = instruction_text {
        let instruction_id =
            format!("msg_{}", Uuid::new_v5(&prefix_namespace, instruction_text.as_bytes()));
        if input[1].get("id").and_then(Value::as_str) != Some(instruction_id.as_str()) {
            input[1]
                .as_object_mut()
                .expect("Responses Lite instruction is an object")
                .insert("id".to_string(), Value::String(instruction_id));
            changed = true;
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
    preserve_instructions: bool,
) -> CodexGatewayResult<()> {
    let Some(input) = root.get("input").and_then(Value::as_array) else {
        return Ok(());
    };
    let Some(prefix) = responses_lite_prefix_range(input)? else {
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
        let tools = input[prefix.start]
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .expect("Lite tool inventory was validated");
        if preserve_instructions {
            input.remove(prefix.start);
        } else {
            input.drain(prefix);
        }
        tools
    };

    root.insert("tools".to_string(), Value::Array(tools));
    if let Some(reasoning) = root.get_mut("reasoning").and_then(Value::as_object_mut) {
        reasoning.remove("context");
    }
    Ok(())
}

/// Locate the transport prefix independently of relay-prepended instructions.
/// Only instruction messages may precede it; never move tool definitions across
/// conversation history or choose between duplicate inventories.
fn responses_lite_prefix_range(input: &[Value]) -> CodexGatewayResult<Option<Range<usize>>> {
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
            "Responses Lite input must start with exactly one additional_tools item",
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
    let end = start
        + 1
        + usize::from(
            input
                .get(start + 1)
                .is_some_and(is_responses_lite_instruction_item),
        );
    Ok(Some(start..end))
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

fn normalize_native_responses_lite_prefix(
    root: &mut Map<String, Value>,
    profile: &CodexModelTransportProfile,
    preserve_instructions: bool,
) -> CodexGatewayResult<()> {
    let input = root
        .get("input")
        .and_then(Value::as_array)
        .ok_or_else(|| bad_request("Responses Lite requires an input array"))?;
    let Some(mut prefix) = responses_lite_prefix_range(input)? else {
        if root
            .get("previous_response_id")
            .and_then(Value::as_str)
            .is_some()
        {
            // Codex's WebSocket delta omits an unchanged prefix already owned
            // by previous_response_id. Do not append new instructions/tools
            // when the caller sent only the incremental input (or a warmup).
            let tools = take_responses_lite_tools(root)?;
            let instructions = take_responses_lite_instructions(root)?;
            if tools.is_empty() && instructions.is_none() {
                return Ok(());
            }
            let instructions = if preserve_instructions {
                instructions.unwrap_or_default()
            } else {
                profile.base_instructions.clone()
            };
            return prepend_responses_lite_prefix(root, tools, instructions);
        }
        if preserve_instructions {
            let tools = take_responses_lite_tools(root)?;
            let instructions = take_responses_lite_instructions(root)?.unwrap_or_default();
            return prepend_responses_lite_prefix(root, tools, instructions);
        }
        return synthesize_native_responses_lite_prefix(root, profile);
    };

    let instructions = take_responses_lite_instructions(root)?;
    let tools = take_responses_lite_tools(root)?;
    let input = root
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .expect("validated Lite input");
    if !tools.is_empty() {
        let additional_tools = input
            .get_mut(prefix.start)
            .and_then(Value::as_object_mut)
            .expect("Responses Lite additional_tools item was validated as an object");
        // Top-level fields describe the current standard Responses request.
        // When both encodings are present, they replace the stale Lite prefix.
        additional_tools.insert("tools".to_string(), Value::Array(tools));
    }
    if preserve_instructions {
        if let Some(instructions) = instructions {
            input.insert(prefix.start + 1, responses_lite_instruction_item(&instructions));
            prefix.end += 1;
        }
    } else {
        let item = responses_lite_instruction_item(&profile.base_instructions);
        if prefix.len() == 2 {
            input[prefix.start + 1] = item;
        } else {
            input.insert(prefix.start + 1, item);
            prefix.end += 1;
        }
    }
    // Keep the tools and their reserved instructions together. Moving only the
    // tools would let the base-instruction replacement erase a leading message.
    input[..prefix.end].rotate_left(prefix.start);
    Ok(())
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
    validate_responses_context_window(root, profile)
}

/// Reject remote media references before they consume an upstream account.
/// Native Codex sends inline data URLs or uploaded file ids; arbitrary network
/// fetches are neither deterministic nor part of that contract.
pub fn validate_responses_media_urls(root: &Map<String, Value>) -> CodexGatewayResult<()> {
    fn visit(value: &Value, path: &str) -> CodexGatewayResult<()> {
        match value {
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    visit(item, &format!("{path}/{index}"))?;
                }
            },
            Value::Object(object) => {
                if object.get("type").and_then(Value::as_str) == Some("input_image") {
                    if let Some(url) = object.get("image_url").and_then(Value::as_str) {
                        if !url.starts_with("data:image/") {
                            return Err(bad_request(&format!(
                                "remote input_image URL is not supported at `{path}/image_url`; \
                                 use an inline data:image URL or file_id"
                            )));
                        }
                        if !url.split_once(',').is_some_and(|(metadata, payload)| {
                            metadata.ends_with(";base64") && !payload.is_empty()
                        }) {
                            return Err(bad_request(&format!(
                                "input_image must be a non-empty base64 data URL at \
                                 `{path}/image_url`"
                            )));
                        }
                    }
                }
                for (key, child) in object {
                    visit(child, &format!("{path}/{key}"))?;
                }
            },
            _ => {},
        }
        Ok(())
    }
    visit(&Value::Object(root.clone()), "$")
}

/// Apply the byte-based absolute context ceiling used by current Codex before
/// routing.
///
/// `context_window` is the model's default client-side compaction window, while
/// `max_context_window` is the largest supported explicit override. The gateway
/// cannot observe a client's local override, so rejecting against the default
/// would incorrectly block valid long-context requests before they reach the
/// upstream. Keep the default in the public catalog, but enforce the absolute
/// maximum here.
pub fn validate_responses_context_window(
    root: &Map<String, Value>,
    profile: Option<&CodexModelTransportProfile>,
) -> CodexGatewayResult<()> {
    let Some(profile) = profile else {
        return Ok(());
    };
    let Some(context_window) = profile.max_context_window.or(profile.context_window) else {
        return Ok(());
    };
    let context_window =
        context_window.saturating_mul(profile.effective_context_window_percent) / 100;
    let mut estimated_bytes = serde_json::to_vec(root)
        .map(|bytes| u64::try_from(bytes.len()).unwrap_or(u64::MAX))
        .unwrap_or(u64::MAX);
    fn adjustments(value: &Value, removed: &mut u64, added: &mut u64) {
        match value {
            Value::Array(items) => {
                for item in items {
                    adjustments(item, removed, added);
                }
            },
            Value::Object(object) => {
                if object.get("type").and_then(Value::as_str) == Some("input_image") {
                    if let Some(url) = object.get("image_url").and_then(Value::as_str) {
                        if let Some((_, payload)) = url.split_once(',') {
                            *removed = removed.saturating_add(payload.len() as u64);
                            *added = added.saturating_add(7_373);
                        }
                    }
                }
                if matches!(
                    object.get("type").and_then(Value::as_str),
                    Some("reasoning" | "compaction" | "context_compaction")
                ) {
                    if let Some(content) = object.get("encrypted_content").and_then(Value::as_str) {
                        let replacement = content.len().saturating_mul(3) / 4;
                        *removed = removed.saturating_add(content.len() as u64);
                        *added = added.saturating_add(replacement.saturating_sub(650) as u64);
                    }
                }
                for child in object.values() {
                    adjustments(child, removed, added);
                }
            },
            _ => {},
        }
    }
    let mut removed = 0;
    let mut added = 0;
    adjustments(&Value::Object(root.clone()), &mut removed, &mut added);
    estimated_bytes = estimated_bytes
        .saturating_sub(removed)
        .saturating_add(added);
    let estimated_tokens = estimated_bytes.saturating_add(3) / 4;
    if estimated_tokens >= context_window {
        return Err(bad_request(&format!(
            "estimated Codex input is {estimated_tokens} tokens, exceeding the \
             {context_window}-token context window"
        )));
    }
    Ok(())
}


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
            // Codex accepts encrypted reasoning and summaries, but its input
            // schema limits reasoning.content to an empty array. Plaintext
            // output reasoning from another provider is not replayable here.
            if item_obj
                .get("content")
                .and_then(Value::as_array)
                .is_some_and(|c| !c.is_empty())
            {
                item_obj.remove("content");
                changed = true;
            }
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

    #[test]
    fn long_context_validation_uses_the_model_maximum_override() {
        let profile = codex_model_transport_profile("gpt-5.6-sol")
            .expect("bundled catalog should parse")
            .expect("GPT-5.6 Sol profile should exist");
        assert_eq!(profile.context_window, Some(272_000));
        assert_eq!(profile.max_context_window, Some(872_000));

        let accepted = json!({
            "model": "gpt-5.6-sol",
            "input": "x".repeat(1_200_000),
        });
        validate_responses_context_window(
            accepted.as_object().expect("request object"),
            Some(&profile),
        )
        .expect("roughly 300k tokens should be below the maximum override");

        let rejected = json!({
            "model": "gpt-5.6-sol",
            "input": "x".repeat(3_400_000),
        });
        let error = validate_responses_context_window(
            rejected.as_object().expect("request object"),
            Some(&profile),
        )
        .expect_err("roughly 850k tokens should exceed the effective maximum");
        assert!(error.message.contains("828400-token context window"));
    }
}
