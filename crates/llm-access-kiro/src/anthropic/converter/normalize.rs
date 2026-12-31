//! Request normalization pipeline: per-message normalization, normalization
//! event recording, and the top-level `normalize_request` entry point.

use std::borrow::Cow;

use super::{
    convert::{no_user_message_error, web_search_tool_result_text},
    document::normalize_user_document_block,
    system::{cleaned_system_message_text, system_message_from_role_message},
    tool_name::rewrite_duplicate_tool_use_ids,
    tool_result::extract_tool_result_content,
    tools::normalize_tools,
    ConversionError, NormalizationEvent, NormalizedRequest, SystemRoleDisposition,
};
use crate::anthropic::types::{MessagesRequest, SystemMessage};

const CLAUDE_CODE_CLI_SYSTEM_LINE: &str =
    "You are Claude Code, Anthropic's official CLI for Claude.";
const CLAUDE_AGENT_SDK_SYSTEM_LINE: &str =
    "You are a Claude agent, built on Anthropic's Claude Agent SDK.";

pub fn push_normalization_event(
    events: &mut Vec<NormalizationEvent>,
    message_index: usize,
    role: &str,
    content_block_index: Option<usize>,
    block_type: Option<&str>,
    action: &'static str,
    reason: &'static str,
) {
    events.push(NormalizationEvent {
        message_index,
        role: role.to_string(),
        content_block_index,
        block_type: block_type.map(str::to_string),
        action,
        reason,
    });
}

fn normalize_message(
    message: &crate::anthropic::types::Message,
    message_index: usize,
    events: &mut Vec<NormalizationEvent>,
) -> Result<Option<crate::anthropic::types::Message>, ConversionError> {
    match &message.content {
        serde_json::Value::String(text) => {
            if text.trim().is_empty() && matches!(message.role.as_str(), "user" | "assistant") {
                push_normalization_event(
                    events,
                    message_index,
                    &message.role,
                    None,
                    None,
                    "drop_message",
                    "whitespace_only_string_message",
                );
                Ok(None)
            } else {
                Ok(Some(message.clone()))
            }
        },
        serde_json::Value::Array(items) => {
            let mut retained_items = Vec::with_capacity(items.len());
            for (block_index, item) in items.iter().enumerate() {
                let Some(obj) = item.as_object() else {
                    retained_items.push(item.clone());
                    continue;
                };
                let Some(block_type) = obj.get("type").and_then(serde_json::Value::as_str) else {
                    retained_items.push(item.clone());
                    continue;
                };

                if message.role == "assistant"
                    && matches!(block_type, "thinking" | "redacted_thinking")
                {
                    if let Some(plain) = llm_access_support::provider_replay::foreign_thinking(
                        item,
                        llm_access_support::provider_replay::Source::Kiro,
                    )
                    .map_err(|error| super::invalid_request(error.to_string()))?
                    {
                        let has_text = plain["text"].as_str().is_some_and(|text| !text.is_empty());
                        if has_text {
                            retained_items.push(plain);
                        }
                        push_normalization_event(
                            events,
                            message_index,
                            &message.role,
                            Some(block_index),
                            Some(block_type),
                            if has_text { "rewrite_content_block" } else { "drop_content_block" },
                            if has_text {
                                "foreign_provider_reasoning_preserved_as_text"
                            } else {
                                "foreign_provider_opaque_reasoning_omitted"
                            },
                        );
                        continue;
                    }
                }

                if message.role == "user" && block_type == "document" {
                    retained_items.push(normalize_user_document_block(
                        obj,
                        message_index,
                        block_index,
                        events,
                    )?);
                    continue;
                }

                if message.role == "assistant" && block_type == "server_tool_use" {
                    push_normalization_event(
                        events,
                        message_index,
                        &message.role,
                        Some(block_index),
                        Some(block_type),
                        "drop_content_block",
                        "server_tool_use_not_representable_in_kiro_history",
                    );
                    continue;
                }

                if message.role == "assistant" && block_type == "web_search_tool_result" {
                    if let Some(text) = web_search_tool_result_text(obj) {
                        retained_items.push(serde_json::json!({
                            "type": "text",
                            "text": text
                        }));
                    }
                    push_normalization_event(
                        events,
                        message_index,
                        &message.role,
                        Some(block_index),
                        Some(block_type),
                        "rewrite_content_block",
                        "web_search_tool_result_converted_to_text",
                    );
                    continue;
                }

                if message.role == "assistant" && block_type == "tool_result" {
                    let content = extract_tool_result_content(&obj.get("content").cloned());
                    if !content.trim().is_empty() {
                        retained_items.push(serde_json::json!({
                            "type": "text",
                            "text": content
                        }));
                    }
                    push_normalization_event(
                        events,
                        message_index,
                        &message.role,
                        Some(block_index),
                        Some(block_type),
                        if content.trim().is_empty() {
                            "drop_content_block"
                        } else {
                            "rewrite_content_block"
                        },
                        "assistant_tool_result_converted_to_text",
                    );
                    continue;
                }

                let drop_reason = match block_type {
                    // Opaque provider state cannot be reconstructed from malformed
                    // bytes. Keep the surrounding assistant text and tool calls.
                    "redacted_thinking" if message.role == "assistant" => obj
                        .get("data")
                        .and_then(serde_json::Value::as_str)
                        .filter(|data| !data.trim().is_empty())
                        .filter(|data| !super::replay::valid_redacted_content(data))
                        .map(|_| "invalid_redacted_content_base64"),
                    "text" => obj
                        .get("text")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|text| text.trim().is_empty())
                        .then_some("whitespace_only_text_block"),
                    "thinking" => obj
                        .get("thinking")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|thinking| thinking.trim().is_empty())
                        .then_some("whitespace_only_thinking_block"),
                    _ => None,
                };

                if let Some(reason) = drop_reason {
                    push_normalization_event(
                        events,
                        message_index,
                        &message.role,
                        Some(block_index),
                        Some(block_type),
                        "drop_content_block",
                        reason,
                    );
                    continue;
                }

                retained_items.push(item.clone());
            }

            if retained_items.is_empty() {
                push_normalization_event(
                    events,
                    message_index,
                    &message.role,
                    None,
                    None,
                    "drop_message",
                    "message_became_empty_after_normalization",
                );
                Ok(None)
            } else {
                Ok(Some(crate::anthropic::types::Message {
                    role: message.role.clone(),
                    content: serde_json::Value::Array(retained_items),
                }))
            }
        },
        serde_json::Value::Null if matches!(message.role.as_str(), "user" | "assistant") => {
            push_normalization_event(
                events,
                message_index,
                &message.role,
                None,
                None,
                "drop_message",
                "null_message_content",
            );
            Ok(None)
        },
        _ => Ok(Some(message.clone())),
    }
}

fn system_role_disposition(
    message: &crate::anthropic::types::Message,
    message_index: usize,
    prefix_open: bool,
) -> Result<SystemRoleDisposition, ConversionError> {
    let Some(text) =
        cleaned_system_message_text(&system_message_from_role_message(message, message_index)?)
    else {
        return Ok(SystemRoleDisposition::DropEmpty);
    };

    if prefix_open && is_stable_system_prefix_message(&text) {
        return Ok(SystemRoleDisposition::StableSystemPrefix(SystemMessage {
            text,
        }));
    }
    if let Some(payload) = interrupted_user_message_payload(&text) {
        return Ok(SystemRoleDisposition::PreserveInOrderUserContext {
            message: crate::anthropic::types::Message {
                role: "user".to_string(),
                content: serde_json::Value::String(payload),
            },
            reason: "interrupted_user_message_preserved_as_user_context",
        });
    }
    if is_dynamic_system_noise(&text) {
        return Ok(SystemRoleDisposition::DropDynamicNoise);
    }

    Ok(SystemRoleDisposition::PreserveInOrderUserContext {
        message: crate::anthropic::types::Message {
            role: "user".to_string(),
            content: serde_json::Value::String(format!(
                "<system_context>\n{text}\n</system_context>"
            )),
        },
        reason: "system_role_preserved_in_order_as_user_context",
    })
}

fn is_stable_system_prefix_message(text: &str) -> bool {
    let trimmed = text.trim_start();
    trimmed.starts_with("SessionStart hook additional context:")
        || text
            .lines()
            .map(str::trim_start)
            .any(|line| line == CLAUDE_CODE_CLI_SYSTEM_LINE || line == CLAUDE_AGENT_SDK_SYSTEM_LINE)
}

fn interrupted_user_message_payload(text: &str) -> Option<String> {
    let body = text
        .trim_start()
        .strip_prefix("The user sent a new message while you were working:")?;
    let payload = body
        .split_once("\n\nIMPORTANT:")
        .map_or(body, |(payload, _)| payload)
        .trim();
    (!payload.is_empty()).then(|| payload.to_string())
}

fn is_dynamic_system_noise(text: &str) -> bool {
    let trimmed = text.trim_start();
    trimmed.starts_with("The task tools haven't been used recently.")
}

// Performs a conservative cleanup pass before validation/conversion.
//
// This stage is intentionally narrow:
// - Drop trailing turns after the last user message because they can never
//   affect the request sent upstream.
// - Keep initial SessionStart `system` role turns in the Anthropic top-level
//   `system` field, drop known dynamic continuation noise, and preserve unknown
//   `system` role turns in-order as user context.
// - Promote OpenAI-style `developer` role turns into the Anthropic top-level
//   `system` field because they are developer instructions, not conversation
//   turns.
// - Remove whitespace-only text/thinking blocks and any message that becomes an
//   empty no-op after that cleanup.
// - Keep malformed/unknown structures intact so the strict validator can still
//   reject genuinely broken payloads instead of silently guessing.
//
// The goal is to accept harmless transport noise from upstream proxies without
// inventing new semantics or rewriting the conversation history.
pub fn normalize_request(req: &MessagesRequest) -> Result<NormalizedRequest, ConversionError> {
    let mut normalized = normalize_request_structure(req)?;
    normalized.image_preprocessing =
        super::super::image_preprocessing::normalize_images(&mut normalized.request)?;
    Ok(normalized)
}

pub(crate) fn normalize_request_structure(
    req: &MessagesRequest,
) -> Result<NormalizedRequest, ConversionError> {
    if !req.messages.iter().any(|message| message.role == "user") {
        return Err(no_user_message_error(&req.messages));
    }
    let mut events = Vec::new();
    let mut preprocessed_messages: Vec<Cow<'_, crate::anthropic::types::Message>> =
        Vec::with_capacity(req.messages.len());
    let mut preprocessed_message_index_map = Vec::with_capacity(req.messages.len());
    let mut system_messages = req.system.clone().unwrap_or_default();
    let mut prefix_open = true;

    for (message_index, message) in req.messages.iter().enumerate() {
        prefix_open &= message.role != "assistant";
        match message.role.as_str() {
            "system" => match system_role_disposition(message, message_index, prefix_open)? {
                SystemRoleDisposition::StableSystemPrefix(system_message) => {
                    system_messages.push(system_message);
                    push_normalization_event(
                        &mut events,
                        message_index,
                        &message.role,
                        None,
                        None,
                        "promote_message",
                        "stable_system_role_promoted_to_top_level",
                    );
                },
                SystemRoleDisposition::DropDynamicNoise => {
                    push_normalization_event(
                        &mut events,
                        message_index,
                        &message.role,
                        None,
                        None,
                        "drop_message",
                        "dynamic_system_noise_for_cache_stability",
                    );
                },
                SystemRoleDisposition::DropEmpty => {
                    push_normalization_event(
                        &mut events,
                        message_index,
                        &message.role,
                        None,
                        None,
                        "drop_message",
                        "empty_system_role_message",
                    );
                },
                SystemRoleDisposition::PreserveInOrderUserContext {
                    message: converted_message,
                    reason,
                } => {
                    push_normalization_event(
                        &mut events,
                        message_index,
                        &message.role,
                        None,
                        None,
                        "convert_message",
                        reason,
                    );
                    preprocessed_message_index_map.push(message_index);
                    preprocessed_messages.push(Cow::Owned(converted_message));
                },
            },
            "developer" => {
                let Some(text) = cleaned_system_message_text(&system_message_from_role_message(
                    message,
                    message_index,
                )?) else {
                    push_normalization_event(
                        &mut events,
                        message_index,
                        &message.role,
                        None,
                        None,
                        "drop_message",
                        "empty_developer_role_message",
                    );
                    continue;
                };
                system_messages.push(SystemMessage {
                    text,
                });
                push_normalization_event(
                    &mut events,
                    message_index,
                    &message.role,
                    None,
                    None,
                    "promote_message",
                    "developer_role_promoted_to_top_level",
                );
            },
            _ => {
                preprocessed_message_index_map.push(message_index);
                preprocessed_messages.push(Cow::Borrowed(message));
            },
        }
    }

    let last_user_idx = preprocessed_messages
        .iter()
        .rposition(|message| message.role == "user")
        .ok_or_else(|| no_user_message_error(&req.messages))?;
    let mut current_user_start = last_user_idx;
    while current_user_start > 0 && preprocessed_messages[current_user_start - 1].role == "user" {
        current_user_start -= 1;
    }
    let mut normalized_messages = Vec::with_capacity(last_user_idx + 1);
    let mut message_index_map = Vec::with_capacity(last_user_idx + 1);
    let mut drop_assistant_after_empty_user_noop = false;

    for (message_index, message) in preprocessed_messages.iter().enumerate() {
        let original_message_index = preprocessed_message_index_map[message_index];
        if message_index > last_user_idx {
            push_normalization_event(
                &mut events,
                original_message_index,
                &message.role,
                None,
                None,
                "drop_message",
                "trailing_after_last_user",
            );
            continue;
        }

        if drop_assistant_after_empty_user_noop {
            if message.role == "assistant" {
                push_normalization_event(
                    &mut events,
                    original_message_index,
                    &message.role,
                    None,
                    None,
                    "drop_message",
                    "assistant_after_empty_user_noop",
                );
                continue;
            }
            if message.role == "user" {
                drop_assistant_after_empty_user_noop = false;
            }
        }

        let drop_empty_user_noop = message.role == "user" && message_index < current_user_start;
        match normalize_message(message.as_ref(), original_message_index, &mut events)? {
            Some(normalized) => {
                message_index_map.push(original_message_index);
                normalized_messages.push(normalized);
            },
            None => {
                if drop_empty_user_noop {
                    drop_assistant_after_empty_user_noop = true;
                }
            },
        }
    }

    if let Some(last_retained_user_idx) = normalized_messages
        .iter()
        .rposition(|message| message.role == "user")
    {
        for dropped_index in last_retained_user_idx + 1..normalized_messages.len() {
            push_normalization_event(
                &mut events,
                message_index_map[dropped_index],
                &normalized_messages[dropped_index].role,
                None,
                None,
                "drop_message",
                "trailing_after_last_retained_user",
            );
        }
        normalized_messages.truncate(last_retained_user_idx + 1);
        message_index_map.truncate(last_retained_user_idx + 1);
    } else {
        normalized_messages.clear();
        message_index_map.clear();
    }

    let catalog = llm_access_support::tool_additions::resolve(
        req.tools.as_deref().unwrap_or_default(),
        req.messages.iter().map(|m| (m.role.as_str(), &m.content)),
        |tool| &tool.name,
    )
    .map_err(|error| super::invalid_request(error.to_string()))?;
    let (normalized_tools, tool_normalization_events, tool_validation_summary) = normalize_tools(
        (req.tools.is_some() || !catalog.tools.is_empty()).then_some(&catalog.tools),
    )?;

    rewrite_duplicate_tool_use_ids(NormalizedRequest {
        request: MessagesRequest {
            model: req.model.clone(),
            _max_tokens: req._max_tokens,
            messages: normalized_messages,
            stream: req.stream,
            system: (!system_messages.is_empty()).then_some(system_messages),
            tools: normalized_tools,
            _tool_choice: req._tool_choice.clone(),
            thinking: req.thinking.clone(),
            output_config: req.output_config.clone(),
            metadata: req.metadata.clone(),
        },
        tool_use_id_rewrites: Vec::new(),
        image_preprocessing: Default::default(),
        normalization_events: events,
        tool_normalization_events,
        tool_validation_summary,
        message_index_map,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;
    use crate::anthropic::converter::convert::convert_request;

    #[test]
    fn foreign_replay_never_overwrites_native_reasoning_or_tool_history() {
        for (native, expected_reasoning) in [
            (None, Value::Null),
            (
                Some(
                    json!({"type":"thinking","thinking":"native plan","signature":"native-signature"}),
                ),
                json!({"reasoningText":{"text":"native plan","signature":"native-signature"}}),
            ),
            (
                Some(json!({"type":"redacted_thinking","data":"bmF0aXZlKz0="})),
                json!({"redactedContent":"bmF0aXZlKz0="}),
            ),
        ] {
            let mut blocks = Vec::new();
            let foreign=llm_access_support::provider_replay::encode(llm_access_support::provider_replay::Source::Grok, &json!({"type":"reasoning","id":"rs_x","summary":[],"encrypted_content":"opaque"})).expect("foreign reasoning");
            blocks.extend(native);
            blocks.extend([
                json!({"type":"redacted_thinking","data":"foreign:opaque"}),
                json!({"type":"redacted_thinking","data":"YWJj===="}),
                json!({"type":"redacted_thinking","data":"AA==AA=="}),
                json!({"type":"redacted_thinking","data":foreign}),
                json!({"type":"redacted_thinking","data":foreign}),
                json!({"type":"text","text":"grok_reasoning_v1:visible user data"}),
                json!({"type":"tool_use","id":"call_1","name":"lookup","input":{"data":"grok_reasoning_v1:argument"}}),
            ]);
            let req: MessagesRequest = serde_json::from_value(json!({
                "model":"claude-opus-5","max_tokens":128,
                "messages":[
                    {"role":"user","content":"Look this up."},
                    {"role":"assistant","content":blocks},
                    {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"grok_reasoning_v1:tool output"}]}
                ]
            })).expect("valid Messages request");
            let normalized = normalize_request(&req).expect("cross-provider history");
            assert_eq!(
                req.messages[1].content,
                json!(blocks),
                "source history must remain available to fallback providers"
            );
            assert_eq!(
                normalized
                    .normalization_events
                    .iter()
                    .filter(|event| event.reason == "foreign_provider_opaque_reasoning_omitted"
                        && event.action == "drop_content_block")
                    .count(),
                2
            );
            assert_eq!(
                normalized.normalization_events.iter().filter(|event|
                    event.reason == "invalid_redacted_content_base64"
                        && event.action == "drop_content_block"
                        && event.message_index == 1
                ).count(),
                3
            );
            let converted = convert_request(&req).expect("valid native request");
            let wire = serde_json::to_value(converted.conversation_state)
                .expect("serializable native request");
            let assistant = &wire["history"][1]["assistantResponseMessage"];
            assert_eq!(assistant["reasoningContent"], expected_reasoning);
            assert_eq!(assistant["content"], "grok_reasoning_v1:visible user data");
            assert_eq!(assistant["toolUses"][0]["input"]["data"], "grok_reasoning_v1:argument");
            let result = &wire["currentMessage"]["userInputMessage"]["userInputMessageContext"]
                ["toolResults"][0];
            assert_eq!(result["toolUseId"], "call_1");
            assert_eq!(result["content"][0]["text"], "grok_reasoning_v1:tool output");
        }
    }

    #[test]
    fn system_tool_additions_preserve_context_and_update_the_current_catalog() {
        let mut req: MessagesRequest = serde_json::from_value(json!({
            "model":"claude-opus-5", "max_tokens":128,
            "tools":[{"name":"lookup","input_schema":{"type":"object"},"defer_loading":true}],
            "messages":[
                {"role":"user","content":"Read the file."},
                {"role":"system","content":[
                    {"type":"text","text":"Preserve this instruction."},
                    {"type":"tool_addition","tool":{"type":"tool_reference","name":"lookup"}},
                    {"type":"tool_addition","tool":{"type":"tool_definition","definition":{
                        "name":"read","description":"Read a file","input_schema":{"type":"object"}
                    }}}
                ]},
                {"role":"system","content":[
                    {"type":"tool_addition","tool":{"type":"tool_reference","name":"read"}}
                ]}
            ]
        }))
        .expect("system tool updates");
        let converted = convert_request(&req).expect("resolve both kinds of addition");
        let wire = serde_json::to_value(converted.conversation_state).expect("wire request");
        let user = &wire["currentMessage"]["userInputMessage"];
        assert!(user["content"]
            .as_str()
            .expect("text")
            .contains("Preserve this instruction."));
        let tools = user["userInputMessageContext"]["tools"]
            .as_array()
            .expect("tools");
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["toolSpecification"]["name"], "lookup");
        assert_eq!(tools[1]["toolSpecification"]["description"], "Read a file");
        assert!(!wire.to_string().contains("tool_addition"));
        assert_eq!(req.tools.as_ref().expect("original catalog").len(), 1);

        for invalid in [
            json!({"type":"tool_reference","name":"missing"}),
            json!({"type":"tool_definition","definition":{"name":"broken"}}),
            json!(null),
        ] {
            req.messages[1].content[1]["tool"] = invalid;
            assert!(normalize_request(&req).is_err());
        }
    }
}
