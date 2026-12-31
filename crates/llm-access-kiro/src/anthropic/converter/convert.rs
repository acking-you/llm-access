//! Lower normalized client blocks to ordered, paired canonical turns.
//! Materialize the legacy projection only for explicit replay callers.

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
};

#[cfg(test)]
use super::normalize::normalize_request;
#[cfg(test)]
use super::session::resolve_conversation_id_from_metadata;
use super::{
    document::kiro_document_from_block,
    image::get_image_from_source,
    invalid_request,
    model::map_model,
    schema::request_message_contains_image,
    system::build_injected_system_content,
    thinking::apply_legacy_budget_thinking_prefix,
    tool_name::{create_placeholder_tool, map_tool_name},
    tool_pairing::pair,
    tool_result::{extract_tool_result_attachments, extract_tool_result_content},
    tools::{append_structured_output_tool, convert_tools},
    validate::validate_messages_request,
    CanonicalInput, ConversionError, ConversionResult, KiroRequestProfile, NormalizedRequest,
    ResolvedConversationId, KIRO_MAX_CONVERSATION_DOCUMENTS, KIRO_MAX_CURRENT_MESSAGE_IMAGES,
};
#[cfg(test)]
use crate::anthropic::types::MessagesRequest;
use crate::{
    anthropic::types::{ContentBlock, Message as ClientMessage},
    canonical::{
        generate, Assistant, AssistantPart, Conversation, Media, Output, Session, Turn, UserPart,
    },
    wire::{
        AssistantMessage, HistoryAssistantMessage, KiroImage, Message, ReasoningContent,
        ReasoningText, ToolUseEntry,
    },
};

fn trailing_user_message_start(
    messages: &[crate::anthropic::types::Message],
) -> Result<usize, ConversionError> {
    let Some(mut start) = messages.iter().rposition(|message| message.role == "user") else {
        return Err(no_user_message_error(messages));
    };
    while start > 0 && messages[start - 1].role == "user" {
        start -= 1;
    }
    Ok(start)
}

pub fn current_user_message_range(
    messages: &[crate::anthropic::types::Message],
) -> Result<Range<usize>, ConversionError> {
    let end = messages
        .iter()
        .rposition(|message| message.role == "user")
        .map(|index| index + 1)
        .ok_or_else(|| no_user_message_error(messages))?;
    let start = trailing_user_message_start(&messages[..end])?;
    Ok(start..end)
}

pub fn no_user_message_error(messages: &[crate::anthropic::types::Message]) -> ConversionError {
    if messages.is_empty() {
        ConversionError::EmptyMessages
    } else {
        invalid_request("messages must include at least one user message before assistant prefill")
    }
}

pub fn web_search_tool_result_text(
    block: &serde_json::Map<String, serde_json::Value>,
) -> Option<String> {
    let content = block.get("content")?;
    let Some(items) = content.as_array() else {
        return Some(format!("Web search results:\n{content}"));
    };
    let mut lines = Vec::new();
    for item in items {
        let Some(object) = item.as_object() else {
            continue;
        };
        if object.get("type").and_then(serde_json::Value::as_str) != Some("web_search_result") {
            continue;
        }
        let title = object
            .get("title")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("Untitled");
        let url = object
            .get("url")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let snippet = object
            .get("encrypted_content")
            .or_else(|| object.get("snippet"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let mut entry = format!("Result: {title}");
        if !url.is_empty() {
            entry.push_str(&format!("\nURL: {url}"));
        }
        if !snippet.is_empty() {
            entry.push_str(&format!("\nSnippet: {snippet}"));
        }
        lines.push(entry);
    }
    (!lines.is_empty()).then(|| format!("Web search results:\n{}", lines.join("\n\n")))
}

/// Converts an Anthropic `MessagesRequest` into a Kiro `ConversationState`.
///
/// Steps: map model, build history (merging consecutive same-role messages),
/// inject system prompt + thinking prefix, validate tool-result pairing,
/// strip orphaned tool_uses, and assemble the final wire payload.
#[cfg(test)]
pub fn convert_request(req: &MessagesRequest) -> Result<ConversionResult, ConversionError> {
    convert_request_with_validation(req, true)
}

#[cfg(test)]
pub fn convert_request_with_validation(
    req: &MessagesRequest,
    request_validation_enabled: bool,
) -> Result<ConversionResult, ConversionError> {
    let normalized = normalize_request(req)?;
    convert_normalized_request_with_validation(normalized, request_validation_enabled)
}

#[cfg(test)]
pub(crate) fn convert_normalized_request_with_validation(
    normalized: NormalizedRequest,
    request_validation_enabled: bool,
) -> Result<ConversionResult, ConversionError> {
    let resolved_conversation =
        resolve_conversation_id_from_metadata(normalized.request.metadata.as_ref());
    convert_normalized_request_with_resolved_session(
        normalized,
        request_validation_enabled,
        resolved_conversation,
    )
}

pub fn convert_normalized_request_with_resolved_session(
    normalized: NormalizedRequest,
    request_validation_enabled: bool,
    resolved_conversation: ResolvedConversationId,
) -> Result<ConversionResult, ConversionError> {
    convert_normalized_request_with_resolved_session_and_profile(
        normalized,
        request_validation_enabled,
        resolved_conversation,
        None,
    )
}

pub fn convert_normalized_request_with_resolved_session_and_profile(
    normalized: NormalizedRequest,
    request_validation_enabled: bool,
    resolved_conversation: ResolvedConversationId,
    profile: Option<&KiroRequestProfile>,
) -> Result<ConversionResult, ConversionError> {
    let thinking = normalized.request.thinking.clone();
    let mut converted = convert_kiro_conversation(
        normalized,
        request_validation_enabled,
        resolved_conversation,
        profile,
    )?;
    apply_legacy_budget_thinking_prefix(
        thinking.as_ref(),
        &mut converted
            .conversation_state
            .current_message
            .user_input_message,
    );
    Ok(converted)
}

/// Compatibility API for cache anchors and the offline replay tool.
pub fn convert_kiro_conversation(
    normalized: NormalizedRequest,
    request_validation_enabled: bool,
    resolved_conversation: ResolvedConversationId,
    profile: Option<&KiroRequestProfile>,
) -> Result<ConversionResult, ConversionError> {
    let input =
        lower_kiro_request(normalized, request_validation_enabled, resolved_conversation, profile)?;
    Ok(ConversionResult {
        conversation_state: generate::project(&input.canonical, false, None),
        system_prompt: input.canonical.instructions.clone(),
        tool_name_map: input.tool_name_map,
        session_tracking: input.session_tracking,
        has_history_images: input.has_history_images,
        structured_output_tool_name: input.structured_output_tool_name,
    })
}

/// Resolve session, model and tools once before selecting an account.
pub fn lower_kiro_request(
    normalized: NormalizedRequest,
    request_validation_enabled: bool,
    resolved_conversation: ResolvedConversationId,
    profile: Option<&KiroRequestProfile>,
) -> Result<CanonicalInput, ConversionError> {
    let req = &normalized.request;
    let model_id = profile
        .and_then(|profile| profile.upstream_model_id.clone())
        .or_else(|| map_model(&req.model))
        .ok_or_else(|| ConversionError::UnsupportedModel(req.model.clone()))?;
    if request_validation_enabled {
        validate_messages_request(req)?;
    }
    let messages = req.messages.as_slice();
    if messages.is_empty() {
        return Err(ConversionError::EmptyMessages);
    }
    let current_range = current_user_message_range(messages)?;
    let has_history_images = messages[..current_range.start]
        .iter()
        .any(request_message_contains_image);
    let mut tool_name_map = HashMap::new();
    let mut tools = convert_tools(&req.tools, &mut tool_name_map);
    let structured_output_tool_name = append_structured_output_tool(req, &mut tools);
    let system_prompt =
        build_injected_system_content(req, structured_output_tool_name.as_deref(), profile);
    let mut session = Session {
        conversation_id: resolved_conversation.conversation_id,
        root: Some(resolved_conversation.root_conversation_id),
        ..Session::default()
    };
    if let Some(metadata) = &req.metadata {
        if let Some(id) = &metadata.agent_continuation_id {
            if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
                return Err(invalid_request("invalid metadata.agent_continuation_id"));
            }
            session.continuation = Some(id.clone());
        }
        session.spec = match metadata.agent_task_type.as_deref() {
            Some("spectask") => true,
            Some("vibe") | None => false,
            Some(_) => {
                return Err(invalid_request("metadata.agent_task_type must be vibe or spectask"))
            },
        };
    }
    let mut history = Vec::new();
    for group in messages[..current_range.start].chunk_by(|a, b| a.role == b.role) {
        match group.first().map(|m| m.role.as_str()) {
            Some("user") => history.push(Turn::User(user_parts(group, InvalidImagePolicy::Drop)?)),
            Some("assistant") => {
                assistant_phases(group, &model_id, &mut tool_name_map, &mut history)?
            },
            _ => {},
        }
    }
    let mut current = user_parts(&messages[current_range], InvalidImagePolicy::Reject)?;
    pair(&mut history, &mut current);
    let mut documents = HashSet::new();
    for turn in &mut history {
        if let Turn::User(parts) = turn {
            limit_media(parts, &mut documents, false);
        }
    }
    limit_media(&mut current, &mut documents, true);
    if documents.len() > KIRO_MAX_CONVERSATION_DOCUMENTS {
        return Err(invalid_request(format!(
            "Too many documents attached ({}). Maximum is {} per conversation.",
            documents.len(),
            KIRO_MAX_CONVERSATION_DOCUMENTS
        )));
    }
    // Keep declarations for tools which are present only in replayed history.
    let mut declared: HashSet<_> = tools
        .iter()
        .map(|t| t.tool_specification.name.to_lowercase())
        .collect();
    for turn in &history {
        if let Turn::Assistant(phase) = turn {
            for part in &phase.parts {
                if let AssistantPart::Call(call) = part {
                    if declared.insert(call.name.to_lowercase()) {
                        tools.push(create_placeholder_tool(&call.name));
                    }
                }
            }
        }
    }
    let canonical = std::sync::Arc::new(Conversation {
        model: model_id,
        session,
        instructions: system_prompt,
        history,
        current,
        tools,
        tool_bridge: Default::default(),
    });
    Ok(CanonicalInput {
        canonical,
        tool_name_map,
        session_tracking: resolved_conversation.session_tracking,
        has_history_images,
        structured_output_tool_name,
    })
}

fn user_parts(
    messages: &[ClientMessage],
    policy: InvalidImagePolicy,
) -> Result<Vec<UserPart>, ConversionError> {
    let mut parts = Vec::new();
    for message in messages {
        if let Some(text) = message.content.as_str().filter(|s| !s.is_empty()) {
            parts.push(UserPart::Text(text.into()));
            continue;
        }
        for item in message.content.as_array().into_iter().flatten() {
            let Ok(block) = serde_json::from_value::<ContentBlock>(item.clone()) else { continue };
            match block.block_type.as_str() {
                "text" => {
                    if let Some(text) = block.text.filter(|s| !s.trim().is_empty()) {
                        parts.push(UserPart::Text(text));
                    }
                },
                "image" => {
                    if let Some(source) = block.source {
                        if let Some(image) = image_from_source(source, policy)? {
                            parts.push(UserPart::Media(Media::Image(image)));
                        }
                    }
                },
                "document" => {
                    if let Some(source) = block.source {
                        if let Some(document) = kiro_document_from_block(block.name, source)? {
                            parts.push(UserPart::Media(Media::Document(document)));
                        }
                    }
                },
                "tool_result" => {
                    if let Some(id) = block.tool_use_id {
                        let (images, documents) = extract_tool_result_attachments(&block.content)?;
                        parts.push(UserPart::Output(Output {
                            id,
                            failed: block.is_error.unwrap_or(false),
                            text: extract_tool_result_content(&block.content),
                            media: images
                                .into_iter()
                                .map(Media::Image)
                                .chain(documents.into_iter().map(Media::Document))
                                .collect(),
                        }));
                    }
                },
                _ => {},
            }
        }
    }
    Ok(parts)
}

fn limit_media(parts: &mut Vec<UserPart>, documents: &mut HashSet<String>, current: bool) {
    let count = parts
        .iter()
        .map(|part| match part {
            UserPart::Media(Media::Image(_)) => 1,
            UserPart::Output(result) => result
                .media
                .iter()
                .filter(|m| matches!(m, Media::Image(_)))
                .count(),
            _ => 0,
        })
        .sum::<usize>();
    let mut skip = if current { count.saturating_sub(KIRO_MAX_CURRENT_MESSAGE_IMAGES) } else { 0 };
    let mut keep = |media: &Media| match media {
        Media::Document(doc) => documents.insert(doc.name.clone()),
        Media::Image(_) if skip > 0 => {
            skip -= 1;
            false
        },
        Media::Image(_) => true,
    };
    parts.retain_mut(|part| match part {
        UserPart::Media(item) => keep(item),
        UserPart::Output(result) => {
            result.media.retain(&mut keep);
            true
        },
        UserPart::Text(_) => true,
    });
}

/// How to treat an image block whose payload fails decoding/validation.
///
/// The current user turn uses [`InvalidImagePolicy::Reject`] so the client gets
/// an actionable error it can fix. History and `tool_result` images use
/// [`InvalidImagePolicy::Drop`]: that content was already accepted in an earlier
/// request, so a now-detected defect must not retroactively fail the whole
/// conversation.
#[derive(Clone, Copy)]
enum InvalidImagePolicy {
    Reject,
    Drop,
}

fn image_from_source(
    source: crate::anthropic::types::ImageSource,
    invalid_image_policy: InvalidImagePolicy,
) -> Result<Option<KiroImage>, ConversionError> {
    match get_image_from_source(&source) {
        Ok(Some(image)) => Ok(Some(KiroImage::from_base64(image.format, image.data))),
        Ok(None) => Ok(None),
        Err(err) => match invalid_image_policy {
            InvalidImagePolicy::Reject => {
                Err(invalid_request(format!("image block has invalid image data: {err}")))
            },
            InvalidImagePolicy::Drop => Ok(None),
        },
    }
}

// Preserve interleaved calls and prose. Only legacy sealed envelopes need
// their original phase-bound replay validation before entering the same IR.
fn assistant_phases(
    group: &[ClientMessage],
    model: &str,
    names: &mut HashMap<String, String>,
    history: &mut Vec<Turn>,
) -> Result<(), ConversionError> {
    if group
        .iter()
        .filter_map(|m| m.content.as_array())
        .flatten()
        .any(|b| {
            b["type"] == "redacted_thinking"
                && b["data"].as_str().is_some_and(super::replay::is_envelope)
        })
    {
        let messages = group.iter().collect::<Vec<_>>();
        for message in convert_assistant_history(&messages, model, names)? {
            if let Message::Assistant(phase) = message {
                history
                    .push(Turn::Assistant(Assistant::from_phase(phase.assistant_response_message)));
            }
        }
        return Ok(());
    }
    let mut phase = Assistant::default();
    let mut has_seal = false;
    for message in group {
        let mut prose = String::new();
        let mut unsealed = String::new();
        if let Some(text) = message.content.as_str() {
            prose.push_str(text);
        }
        let mut first_text = true;
        let flush =
            |phase: &mut Assistant, prose: &mut String, unsealed: &mut String, first: &mut bool| {
                let mut text = std::mem::take(prose);
                if !unsealed.is_empty() {
                    let thinking = std::mem::take(unsealed);
                    text = if text.is_empty() {
                        format!("<thinking>{thinking}</thinking>")
                    } else {
                        format!("<thinking>{thinking}</thinking>\n\n{text}")
                    };
                }
                if !text.trim().is_empty() {
                    if *first
                        && phase
                            .parts
                            .iter()
                            .any(|part| matches!(part, AssistantPart::Text(_)))
                    {
                        text.insert_str(0, "\n\n");
                    }
                    phase.parts.push(AssistantPart::Text(text));
                    *first = false;
                }
            };
        for item in message.content.as_array().into_iter().flatten() {
            let Ok(block) = serde_json::from_value::<ContentBlock>(item.clone()) else { continue };
            let part = match block.block_type.as_str() {
                "text" => {
                    if let Some(text) = block.text.filter(|s| !s.trim().is_empty()) {
                        prose.push_str(&text);
                    }
                    continue;
                },
                "thinking" => {
                    let Some(text) = block.thinking.filter(|s| !s.is_empty()) else { continue };
                    let Some(signature) = block.signature.filter(|s| !s.is_empty()) else {
                        unsealed.push_str(&text);
                        continue;
                    };
                    AssistantPart::Reasoning(ReasoningContent::ReasoningText {
                        reasoning_text: ReasoningText {
                            text,
                            signature,
                        },
                    })
                },
                "redacted_thinking" => {
                    let Some(redacted_content) = block.data.filter(|s| !s.is_empty()) else {
                        continue;
                    };
                    AssistantPart::Reasoning(ReasoningContent::RedactedContent {
                        redacted_content,
                    })
                },
                "tool_use" => {
                    let (Some(id), Some(name)) = (block.id, block.name) else { continue };
                    let name = map_tool_name(&name, names);
                    AssistantPart::Call(
                        ToolUseEntry::new(id, name)
                            .with_input(block.input.unwrap_or_else(|| serde_json::json!({}))),
                    )
                },
                _ => continue,
            };
            flush(&mut phase, &mut prose, &mut unsealed, &mut first_text);
            if matches!(part, AssistantPart::Reasoning(_)) {
                if has_seal {
                    history.push(Turn::Assistant(std::mem::take(&mut phase)));
                }
                has_seal = true;
            }
            phase.parts.push(part);
        }
        flush(&mut phase, &mut prose, &mut unsealed, &mut first_text);
    }
    if !phase.parts.is_empty() {
        history.push(Turn::Assistant(phase));
    }
    Ok(())
}

// Native history permits consecutive assistant records. Preserve sealed phases
// and their interleaving instead of overwriting all but the last signature.
fn is_sealed_reasoning(block: &serde_json::Value) -> bool {
    block["type"] == "redacted_thinking"
        || (block["type"] == "thinking"
            && block["signature"].as_str().is_some_and(|s| !s.is_empty()))
}

fn convert_assistant_history(
    messages: &[&crate::anthropic::types::Message],
    model_id: &str,
    tool_name_map: &mut HashMap<String, String>,
) -> Result<Vec<Message>, ConversionError> {
    let sealed_count = messages
        .iter()
        .filter_map(|message| message.content.as_array())
        .flatten()
        .filter(|block| is_sealed_reasoning(block))
        .count();
    let mut result = Vec::new();
    if sealed_count > 1 {
        for message in messages {
            if let Some(blocks) = message.content.as_array() {
                if blocks
                    .iter()
                    .filter(|block| is_sealed_reasoning(block))
                    .count()
                    == 1
                {
                    // Each legacy envelope is bound to its original message's
                    // text and tools, not to all consecutive assistant messages.
                    result.extend(super::replay::restore(
                        convert_assistant_message(message, tool_name_map)?,
                        model_id,
                    ));
                    continue;
                }
                let mut remaining = blocks.as_slice();
                while let Some(block) = remaining.first() {
                    let envelope = block["type"] == "redacted_thinking"
                        && block["data"]
                            .as_str()
                            .is_some_and(super::replay::is_envelope);
                    let count = if envelope {
                        // A merged client message can contain several envelopes.
                        // Keep each envelope with the content it authenticates.
                        1 + remaining[1..]
                            .iter()
                            .take_while(|block| !is_sealed_reasoning(block))
                            .count()
                    } else {
                        1
                    };
                    let single = crate::anthropic::types::Message {
                        role: "assistant".to_string(),
                        content: serde_json::json!(&remaining[..count]),
                    };
                    let converted = convert_assistant_message(&single, tool_name_map)?;
                    result.extend(super::replay::restore(converted, model_id));
                    remaining = &remaining[count..];
                }
            } else {
                result.push(Message::Assistant(convert_assistant_message(message, tool_name_map)?));
            }
        }
    } else {
        result.extend(super::replay::restore(
            merge_assistant_messages(messages, tool_name_map)?,
            model_id,
        ));
    }
    Ok(result)
}

fn convert_assistant_message(
    message: &crate::anthropic::types::Message,
    tool_name_map: &mut HashMap<String, String>,
) -> Result<HistoryAssistantMessage, ConversionError> {
    let mut thinking_content = String::new();
    let mut text_content = String::new();
    let mut tool_uses = Vec::new();
    let mut reasoning_content = None;
    match &message.content {
        serde_json::Value::String(text) => text_content = text.clone(),
        serde_json::Value::Array(items) => {
            for item in items {
                if let Ok(block) = serde_json::from_value::<ContentBlock>(item.clone()) {
                    match block.block_type.as_str() {
                        "thinking" => {
                            if let Some(thinking) = block.thinking.filter(|value| !value.is_empty())
                            {
                                if let Some(signature) =
                                    block.signature.filter(|value| !value.is_empty())
                                {
                                    reasoning_content = Some(ReasoningContent::ReasoningText {
                                        reasoning_text: ReasoningText {
                                            text: thinking,
                                            signature,
                                        },
                                    });
                                } else {
                                    thinking_content.push_str(&thinking);
                                }
                            }
                        },
                        "redacted_thinking" => {
                            if let Some(data) = block.data.filter(|value| !value.is_empty()) {
                                reasoning_content = Some(ReasoningContent::RedactedContent {
                                    redacted_content: data,
                                });
                            }
                        },
                        "text" => {
                            if let Some(text) = block.text.filter(|text| !text.trim().is_empty()) {
                                text_content.push_str(&text);
                            }
                        },
                        "tool_use" => {
                            if let (Some(id), Some(name)) = (block.id, block.name) {
                                let mapped_name = map_tool_name(&name, tool_name_map);
                                tool_uses.push(ToolUseEntry::new(id, mapped_name).with_input(
                                    block.input.unwrap_or_else(|| serde_json::json!({})),
                                ));
                            }
                        },
                        _ => {},
                    }
                }
            }
        },
        _ => {},
    }
    // Retain the ordinary tool-only placeholder, but never add text to a
    // sealed phase: replay envelopes are bound to the exact original text.
    let final_content = if !thinking_content.is_empty() {
        if !text_content.is_empty() {
            format!("<thinking>{thinking_content}</thinking>\n\n{text_content}")
        } else {
            format!("<thinking>{thinking_content}</thinking>")
        }
    } else if text_content.is_empty() && !tool_uses.is_empty() && reasoning_content.is_none() {
        " ".to_string()
    } else {
        text_content
    };
    let mut assistant = AssistantMessage::new(final_content);
    if !tool_uses.is_empty() {
        assistant = assistant.with_tool_uses(tool_uses);
    }
    if let Some(reasoning_content) = reasoning_content {
        assistant = assistant.with_reasoning_content(reasoning_content);
    }
    Ok(HistoryAssistantMessage {
        assistant_response_message: assistant,
    })
}

fn merge_assistant_messages(
    messages: &[&crate::anthropic::types::Message],
    tool_name_map: &mut HashMap<String, String>,
) -> Result<HistoryAssistantMessage, ConversionError> {
    if messages.len() == 1 {
        return convert_assistant_message(messages[0], tool_name_map);
    }
    let mut tool_uses = Vec::new();
    let mut content_parts = Vec::new();
    let mut reasoning_content = None;
    for message in messages {
        let converted = convert_assistant_message(message, tool_name_map)?;
        let assistant_message = converted.assistant_response_message;
        if !assistant_message.content.trim().is_empty() {
            content_parts.push(assistant_message.content);
        }
        if let Some(items) = assistant_message.tool_uses {
            tool_uses.extend(items);
        }
        if assistant_message.reasoning_content.is_some() {
            reasoning_content = assistant_message.reasoning_content;
        }
    }
    let content = if content_parts.is_empty() && !tool_uses.is_empty() {
        " ".to_string()
    } else {
        content_parts.join("\n\n")
    };
    let mut assistant = AssistantMessage::new(content);
    if !tool_uses.is_empty() {
        assistant = assistant.with_tool_uses(tool_uses);
    }
    if let Some(reasoning_content) = reasoning_content {
        assistant = assistant.with_reasoning_content(reasoning_content);
    }
    Ok(HistoryAssistantMessage {
        assistant_response_message: assistant,
    })
}


#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::anthropic::types::Message as AnthropicMessage;

    #[test]
    fn consecutive_legacy_envelopes_keep_their_own_bound_content() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let seal = STANDARD.encode(br#"{"id":"r","encrypted_content":"sealed"}"#);
        let messages = ["first", "second"].map(|text| {
            let envelope = serde_json::json!({"version":1,"modelId":"model","slots":[{"redactedContent":seal},{"text":text}]});
            AnthropicMessage {
                role: "assistant".into(),
                content: serde_json::json!([
                    {"type":"redacted_thinking","data":STANDARD.encode(format!(".KAS-LRP1:{envelope}"))},
                    {"type":"text","text":text}
                ]),
            }
        });
        let merged = AnthropicMessage {
            role: "assistant".into(),
            content: serde_json::json!(messages
                .iter()
                .flat_map(|message| message.content.as_array().expect("blocks"))
                .collect::<Vec<_>>()),
        };
        for input in [messages.iter().collect::<Vec<_>>(), vec![&merged]] {
            let result = convert_assistant_history(&input, "model", &mut HashMap::new())
                .expect("valid envelopes");
            let result = serde_json::to_value(result).expect("wire history");
            assert_eq!(result.as_array().expect("history").len(), 4);
            for (index, text) in [(0, "first"), (2, "second")] {
                assert_eq!(
                    result[index]["assistantResponseMessage"]["reasoningContent"]
                        ["redactedContent"],
                    seal
                );
                assert_eq!(result[index + 1]["assistantResponseMessage"]["content"], text);
            }
        }
    }

    #[test]
    fn tool_only_legacy_envelope_does_not_gain_placeholder_text() {
        use base64::{engine::general_purpose::STANDARD, Engine};
        let seal = STANDARD.encode(br#"{"id":"r","encrypted_content":"sealed"}"#);
        let envelope = serde_json::json!({"version":1,"modelId":"model","slots":[{"redactedContent":seal},{"toolUseId":"t"}]});
        let data = STANDARD.encode(format!(".KAS-LRP1:{envelope}"));
        let message = AnthropicMessage {
            role: "assistant".into(),
            content: serde_json::json!([
                {"type":"redacted_thinking","data":data},{"type":"tool_use","id":"t","name":"read","input":{}}
            ]),
        };
        let messages = convert_assistant_history(&[&message], "model", &mut HashMap::new())
            .expect("valid envelope");
        let messages = serde_json::to_value(messages).expect("wire history");
        assert_eq!(messages.as_array().expect("history").len(), 2);
        assert_eq!(
            messages[0]["assistantResponseMessage"]["reasoningContent"]["redactedContent"],
            seal
        );
        assert_eq!(messages[1]["assistantResponseMessage"]["toolUses"][0]["toolUseId"], "t");
    }

    #[test]
    fn assistant_history_preserves_sealed_phases_across_merged_turns() {
        let first = AnthropicMessage {
            role: "assistant".into(),
            content: serde_json::json!([
                {"type":"thinking","thinking":"first","signature":"sig1"},
                {"type":"text","text":"answer"},
                {"type":"redacted_thinking","data":"opaque"},
                {"type":"tool_use","id":"t","name":"read","input":{}}
            ]),
        };
        let second = AnthropicMessage {
            role: "assistant".into(),
            content: serde_json::json!([
                {"type":"thinking","thinking":"last","signature":"sig2"}
            ]),
        };
        let output = convert_assistant_history(&[&first, &second], "model", &mut HashMap::new())
            .expect("valid fixture");
        let value = serde_json::to_value(output).expect("valid fixture");
        assert_eq!(value.as_array().expect("valid fixture").len(), 5);
        assert_eq!(
            value[0]["assistantResponseMessage"]["reasoningContent"]["reasoningText"]["signature"],
            "sig1"
        );
        assert_eq!(value[1]["assistantResponseMessage"]["content"], "answer");
        assert_eq!(
            value[2]["assistantResponseMessage"]["reasoningContent"]["redactedContent"],
            "opaque"
        );
        assert_eq!(value[3]["assistantResponseMessage"]["toolUses"][0]["toolUseId"], "t");
        assert_eq!(
            value[4]["assistantResponseMessage"]["reasoningContent"]["reasoningText"]["signature"],
            "sig2"
        );
    }

    #[test]
    fn convert_assistant_message_tool_use_only_uses_space_placeholder() {
        let message = AnthropicMessage {
            role: "assistant".to_string(),
            content: serde_json::json!([
                {"type": "tool_use", "id": "toolu_01ABC", "name": "read_file", "input": {"path": "/tmp/test.txt"}}
            ]),
        };

        let result = convert_assistant_message(&message, &mut HashMap::new())
            .expect("conversion should succeed");
        assert_eq!(result.assistant_response_message.content, " ");
        let tool_uses = result
            .assistant_response_message
            .tool_uses
            .expect("tool use should exist");
        assert_eq!(tool_uses.len(), 1);
        assert_eq!(tool_uses[0].tool_use_id, "toolu_01ABC");
    }

    #[test]
    fn merge_consecutive_assistant_messages_keeps_thinking_and_tool_use() {
        let first = AnthropicMessage {
            role: "assistant".to_string(),
            content: serde_json::json!([
                {"type": "thinking", "thinking": "Let me think."},
                {"type": "text", "text": " "}
            ]),
        };
        let second = AnthropicMessage {
            role: "assistant".to_string(),
            content: serde_json::json!([
                {"type": "thinking", "thinking": "I should read the file."},
                {"type": "text", "text": "Let me read that file."},
                {"type": "tool_use", "id": "toolu_01ABC", "name": "read_file", "input": {"path": "/tmp/test.txt"}}
            ]),
        };

        let result = merge_assistant_messages(&[&first, &second], &mut HashMap::new())
            .expect("merge should succeed");
        let content = &result.assistant_response_message.content;
        assert!(content.contains("<thinking>"));
        assert!(content.contains("Let me read that file."));
        let tool_uses = result
            .assistant_response_message
            .tool_uses
            .expect("tool use should exist");
        assert_eq!(tool_uses.len(), 1);
        assert_eq!(tool_uses[0].tool_use_id, "toolu_01ABC");
    }
}
