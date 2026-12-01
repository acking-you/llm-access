//! Conversion pipeline: turns a normalized request into a Kiro
//! `ConversationState` by assembling history and the current user turn,
//! merging consecutive same-role messages, and deduplicating documents.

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
    tool_name::{collect_history_tool_names, create_placeholder_tool, map_tool_name},
    tool_pairing::{
        prune_orphaned_history_tool_results, remove_orphaned_tool_uses, validate_tool_pairing,
    },
    tool_result::{extract_tool_result_attachments, extract_tool_result_content},
    tools::{append_structured_output_tool, convert_tools},
    validate::validate_messages_request,
    ConversionError, ConversionResult, KiroRequestProfile, NormalizedRequest,
    ProcessedMessageContent, ResolvedConversationId, EMPTY_DOCUMENT_PLACEHOLDER,
    EMPTY_TOOL_RESULT_PLACEHOLDER, KIRO_MAX_CONVERSATION_DOCUMENTS,
    KIRO_MAX_CURRENT_MESSAGE_IMAGES,
};
#[cfg(test)]
use crate::anthropic::types::MessagesRequest;
use crate::{
    anthropic::types::ContentBlock,
    wire::{
        AssistantMessage, ConversationState, CurrentMessage, HistoryAssistantMessage,
        HistoryUserMessage, KiroDocument, KiroImage, Message, ReasoningContent, ReasoningText,
        ToolResult, ToolUseEntry, UserInputMessage, UserInputMessageContext, UserMessage,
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

/// Build the conversation before the selected account's reasoning controls
/// are applied.
pub fn convert_kiro_conversation(
    normalized: NormalizedRequest,
    request_validation_enabled: bool,
    resolved_conversation: ResolvedConversationId,
    profile: Option<&KiroRequestProfile>,
) -> Result<ConversionResult, ConversionError> {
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
    let current_messages = messages[current_range.clone()].iter().collect::<Vec<_>>();
    let has_history_images = messages[..current_range.start]
        .iter()
        .any(request_message_contains_image);

    let mut user_input = merge_current_user_messages(&current_messages, &model_id)?;
    let mut tool_name_map = HashMap::new();
    let mut tools = convert_tools(&req.tools, &mut tool_name_map);
    let structured_output_tool_name = append_structured_output_tool(req, &mut tools);
    let system_prompt =
        build_injected_system_content(req, structured_output_tool_name.as_deref(), profile);
    let mut history = build_history(
        &messages[..current_range.start],
        &model_id,
        &mut tool_name_map,
        system_prompt.as_deref(),
    )?;
    dedupe_history_and_current_documents(&mut history, &mut user_input)?;
    prune_orphaned_history_tool_results(&mut history);
    let current_tool_results = user_input.user_input_message_context.tool_results.clone();
    let (validated_tool_results, orphaned_tool_use_ids) =
        validate_tool_pairing(&history, &current_tool_results);
    remove_orphaned_tool_uses(&mut history, &orphaned_tool_use_ids);

    // Inject placeholder tool specs for tools that appear in history but
    // are not in the current tool set, so Kiro accepts the conversation.
    let existing_tool_names: HashSet<String> = tools
        .iter()
        .map(|tool| tool.tool_specification.name.to_lowercase())
        .collect();
    for tool_name in collect_history_tool_names(&history) {
        if !existing_tool_names.contains(&tool_name.to_lowercase()) {
            tools.push(create_placeholder_tool(&tool_name));
        }
    }

    let mut context = user_input.user_input_message_context.clone();
    if !tools.is_empty() {
        context = context.with_tools(tools);
    }
    context = context.with_tool_results(validated_tool_results);
    user_input = user_input.with_context(context).with_origin("AI_EDITOR");

    let mut conversation_state = ConversationState::new(resolved_conversation.conversation_id)
        .with_root_conversation_id(resolved_conversation.root_conversation_id)
        .with_chat_trigger_type("MANUAL")
        .with_agent_task_type("vibe")
        .with_current_message(CurrentMessage::new(user_input))
        .with_history(history);
    if let Some(metadata) = req.metadata.as_ref() {
        if let Some(id) = metadata.agent_continuation_id.as_deref() {
            if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
                return Err(invalid_request("invalid metadata.agent_continuation_id"));
            }
            conversation_state.agent_continuation_id = Some(id.to_string());
        }
        if let Some(task_type) = metadata.agent_task_type.as_deref() {
            if !matches!(task_type, "vibe" | "spectask") {
                return Err(invalid_request("metadata.agent_task_type must be vibe or spectask"));
            }
            conversation_state.agent_task_type = Some(task_type.to_string());
        }
    }
    Ok(ConversionResult {
        conversation_state,
        system_prompt,
        tool_name_map,
        session_tracking: resolved_conversation.session_tracking,
        has_history_images,
        structured_output_tool_name,
    })
}

// Extracts text, images, documents, and tool_results from a message's
// polymorphic `content` field (string or array of typed blocks).
fn process_message_content(
    content: &serde_json::Value,
    invalid_image_policy: InvalidImagePolicy,
) -> Result<ProcessedMessageContent, ConversionError> {
    let mut text_parts = Vec::new();
    let mut images = Vec::new();
    let mut documents = Vec::new();
    let mut tool_results = Vec::new();
    match content {
        serde_json::Value::String(text) => text_parts.push(text.clone()),
        serde_json::Value::Array(items) => {
            for item in items {
                if let Ok(block) = serde_json::from_value::<ContentBlock>(item.clone()) {
                    match block.block_type.as_str() {
                        "text" => {
                            if let Some(text) = block.text.filter(|text| !text.trim().is_empty()) {
                                text_parts.push(text);
                            }
                        },
                        "image" => {
                            if let Some(source) = block.source {
                                if let Some(image) =
                                    image_from_source(source, invalid_image_policy)?
                                {
                                    images.push(image);
                                }
                            }
                        },
                        "document" => {
                            if let Some(source) = block.source {
                                if let Some(document) =
                                    kiro_document_from_block(block.name, source)?
                                {
                                    documents.push(document);
                                }
                            }
                        },
                        "tool_result" => {
                            if let Some(tool_use_id) = block.tool_use_id {
                                let (tool_result_images, tool_result_documents) =
                                    extract_tool_result_attachments(&block.content)?;
                                let has_tool_result_attachments = !tool_result_images.is_empty()
                                    || !tool_result_documents.is_empty();
                                images.extend(tool_result_images);
                                documents.extend(tool_result_documents);
                                let mut result_content =
                                    extract_tool_result_content(&block.content);
                                if result_content.trim().is_empty() && has_tool_result_attachments {
                                    result_content = EMPTY_TOOL_RESULT_PLACEHOLDER.to_string();
                                }
                                let is_error = block.is_error.unwrap_or(false);
                                let mut result = if is_error {
                                    ToolResult::error(&tool_use_id, result_content)
                                } else {
                                    ToolResult::success(&tool_use_id, result_content)
                                };
                                result.status =
                                    Some(if is_error { "error" } else { "success" }.to_string());
                                tool_results.push(result);
                            }
                        },
                        _ => {},
                    }
                }
            }
        },
        _ => {},
    }
    Ok(ProcessedMessageContent {
        text: text_parts.join("\n"),
        images,
        documents,
        tool_results,
    })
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

// Builds the Kiro history from Anthropic messages that precede the current
// trailing user turn. Injects stable system prompt text as a synthetic
// user/assistant turn pair at the start, then merges consecutive same-role
// messages into single turns.
fn build_history(
    messages: &[crate::anthropic::types::Message],
    model_id: &str,
    tool_name_map: &mut HashMap<String, String>,
    system_prompt: Option<&str>,
) -> Result<Vec<Message>, ConversionError> {
    let mut history = Vec::new();
    if let Some(system_content) = system_prompt {
        history.push(Message::User(HistoryUserMessage::new(system_content, model_id)));
        history.push(Message::Assistant(HistoryAssistantMessage::new(
            "I will follow these instructions.",
        )));
    }

    let mut user_buffer = Vec::new();
    let mut assistant_buffer = Vec::new();

    for message in messages {
        if message.role == "user" {
            if !assistant_buffer.is_empty() {
                history.extend(convert_assistant_history(
                    &assistant_buffer,
                    model_id,
                    tool_name_map,
                )?);
                assistant_buffer.clear();
            }
            user_buffer.push(message);
        } else if message.role == "assistant" {
            if !user_buffer.is_empty() {
                history.push(Message::User(merge_user_messages(&user_buffer, model_id)?));
                user_buffer.clear();
            }
            assistant_buffer.push(message);
        }
    }

    if !assistant_buffer.is_empty() {
        history.extend(convert_assistant_history(&assistant_buffer, model_id, tool_name_map)?);
    }
    if !user_buffer.is_empty() {
        history.push(Message::User(merge_user_messages(&user_buffer, model_id)?));
    }

    Ok(history)
}

fn merge_current_user_messages(
    messages: &[&crate::anthropic::types::Message],
    model_id: &str,
) -> Result<UserInputMessage, ConversionError> {
    let mut content_parts = Vec::new();
    let mut images = Vec::new();
    let mut documents = Vec::new();
    let mut tool_results = Vec::new();
    for message in messages {
        let processed = process_message_content(&message.content, InvalidImagePolicy::Reject)?;
        if !processed.text.is_empty() {
            content_parts.push(processed.text);
        }
        images.extend(processed.images);
        documents.extend(processed.documents);
        tool_results.extend(processed.tool_results);
    }
    let content = content_parts.join("\n");
    if images.len() > KIRO_MAX_CURRENT_MESSAGE_IMAGES {
        let keep_from = images.len() - KIRO_MAX_CURRENT_MESSAGE_IMAGES;
        images.drain(0..keep_from);
    }
    dedupe_documents_in_place(&mut documents, &mut HashSet::new());
    let mut user_message = UserInputMessage::new(&content, model_id);
    if !images.is_empty() {
        user_message = user_message.with_images(images);
    }
    if !documents.is_empty() {
        user_message = user_message.with_documents(documents);
    }
    if !tool_results.is_empty() {
        user_message = user_message
            .with_context(UserInputMessageContext::new().with_tool_results(tool_results));
    }
    Ok(user_message)
}

fn merge_user_messages(
    messages: &[&crate::anthropic::types::Message],
    model_id: &str,
) -> Result<HistoryUserMessage, ConversionError> {
    let mut content_parts = Vec::new();
    let mut images = Vec::new();
    let mut documents = Vec::new();
    let mut tool_results = Vec::new();
    for message in messages {
        let processed = process_message_content(&message.content, InvalidImagePolicy::Drop)?;
        if !processed.text.is_empty() {
            content_parts.push(processed.text);
        }
        images.extend(processed.images);
        documents.extend(processed.documents);
        tool_results.extend(processed.tool_results);
    }
    let content = content_parts.join("\n");
    let mut user_message = UserMessage::new(&content, model_id);
    if !images.is_empty() {
        user_message = user_message.with_images(images);
    }
    dedupe_documents_in_place(&mut documents, &mut HashSet::new());
    if !documents.is_empty() {
        user_message = user_message.with_documents(documents);
    }
    if !tool_results.is_empty() {
        user_message = user_message
            .with_context(UserInputMessageContext::new().with_tool_results(tool_results));
    }
    Ok(HistoryUserMessage {
        user_input_message: user_message,
    })
}

fn dedupe_documents_in_place(documents: &mut Vec<KiroDocument>, seen: &mut HashSet<String>) {
    documents.retain(|document| seen.insert(document.name.clone()));
}

fn dedupe_history_and_current_documents(
    history: &mut [Message],
    current: &mut UserInputMessage,
) -> Result<(), ConversionError> {
    let mut seen = HashSet::new();
    for message in history.iter_mut() {
        if let Message::User(user_message) = message {
            dedupe_documents_in_place(&mut user_message.user_input_message.documents, &mut seen);
        }
    }
    dedupe_documents_in_place(&mut current.documents, &mut seen);
    if seen.len() > KIRO_MAX_CONVERSATION_DOCUMENTS {
        return Err(invalid_request(format!(
            "Too many documents attached ({}). Maximum is {} per conversation.",
            seen.len(),
            KIRO_MAX_CONVERSATION_DOCUMENTS
        )));
    }
    for message in history.iter_mut() {
        if let Message::User(user_message) = message {
            ensure_document_content_placeholder(
                &mut user_message.user_input_message.content,
                &user_message.user_input_message.documents,
            );
        }
    }
    ensure_document_content_placeholder(&mut current.content, &current.documents);
    Ok(())
}

fn ensure_document_content_placeholder(content: &mut String, documents: &[KiroDocument]) {
    if content.trim().is_empty() && !documents.is_empty() {
        *content = EMPTY_DOCUMENT_PLACEHOLDER.to_string();
    }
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
