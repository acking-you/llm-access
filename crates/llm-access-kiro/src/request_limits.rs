//! Preflight for the native generateAssistantResponse input-content limit.
//!
//! This is independent of the model's token window and the HTTP body size.
//! Live boundary probes and the supporting evidence are in
//! `docs/kiro-input-content-limit.md`. Count a lower bound of the text actually
//! sent after conversion; media bytes, signatures, IDs and envelope fields are
//! not prompt text. Do not invent a token count from a character count.

use serde_json::Value;

use crate::wire::{ConversationState, Message, UserInputMessageContext};

/// Confirmed upper bound for cumulative native conversation text characters.
pub const MAX_INPUT_CONTENT_CHARS: usize = 1_000_000;

/// Unicode scalar count, not UTF-8 bytes or JSON-escaped wire length. This is a
/// lower bound even for upstream counters that use UTF-16 code units. Tool
/// definitions and opaque attachments are deliberately left to upstream
/// validation: their contribution to this particular limit is not established.
pub fn input_content_chars(state: &ConversationState, system_prompt: Option<&str>) -> usize {
    let current = &state.current_message.user_input_message;
    let mut total = system_prompt.map_or(0, char_count);
    total = total.saturating_add(char_count(&current.content));
    total = total.saturating_add(tool_result_chars(&current.user_input_message_context));
    for message in &state.history {
        let count = message_content_chars(message);
        total = total.saturating_add(count);
    }
    total
}

pub(crate) fn message_content_chars(message: &Message) -> usize {
    match message {
        Message::User(message) => {
            let user = &message.user_input_message;
            char_count(&user.content)
                .saturating_add(tool_result_chars(&user.user_input_message_context))
        },
        Message::Assistant(message) => {
            let assistant = &message.assistant_response_message;
            assistant
                .tool_uses
                .iter()
                .flatten()
                .fold(char_count(&assistant.content), |count, tool| {
                    count.saturating_add(json_string_chars(&tool.input))
                })
        },
    }
}

fn char_count(text: &str) -> usize {
    text.chars().count()
}

fn tool_result_chars(context: &UserInputMessageContext) -> usize {
    context
        .tool_results
        .iter()
        .flat_map(|result| &result.content)
        .fold(0usize, |total, block| {
            total.saturating_add(
                block
                    .get("text")
                    .and_then(Value::as_str)
                    .map_or(0, char_count),
            )
        })
}

// String values alone provide a safe lower bound for serialized tool inputs.
// Excluding JSON syntax, keys and non-string scalars avoids rejecting a request
// merely because our serializer differs from the upstream's representation.
fn json_string_chars(value: &Value) -> usize {
    match value {
        Value::String(text) => char_count(text),
        Value::Array(values) => values
            .iter()
            .fold(0usize, |n, v| n.saturating_add(json_string_chars(v))),
        Value::Object(values) => values
            .values()
            .fold(0usize, |n, v| n.saturating_add(json_string_chars(v))),
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{
        CurrentMessage, HistoryAssistantMessage, HistoryUserMessage, KiroImage, ToolUseEntry,
        UserInputMessage,
    };

    #[test]
    fn counts_current_history_tool_results_and_nested_tool_inputs() {
        let mut state = ConversationState::new("ignored-id");
        state.current_message =
            CurrentMessage::new(UserInputMessage::new("current", "ignored-model"));
        state
            .current_message
            .user_input_message
            .user_input_message_context
            .tool_results
            .push(crate::wire::ToolResult::success("ignored-tool-id", "result"));
        let mut user = HistoryUserMessage::new("history", "ignored-model");
        user.user_input_message
            .user_input_message_context
            .tool_results
            .push(crate::wire::ToolResult::success("ignored-tool-id", "past"));
        let mut assistant = HistoryAssistantMessage::new("answer");
        assistant.assistant_response_message.tool_uses =
            Some(vec![ToolUseEntry::new("ignored-id", "ignored-name").with_input(
                serde_json::json!({"ignored-key": ["中文", {"key": "😀"}], "number": 1234}),
            )]);
        state.history = vec![Message::User(user), Message::Assistant(assistant)];
        assert_eq!(input_content_chars(&state, Some("system")), 7 + 6 + 7 + 4 + 6 + 3 + 6);
    }

    #[test]
    fn boundary_uses_characters_and_ignores_media_and_json_escaping() {
        let mut state = ConversationState::new("id");
        let user = &mut state.current_message.user_input_message;
        user.content = "中".repeat(MAX_INPUT_CONTENT_CHARS);
        user.images
            .push(KiroImage::from_base64("png", "x".repeat(2_000_000)));
        assert_eq!(input_content_chars(&state, None), MAX_INPUT_CONTENT_CHARS);
        state.current_message.user_input_message.content.push('😀');
        assert_eq!(input_content_chars(&state, None), MAX_INPUT_CONTENT_CHARS + 1);
        state.current_message.user_input_message.content = "\n\"\\".repeat(10);
        assert_eq!(input_content_chars(&state, None), 30);
    }

    #[test]
    fn system_prompt_transport_is_counted_once() {
        let mut state = ConversationState::new("id");
        state.current_message.user_input_message.content = "hello".to_string();
        state
            .history
            .push(Message::User(HistoryUserMessage::new("system", "model")));
        let embedded = input_content_chars(&state, None);
        state.history.clear();
        assert_eq!(input_content_chars(&state, Some("system")), embedded);
    }
}
