//! KAS 0.66.32 legacy Responses reasoning envelope, bound to model and content.

use std::collections::HashSet;

use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;

use crate::wire::{AssistantMessage, HistoryAssistantMessage, Message, ReasoningContent};

const PREFIX: &[u8] = b".KAS-LRP1:";
const MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Envelope {
    version: u8,
    model_id: String,
    slots: Vec<Slot>,
    message_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Slot {
    Text {
        text: String,
    },
    Tool {
        #[serde(rename = "toolUseId")]
        id: String,
    },
    Reasoning {
        #[serde(rename = "redactedContent")]
        data: String,
    },
}

/// Check canonical native base64 without allocating a decoded copy of every
/// reasoning block. Only the final quartet can contain padding.
pub(super) fn valid_redacted_content(data: &str) -> bool {
    let Some((prefix, tail)) = data.as_bytes().split_last_chunk::<4>() else {
        return false;
    };
    data.len() <= MAX_BYTES.div_ceil(3) * 4
        && prefix.len().is_multiple_of(4)
        && prefix
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        && STANDARD
            .decode_slice(tail, &mut [0; 3])
            .is_ok_and(|n| prefix.len() / 4 * 3 + n <= MAX_BYTES)
}

fn valid_seal(data: &str) -> bool {
    if data.len() > MAX_BYTES.div_ceil(3) * 4 {
        return false;
    }
    let Ok(bytes) = STANDARD.decode(data) else {
        return false;
    };
    if bytes.len() > MAX_BYTES || STANDARD.encode(&bytes) != data {
        return false;
    }
    let Ok(serde_json::Value::Object(value)) = serde_json::from_slice(&bytes) else {
        return false;
    };
    value.len() == 2
        && ["id", "encrypted_content"].iter().all(|key| {
            value
                .get(*key)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|s| !s.is_empty())
        })
}

pub(super) fn is_envelope(data: &str) -> bool {
    let prefix_len = PREFIX.len().div_ceil(3) * 4;
    data.get(..prefix_len)
        .and_then(|prefix| STANDARD.decode(prefix).ok())
        .is_some_and(|bytes| bytes.starts_with(PREFIX))
}

pub(super) fn restore(mut history: HistoryAssistantMessage, model: &str) -> Vec<Message> {
    let assistant = &mut history.assistant_response_message;
    let Some(ReasoningContent::RedactedContent {
        redacted_content,
    }) = &assistant.reasoning_content
    else {
        return vec![Message::Assistant(history)];
    };
    // Never interpret ordinary provider seals as an envelope.
    if !is_envelope(redacted_content) {
        return vec![Message::Assistant(history)];
    }
    let envelope = (redacted_content.len() <= MAX_BYTES.div_ceil(3) * 4)
        .then(|| STANDARD.decode(redacted_content).ok())
        .flatten()
        .filter(|bytes| bytes.len() <= MAX_BYTES)
        .and_then(|bytes| serde_json::from_slice::<Envelope>(&bytes[PREFIX.len()..]).ok());
    // A recognized but invalid or disabled envelope must not reach the service.
    assistant.reasoning_content = None;
    let enabled = std::env::var("KIRO_LEGACY_RESPONSES_REPLAY").as_deref() != Ok("false");
    let Some(envelope) = envelope.filter(|e| {
        enabled
            && e.version == 1
            && e.model_id == model
            && e.message_id.as_ref().is_none_or(|s| !s.is_empty())
    }) else {
        return vec![Message::Assistant(history)];
    };
    let tools = assistant.tool_uses.as_deref().unwrap_or_default();
    let text: String = envelope
        .slots
        .iter()
        .filter_map(|slot| match slot {
            Slot::Text {
                text,
            } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    let mut ids = HashSet::new();
    let mut has_reasoning = false;
    let valid = envelope.slots.iter().all(|slot| match slot {
        Slot::Text {
            ..
        } => true,
        Slot::Tool {
            id,
        } => {
            !id.is_empty() && ids.insert(id.as_str()) && tools.iter().any(|t| t.tool_use_id == *id)
        },
        Slot::Reasoning {
            data,
        } => {
            has_reasoning = true;
            valid_seal(data)
        },
    });
    if !valid || !has_reasoning || ids.len() != tools.len() || text != assistant.content {
        return vec![Message::Assistant(history)];
    }
    envelope
        .slots
        .into_iter()
        .map(|slot| {
            let mut message = AssistantMessage::new("");
            match slot {
                Slot::Text {
                    text,
                } => message.content = text,
                Slot::Tool {
                    id,
                } => {
                    message.tool_uses = Some(
                        tools
                            .iter()
                            .filter(|t| t.tool_use_id == id)
                            .cloned()
                            .collect(),
                    )
                },
                Slot::Reasoning {
                    data,
                } => {
                    message.reasoning_content = Some(ReasoningContent::RedactedContent {
                        redacted_content: data,
                    })
                },
            }
            Message::Assistant(HistoryAssistantMessage {
                assistant_response_message: message,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn restores_order_and_discards_mismatched_envelopes() {
        let seal = STANDARD.encode(br#"{"id":"r1","encrypted_content":"secret"}"#);
        let payload = json!({"version":1,"modelId":"model","slots":[
            {"redactedContent":seal},{"text":"answer"},{"redactedContent":seal}
        ]});
        let data = STANDARD.encode([PREFIX, payload.to_string().as_bytes()].concat());
        let history = HistoryAssistantMessage {
            assistant_response_message: AssistantMessage::new("answer").with_reasoning_content(
                ReasoningContent::RedactedContent {
                    redacted_content: data,
                },
            ),
        };
        assert_eq!(restore(history.clone(), "model").len(), 3);
        let mismatched = restore(history, "other");
        let Message::Assistant(message) = &mismatched[0] else { panic!() };
        assert!(message
            .assistant_response_message
            .reasoning_content
            .is_none());
        assert_eq!(message.assistant_response_message.content, "answer");
    }
}
