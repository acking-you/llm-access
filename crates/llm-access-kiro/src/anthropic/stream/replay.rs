//! Native continuation history, independent of client thinking visibility.
use crate::wire::{AssistantMessage, Event, ReasoningContent, ReasoningText, ToolUseEntry};

#[derive(Default)]
pub(super) struct Replay {
    slots: Vec<Slot>,
    open_reasoning: String,
}
enum Slot {
    Message(AssistantMessage),
    Tool(String),
}

impl Replay {
    pub fn observe(&mut self, event: &Event) {
        match event {
            Event::AssistantResponse(value) if !value.content.is_empty() => {
                self.open_reasoning.clear();
                if let Some(Slot::Message(last)) = self.slots.last_mut().filter(|slot| matches!(slot, Slot::Message(message) if message.reasoning_content.is_none())) {
                    last.content.push_str(&value.content);
                } else { self.slots.push(Slot::Message(AssistantMessage::new(&value.content))); }
            },
            Event::ReasoningContent(value) => {
                if let Some(text) = &value.text {
                    self.open_reasoning.push_str(text);
                }
                let reasoning = if let Some(data) =
                    value.redacted_content.as_ref().filter(|s| !s.is_empty())
                {
                    self.open_reasoning.clear();
                    Some(ReasoningContent::RedactedContent {
                        redacted_content: data.clone(),
                    })
                } else if let Some(signature) = value.signature.as_ref().filter(|s| !s.is_empty()) {
                    if self.open_reasoning.is_empty() {
                        None
                    } else {
                        Some(ReasoningContent::ReasoningText {
                            reasoning_text: ReasoningText {
                                text: std::mem::take(&mut self.open_reasoning),
                                signature: signature.clone(),
                            },
                        })
                    }
                } else {
                    None
                };
                if let Some(reasoning) = reasoning {
                    self.slots.push(Slot::Message(
                        AssistantMessage::new("").with_reasoning_content(reasoning),
                    ));
                }
            },
            // Responses delays tool publication until the terminal inventory
            // is verified. A later signature still belongs to a new phase.
            Event::PendingTool {
                ..
            } => self.open_reasoning.clear(),
            Event::ToolUse(value) => {
                self.open_reasoning.clear();
                if !self
                    .slots
                    .iter()
                    .any(|slot| matches!(slot, Slot::Tool(id) if id == &value.tool_use_id))
                {
                    self.slots.push(Slot::Tool(value.tool_use_id.clone()));
                }
            },
            _ => {},
        }
    }
    pub fn discard_open_reasoning(&mut self) {
        self.open_reasoning.clear();
    }
    pub fn messages(&self, tools: &[(usize, ToolUseEntry)]) -> Vec<AssistantMessage> {
        self.slots
            .iter()
            .filter_map(|slot| match slot {
                Slot::Message(message) => Some(message.clone()),
                Slot::Tool(id) => tools
                    .iter()
                    .find(|(_, tool)| &tool.tool_use_id == id)
                    .map(|(_, tool)| AssistantMessage::new("").with_tool_uses(vec![tool.clone()])),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{AssistantResponseEvent, ReasoningContentEvent};

    #[test]
    fn deferred_tool_closes_unsigned_reasoning_before_a_late_signature() {
        let mut replay = Replay::default();
        replay.observe(&Event::ReasoningContent(ReasoningContentEvent {
            text: Some("unsigned".into()),
            ..Default::default()
        }));
        replay.observe(&Event::PendingTool {
            arguments: false,
        });
        replay.observe(&Event::ReasoningContent(ReasoningContentEvent {
            signature: Some("late".into()),
            ..Default::default()
        }));
        assert!(replay.messages(&[]).is_empty());
    }

    #[test]
    fn signed_phases_stay_ordered_while_open_phases_are_discarded() {
        let mut replay = Replay::default();
        replay.observe(&Event::ReasoningContent(ReasoningContentEvent {
            text: Some("one".into()),
            signature: Some("sig1".into()),
            ..Default::default()
        }));
        replay.observe(&Event::AssistantResponse(AssistantResponseEvent {
            content: "text".into(),
            ..Default::default()
        }));
        replay.observe(&Event::ReasoningContent(ReasoningContentEvent {
            redacted_content: Some("seal2".into()),
            ..Default::default()
        }));
        replay.observe(&Event::ReasoningContent(ReasoningContentEvent {
            text: Some("unfinished".into()),
            ..Default::default()
        }));
        replay.discard_open_reasoning();
        let messages = replay.messages(&[]);
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[1].content, "text");
        assert!(matches!(
            messages[0].reasoning_content,
            Some(ReasoningContent::ReasoningText { .. })
        ));
        assert!(matches!(
            messages[2].reasoning_content,
            Some(ReasoningContent::RedactedContent { .. })
        ));
    }
}
