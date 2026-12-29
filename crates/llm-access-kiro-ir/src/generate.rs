//! GenerateAssistantResponse compiler. Only this transport requires user /
//! assistant history wrappers or nonempty text for certain tool turns.

use bytes::Bytes;
use llm_access_kiro_wire::wire::{
    AssistantMessage, ConversationState, CurrentMessage, HistoryAssistantMessage,
    HistoryUserMessage, KiroRequest, Message, ToolResult, UserInputMessage, UserMessage,
};

use crate::{
    Assistant, AssistantPart, Conversation, EffectiveRequest, EffortSchemaPath, Media, Reasoning,
    Turn, UserPart,
};

fn user(parts: &[UserPart], model: &str, prefix: Option<&str>) -> UserInputMessage {
    let mut msg = UserInputMessage::new("", model);
    let mut texts: Vec<&str> = prefix.into_iter().collect();
    let mut media = Vec::new();
    for part in parts {
        match part {
            UserPart::Text(text) => texts.push(text),
            UserPart::Media(item) => media.push(item),
            UserPart::Output(result) => {
                media.extend(result.media.iter());
                let text = if result.text.trim().is_empty() && !result.media.is_empty() {
                    "(empty result)"
                } else {
                    &result.text
                };
                msg.user_input_message_context
                    .tool_results
                    .push(if result.failed {
                        ToolResult::error(&result.id, text)
                    } else {
                        ToolResult::success(&result.id, text)
                    });
            },
        }
    }
    msg.content = texts.join("\n");
    for item in media {
        match item {
            Media::Image(image) => msg.images.push(image.clone()),
            Media::Document(doc) => msg.documents.push(doc.clone()),
        }
    }
    if msg.content.trim().is_empty() && !msg.documents.is_empty() {
        msg.content = "(document attached)".into();
    }
    msg
}

fn assistant(phase: &Assistant) -> AssistantMessage {
    let mut message = AssistantMessage {
        message_id: phase.message_id.clone(),
        ..AssistantMessage::default()
    };
    for part in &phase.parts {
        match part {
            AssistantPart::Text(text) => message.content.push_str(text),
            AssistantPart::Reasoning(value) => message.reasoning_content = Some(value.clone()),
            AssistantPart::Call(tool) => message
                .tool_uses
                .get_or_insert_with(Vec::new)
                .push(tool.clone()),
        }
    }
    if message.content.is_empty()
        && message.tool_uses.is_some()
        && message.reasoning_content.is_none()
    {
        message.content.push(' ');
    }
    message
}

/// Build the stable native projection used by cache estimation and the
/// existing budget counter. The Responses compiler never consumes this type.
pub fn project(
    request: &Conversation,
    system_field: bool,
    prefix: Option<&str>,
) -> ConversationState {
    let session = &request.session;
    let model = &request.model;
    let mut current = user(&request.current, model, prefix);
    current
        .user_input_message_context
        .tools
        .clone_from(&request.tools);
    let mut history = Vec::with_capacity(request.history.len() + 2);
    if !system_field {
        if let Some(instructions) = &request.instructions {
            history.push(Message::User(HistoryUserMessage::new(instructions, model)));
            history.push(Message::Assistant(HistoryAssistantMessage::new(
                "I will follow these instructions.",
            )));
        }
    }
    for turn in &request.history {
        history.push(match turn {
            Turn::User(parts) => {
                let input = user(parts, model, None);
                Message::User(HistoryUserMessage {
                    user_input_message: UserMessage {
                        content: input.content,
                        model_id: input.model_id,
                        origin: input.origin,
                        images: input.images,
                        documents: input.documents,
                        user_input_message_context: input.user_input_message_context,
                    },
                })
            },
            Turn::Assistant(phase) => Message::Assistant(HistoryAssistantMessage {
                assistant_response_message: assistant(phase),
            }),
        });
    }
    ConversationState {
        agent_continuation_id: session.continuation.clone(),
        agent_task_type: Some(if session.spec { "spectask" } else { "vibe" }.into()),
        chat_trigger_type: Some("MANUAL".into()),
        current_message: CurrentMessage::new(current),
        conversation_id: session.conversation_id.clone(),
        root_conversation_id: session.root.clone(),
        history,
    }
}

/// Render only the model controls supported by the Generate schema.
pub fn model_fields(controls: &Reasoning) -> Option<serde_json::Value> {
    let mut fields = serde_json::Map::new();
    if let Some(mode) = &controls.mode {
        fields.insert("thinking".into(), serde_json::json!({"type":mode}));
    }
    if let Some(effort) = &controls.effort {
        let key = match controls.effort_path {
            EffortSchemaPath::OutputConfig => "output_config",
            EffortSchemaPath::Reasoning => "reasoning",
        };
        fields.insert(key.into(), serde_json::json!({"effort":effort}));
    }
    (!fields.is_empty()).then_some(serde_json::Value::Object(fields))
}

/// Encode the typed request directly for the native runtime.
pub fn compile(plan: &EffectiveRequest, profile: Option<&str>) -> serde_json::Result<Bytes> {
    let request = KiroRequest {
        conversation_state: project(
            &plan.conversation,
            plan.system_field,
            plan.thinking_prefix.as_deref(),
        ),
        profile_arn: profile.map(String::from),
        additional_model_request_fields: model_fields(&plan.controls),
        system_prompt: plan
            .system_field
            .then(|| plan.conversation.instructions.clone())
            .flatten(),
    };
    serde_json::to_vec(&request).map(Bytes::from)
}
