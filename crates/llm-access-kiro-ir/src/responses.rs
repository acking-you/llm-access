//! Direct CreateResponse compiler. Instructions, reasoning and tools are
//! first-class items. Empty tool replies never become synthetic user prose.

use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;

use crate::{AssistantPart, EffectiveRequest, Media, Turn, UserPart};

#[derive(Serialize)]
struct Body<'a> {
    model: &'a str,
    input: Vec<Item<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instructions: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tools: Vec<Function<'a>>,
    stream: bool,
    origin: &'static str,
    #[serde(rename = "profileArn", skip_serializing_if = "Option::is_none")]
    profile: Option<&'a str>,
    metadata: Metadata<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reasoning: Option<ReasoningFields<'a>>,
}

#[derive(Serialize)]
struct Metadata<'a> {
    #[serde(rename = "kiro:agent_mode")]
    mode: &'static str,
    #[serde(rename = "kiro:mode_identifier", skip_serializing_if = "Option::is_none")]
    identifier: Option<&'static str>,
    #[serde(rename = "kiro:agent_task_type", skip_serializing_if = "Option::is_none")]
    task: Option<&'static str>,
    #[serde(rename = "kiro:conversation_id")]
    conversation: &'a str,
    #[serde(rename = "kiro:root_conversation_id", skip_serializing_if = "Option::is_none")]
    root: Option<&'a str>,
    #[serde(rename = "kiro:agent_continuation_id", skip_serializing_if = "Option::is_none")]
    continuation: Option<&'a str>,
}

#[derive(Serialize)]
struct Function<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    name: &'a str,
    description: &'a str,
    parameters: &'a Value,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Item<'a> {
    Text { role: &'static str, content: &'a str },
    Parts { role: &'static str, content: Vec<Part<'a>> },
    Call { r#type: &'static str, call_id: &'a str, name: &'a str, arguments: String },
    Output { r#type: &'static str, call_id: &'a str, output: &'a str },
    Reasoning { r#type: &'static str, summary: [(); 0], encrypted_content: String },
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Part<'a> {
    #[serde(rename = "input_text")]
    Text { text: &'a str },
    #[serde(rename = "input_image")]
    Image { image_url: String },
    #[serde(rename = "input_file")]
    File { filename: String, file_data: String },
}

fn attachment(media: &Media) -> Part<'_> {
    match media {
        Media::Image(image) => Part::Image {
            image_url: format!(
                "data:image/{};base64,{}",
                image.format.to_ascii_lowercase(),
                image.source.bytes
            ),
        },
        Media::Document(doc) => {
            let format = doc.format.to_ascii_lowercase();
            let mime = match format.as_str() {
                "pdf" => "application/pdf",
                "csv" => "text/csv",
                "txt" => "text/plain",
                "md" => "text/markdown",
                "html" => "text/html",
                "doc" => "application/msword",
                "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "xls" => "application/vnd.ms-excel",
                "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                _ => "application/octet-stream",
            };
            Part::File {
                filename: format!("{}.{format}", doc.name),
                file_data: format!("data:{mime};base64,{}", doc.source.bytes),
            }
        },
    }
}

fn flush<'a>(input: &mut Vec<Item<'a>>, parts: &mut Vec<Part<'a>>) {
    match parts.as_slice() {
        [] => {},
        [Part::Text {
            text,
        }] => {
            input.push(Item::Text {
                role: "user",
                content: text,
            });
            parts.clear();
        },
        _ => input.push(Item::Parts {
            role: "user",
            content: std::mem::take(parts),
        }),
    }
}

fn user<'a>(input: &mut Vec<Item<'a>>, turn: &'a [UserPart], prefix: Option<&'a str>) {
    let mut content = Vec::new();
    if let Some(text) = prefix {
        content.push(Part::Text {
            text,
        });
    }
    for part in turn {
        match part {
            UserPart::Text(text) => {
                if !text.is_empty() {
                    content.push(Part::Text {
                        text,
                    });
                }
            },
            UserPart::Media(item) => content.push(attachment(item)),
            UserPart::Output(result) => {
                // A user item between parallel outputs closes the tool turn
                // for Kiro. Queue all text and attachments (including media
                // returned by a tool) until every output in this turn is sent.
                input.push(Item::Output {
                    r#type: "function_call_output",
                    call_id: &result.id,
                    output: &result.text,
                });
                content.extend(result.media.iter().map(attachment));
            },
        }
    }
    flush(input, &mut content);
}

/// Transport-specific reasoning keys. There is no nested output config.
#[derive(Serialize)]
pub struct ReasoningFields<'a> {
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    mode: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<&'a str>,
}

/// Share the exact Responses controls with safe Usage diagnostics.
pub fn model_fields(controls: &crate::Reasoning) -> Option<ReasoningFields<'_>> {
    (!controls.is_empty()).then_some(ReasoningFields {
        mode: controls.mode.as_deref(),
        effort: controls.effort.as_deref(),
        summary: controls.summary.as_deref(),
    })
}

/// Compile from typed turns. No serialization or parsing of a Generate
/// envelope, even during fallback or server-side tool continuation.
pub fn compile(plan: &EffectiveRequest, profile: Option<&str>) -> serde_json::Result<Bytes> {
    let request = &plan.conversation;
    let session = &request.session;
    let mut input = Vec::with_capacity(request.history.len() + 1);
    // CreateResponse may be enabled before the dedicated instruction field.
    // In that case keep the established two-message transcript on this wire.
    let instructions = if plan.system_field {
        request.instructions.as_deref()
    } else {
        if let Some(content) = request.instructions.as_deref() {
            input.push(Item::Text {
                role: "user",
                content,
            });
            input.push(Item::Text {
                role: "assistant",
                content: crate::INSTRUCTION_ACK,
            });
        }
        None
    };
    for turn in &request.history {
        match turn {
            Turn::User(parts) => user(&mut input, parts, None),
            Turn::Assistant(phase) => {
                for part in &phase.parts {
                    input.push(match part {
                        AssistantPart::Text(text) if text.is_empty() => continue,
                        AssistantPart::Text(text) => Item::Text {
                            role: "assistant",
                            content: text,
                        },
                        AssistantPart::Reasoning(value) => Item::Reasoning {
                            r#type: "reasoning",
                            summary: [],
                            encrypted_content: serde_json::to_string(value)?,
                        },
                        AssistantPart::Call(call) => Item::Call {
                            r#type: "function_call",
                            call_id: &call.tool_use_id,
                            name: &call.name,
                            arguments: match &call.input {
                                Value::String(raw) => raw.clone(),
                                value => serde_json::to_string(value)?,
                            },
                        },
                    });
                }
            },
        }
    }
    user(&mut input, &request.current, plan.thinking_prefix.as_deref());
    let tools = request
        .tools
        .iter()
        .map(|tool| {
            let spec = &tool.tool_specification;
            Function {
                kind: "function",
                name: &spec.name,
                description: &spec.description,
                parameters: &spec.input_schema.json,
            }
        })
        .collect();
    let body = Body {
        model: &request.model,
        input,
        instructions,
        tools,
        stream: true,
        origin: "AI_EDITOR",
        profile,
        metadata: Metadata {
            mode: if session.spec { "spec" } else { "vibe" },
            identifier: session.spec.then_some("spec"),
            task: session.spec.then_some("spectask"),
            conversation: &session.conversation_id,
            root: session.root.as_deref(),
            continuation: session.continuation.as_deref(),
        },
        reasoning: model_fields(&plan.controls),
    };
    serde_json::to_vec(&body).map(Bytes::from)
}
