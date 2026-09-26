//! Stateless Messages to Grok Bot inference conversion.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, bail};
use base64::Engine;
use serde_json::{Value, json};

use super::proto::*;
use crate::{
    anthropic::schema::MessagesRequest,
    providers::{
        cursor::request::{json_to_prost_struct, json_to_prost_value},
        translate_shared,
    },
};

pub struct PreparedRequest {
    pub wire: StreamRequest,
    pub hosted: BTreeMap<String, HostedToolSpec>,
    pub allowed: BTreeSet<String>,
    pub diagnostics: Value,
}

#[derive(Clone, Copy)]
pub struct HostedToolSpec {
    pub kind: HostedTool,
    pub max_uses: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum HostedTool {
    Search,
    Fetch,
}

/// Wire syntax validation is independent of the verified public catalog.
pub fn valid_model(model: &str) -> bool {
    !model.is_empty()
        && model.len() <= 128
        && !model.chars().any(|c| c.is_whitespace() || c.is_control())
}

pub fn prepare(
    body: &MessagesRequest,
    model: &str,
    session: &str,
) -> anyhow::Result<PreparedRequest> {
    if !valid_model(model) {
        bail!("Invalid Grok Bot model id");
    }
    let options = body.extra.get("grok_bot").cloned().unwrap_or(json!({}));
    if !options.is_object() {
        bail!("grok_bot must be an object");
    }
    for field in ["previous_response_id", "context_management"] {
        if body.extra.get(field).is_some_and(|v| !v.is_null()) {
            bail!("Grok Bot requires full history and does not support {field}");
        }
    }
    if body.max_tokens == Some(0) {
        bail!("max_tokens must be positive");
    }
    for format in [
        body.extra.get("response_format"),
        body.extra
            .get("output_config")
            .and_then(|v| v.get("format")),
    ]
    .into_iter()
    .flatten()
    {
        if !format.is_null() && format.get("type").and_then(Value::as_str) != Some("text") {
            bail!("Grok Bot InferenceService does not support constrained output formats");
        }
    }
    let mut requested = RequestedModel {
        model_id: model.into(),
        ..Default::default()
    };
    if let Some(max) = options.get("max_mode") {
        requested.max_mode = max.as_bool().context("grok_bot.max_mode must be boolean")?;
    }
    if let Some(params) = options.get("parameters") {
        for (id, value) in params
            .as_object()
            .context("grok_bot.parameters must be an object")?
        {
            let value = match value {
                Value::String(v) => v.clone(),
                Value::Bool(_) | Value::Number(_) => value.to_string(),
                _ => bail!("model parameters must be strings, numbers or booleans"),
            };
            if id.is_empty() || id.len() > 128 || value.len() > 256 {
                bail!("Invalid model parameter");
            }
            if !super::models::parameter_values(model, id).contains(&value.as_str()) {
                bail!("Unsupported Grok Bot parameter {id}={value} for {model}");
            }
            requested.parameters.push(ModelParameterValue {
                id: id.clone(),
                value,
            });
        }
    }
    let effort = translate_shared::read_effort(body)?;
    if let Some(effort) = effort {
        if let Some(id) = super::models::effort_parameter(model) {
            let values = super::models::parameter_values(model, id);
            let value = match effort {
                "minimal" | "fast" => "low",
                "none" if !values.contains(&"none") => "low",
                "max" | "xhigh" if !values.contains(&effort) => {
                    values.last().copied().unwrap_or("high")
                },
                value => value,
            };
            // Explicit Bot parameters take precedence over generic client hints.
            if !requested.parameters.iter().any(|p| p.id == id) {
                requested.parameters.push(ModelParameterValue {
                    id: id.into(),
                    value: value.into(),
                });
            }
        }
    }
    let thinking = body
        .extra
        .get("thinking")
        .and_then(|v| v.get("type"))
        .and_then(Value::as_str);
    if let Some(thinking) = thinking {
        if !matches!(thinking, "enabled" | "disabled" | "adaptive") {
            bail!("Invalid thinking.type");
        }
        if model == "claude-haiku-4-5" && !requested.parameters.iter().any(|p| p.id == "thinking") {
            requested.parameters.push(ModelParameterValue {
                id: "thinking".into(),
                value: (thinking != "disabled").to_string(),
            });
        }
    }
    let mut diagnostics = json!({
        "wire":"InferenceService.Stream", "client_version":super::CLIENT_VERSION,
        "requested_model":model, "requested_effort":effort, "requested_thinking":thinking,
        "effective_parameters":requested.parameters.iter().map(|p| (p.id.clone(), json!(p.value))).collect::<serde_json::Map<String, Value>>(),
        "effort_control":super::models::effort_parameter(model).unwrap_or("upstream_default"),
    });
    let mut wire = StreamRequest {
        requested_model: Some(requested),
        invocation_id: Some(uuid::Uuid::new_v4().to_string()),
        conversation_id: Some(session.into()),
        model_config: Some(ModelConfig {
            max_tokens: body
                .max_tokens
                .map(i32::try_from)
                .transpose()
                .context("max_tokens exceeds int32")?,
            temperature: float_option(body.extra.get("temperature"), "temperature")?,
            top_p: float_option(body.extra.get("top_p"), "top_p")?,
            stop_sequences: body
                .extra
                .get("stop_sequences")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()?
                .unwrap_or_default(),
        }),
        ..Default::default()
    };
    // InferenceModelConfig has no tool_choice field. Auto and none can be
    // represented exactly; required/named choice must not silently become auto.
    let choice = match body.extra.get("tool_choice").filter(|v| !v.is_null()) {
        None => "auto",
        Some(value) => value
            .get("type")
            .and_then(Value::as_str)
            .context("tool_choice must have a type")?,
    };
    if let Some(disable_parallel) = body
        .extra
        .get("tool_choice")
        .and_then(|v| v.get("disable_parallel_tool_use"))
        .filter(|v| !v.is_null())
    {
        let disable_parallel = disable_parallel
            .as_bool()
            .context("tool_choice.disable_parallel_tool_use must be a boolean")?;
        // InferenceModelConfig exposes no parallel-tool control. Accept the
        // client hint without rejecting the request or discarding native calls,
        // and make the upstream-controlled behavior visible in diagnostics.
        diagnostics["requested_parallel_tool_calls"] = json!(!disable_parallel);
        diagnostics["parallel_tool_calls_control"] = json!("upstream_default");
    }
    let tools = body
        .extra
        .get("tools")
        .map(|v| v.as_array().context("tools must be an array"))
        .transpose()?;
    if !matches!(choice, "auto" | "none") {
        bail!("Grok Bot InferenceService supports tool_choice auto or none");
    }
    let mut hosted = BTreeMap::new();
    let mut allowed = BTreeSet::new();
    if choice != "none" {
        for tool in tools.into_iter().flatten() {
            let kind = tool.get("type").and_then(Value::as_str).unwrap_or("custom");
            let is_search = kind.starts_with("web_search");
            let is_fetch = kind.starts_with("web_fetch");
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or(if is_search {
                    "web_search"
                } else if is_fetch {
                    "web_fetch"
                } else {
                    ""
                });
            if name.is_empty() || !allowed.insert(name.into()) {
                bail!("Tool names must be nonempty and unique");
            }
            let (description, schema) = if is_search || is_fetch {
                for field in [
                    "allowed_domains",
                    "blocked_domains",
                    "user_location",
                    "filters",
                    "max_content_tokens",
                ] {
                    if tool.get(field).is_some_and(|v| !v.is_null()) {
                        bail!("Grok Bot web tools do not support {field}");
                    }
                }
                if tool.get("external_web_access") == Some(&Value::Bool(false)) {
                    bail!("Grok Bot search cannot disable external web access");
                }
                let (field, description, kind) = if is_search {
                    ("query", "Search the web for current information.", HostedTool::Search)
                } else {
                    ("url", "Fetch the content of a public web page.", HostedTool::Fetch)
                };
                let max_uses = tool
                    .get("max_uses")
                    .filter(|v| !v.is_null())
                    .map(|v| v.as_u64().context("max_uses must be a nonnegative integer"))
                    .transpose()?;
                hosted.insert(name.into(), HostedToolSpec {
                    kind,
                    max_uses,
                });
                (
                    description.to_string(),
                    json!({"type":"object","properties":{field:{"type":"string"}},"required":[field],"additionalProperties":false}),
                )
            } else {
                let builtin = kind.starts_with("text_editor_") || kind.starts_with("bash_");
                if !matches!(kind, "custom" | "function") && !builtin {
                    bail!("Unsupported Grok Bot tool type: {kind}");
                }
                (
                    tool.get("description")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .into(),
                    if kind.starts_with("text_editor_") && tool.get("input_schema").is_none() {
                        crate::providers::cursor::request::text_editor_input_schema()
                    } else if kind.starts_with("bash_") && tool.get("input_schema").is_none() {
                        json!({"type":"object","properties":{"command":{"type":"string"},"restart":{"type":"boolean"}}})
                    } else {
                        tool.get("input_schema")
                            .cloned()
                            .unwrap_or(json!({"type":"object","properties":{}}))
                    },
                )
            };
            wire.tools.push(AgentTool {
                name: name.into(),
                description,
                parameters: Some(
                    json_to_prost_struct(&schema).context("Tool schema must be an object")?,
                ),
                custom_tool_format: None,
            });
        }
    }
    if let Some(system) = translate_shared::flatten_system_text(body.extra.get("system")) {
        wire.messages.push(CoreMessage {
            role: 4,
            text: Some(system),
            ..Default::default()
        });
    }
    let mut names = BTreeMap::new();
    for message in &body.messages {
        for block in message.content.as_array().into_iter().flatten() {
            if matches!(block["type"].as_str(), Some("tool_use" | "server_tool_use")) {
                names.insert(
                    required(block, "id")?.to_string(),
                    required(block, "name")?.to_string(),
                );
            }
        }
    }
    let mut media_bytes = 0usize;
    for message in &body.messages {
        let role = match message.role.as_str() {
            "user" => 1,
            "assistant" => 2,
            "system" | "developer" => 4,
            _ => bail!("Unsupported message role"),
        };
        if let Some(text) = message.content.as_str() {
            wire.messages.push(CoreMessage {
                role,
                text: Some(text.into()),
                ..Default::default()
            });
            continue;
        }
        let blocks = message
            .content
            .as_array()
            .context("Message content must be text or blocks")?;
        let mut current = CoreMessage {
            role,
            ..Default::default()
        };
        for block in blocks {
            match block["type"]
                .as_str()
                .context("Content block has no type")?
            {
                "text" | "compaction" => {
                    let text = required(
                        block,
                        if block["type"] == "compaction" { "content" } else { "text" },
                    )?;
                    if role == 1 {
                        current
                            .parts
                            .get_or_insert_default()
                            .parts
                            .push(ContentPart {
                                text: Some(TextPart {
                                    text: text.into(),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            });
                    } else {
                        current.text.get_or_insert_default().push_str(text);
                    }
                },
                "document" if role == 1 => {
                    let source = &block["source"];
                    let text = match source["type"].as_str() {
                        Some("text") => required(source, "data")?.to_string(),
                        Some("base64")
                            if source["media_type"]
                                .as_str()
                                .is_some_and(|mime| mime.starts_with("text/")) =>
                        {
                            let data = required(source, "data")?;
                            if data.len() > 16 * 1024 * 1024 {
                                bail!("Document exceeds 12 MiB");
                            }
                            String::from_utf8(
                                base64::engine::general_purpose::STANDARD.decode(data)?,
                            )
                            .context("Text document must be UTF-8")?
                        },
                        _ => bail!(
                            "Grok Bot supports inline text documents; binary files and remote \
                             file IDs require extracted text"
                        ),
                    };
                    media_bytes = media_bytes.saturating_add(text.len());
                    if media_bytes > 24 * 1024 * 1024 {
                        bail!("Attachments exceed 24 MiB");
                    }
                    current
                        .parts
                        .get_or_insert_default()
                        .parts
                        .push(ContentPart {
                            text: Some(TextPart {
                                text,
                                ..Default::default()
                            }),
                            ..Default::default()
                        });
                },
                "image" if role == 1 => {
                    current
                        .parts
                        .get_or_insert_default()
                        .parts
                        .push(image_content(block, &mut media_bytes)?);
                },
                "thinking" if role == 2 => current.reasoning_parts.push(ReasoningPart {
                    text: required(block, "thinking")?.into(),
                    signature: block["signature"].as_str().map(str::to_owned),
                    ..Default::default()
                }),
                "redacted_thinking" if role == 2 => current.reasoning_parts.push(ReasoningPart {
                    is_redacted: true,
                    redacted_data: Some(required(block, "data")?.into()),
                    ..Default::default()
                }),
                "tool_use" | "server_tool_use" if role == 2 => current.tool_calls.push(ToolCall {
                    tool_call_id: super::stream::upstream_tool_id(required(block, "id")?),
                    tool_name: required(block, "name")?.into(),
                    args: Some(
                        json_to_prost_struct(&block["input"])
                            .context("Tool input must be an object")?,
                    ),
                    ..Default::default()
                }),
                "tool_result" | "web_search_tool_result" | "web_fetch_tool_result" => {
                    if current.text.is_some()
                        || current.parts.is_some()
                        || !current.tool_calls.is_empty()
                        || !current.reasoning_parts.is_empty()
                    {
                        wire.messages.push(current);
                        current = CoreMessage {
                            role,
                            ..Default::default()
                        };
                    }
                    let id = required(block, "tool_use_id")?;
                    let name = names
                        .get(id)
                        .context("Tool result has no matching tool call")?;
                    let content = block.get("content").unwrap_or(&Value::Null);
                    let mut result = tool_result(
                        &super::stream::upstream_tool_id(id),
                        name,
                        content,
                        block["is_error"] == true,
                    );
                    for part in content.as_array().into_iter().flatten() {
                        if part["type"] == "image" {
                            result.tool_content.as_mut().expect("tool content").parts[0]
                                .experimental_content
                                .push(image_content(part, &mut media_bytes)?);
                        } else if part["type"] == "text" {
                            result.tool_content.as_mut().expect("tool content").parts[0]
                                .experimental_content
                                .push(ContentPart {
                                    text: Some(TextPart {
                                        text: required(part, "text")?.into(),
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                });
                        }
                    }
                    wire.messages.push(result);
                },
                kind => bail!("Unsupported Grok Bot content block: {kind}"),
            }
        }
        if current.text.is_some()
            || current.parts.is_some()
            || !current.tool_calls.is_empty()
            || !current.reasoning_parts.is_empty()
        {
            wire.messages.push(current);
        }
    }
    diagnostics["hosted_tools"] = json!(hosted.keys().collect::<Vec<_>>());
    diagnostics["client_tool_count"] = json!(allowed.len().saturating_sub(hosted.len()));
    diagnostics["message_count"] = json!(wire.messages.len());
    Ok(PreparedRequest {
        wire,
        hosted,
        allowed,
        diagnostics,
    })
}

fn image_content(block: &Value, media_bytes: &mut usize) -> anyhow::Result<ContentPart> {
    let source = &block["source"];
    let mime = source.get("media_type").and_then(Value::as_str);
    let data = match source["type"].as_str() {
        Some("base64") => {
            let mime = mime
                .filter(|mime| mime.starts_with("image/"))
                .context("Image source requires an image media_type")?;
            let data = required(source, "data")?;
            if data.len() > 16 * 1024 * 1024 {
                bail!("Image exceeds 12 MiB");
            }
            let size = base64::engine::general_purpose::STANDARD
                .decode(data)?
                .len();
            *media_bytes = media_bytes.saturating_add(size);
            if *media_bytes > 24 * 1024 * 1024 {
                bail!("Attachments exceed 24 MiB");
            }
            format!("data:{mime};base64,{data}")
        },
        Some("url") => {
            let raw = required(source, "url")?;
            let url = url::Url::parse(raw).context("Invalid image URL")?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                bail!("Image URL must be HTTP(S) without credentials");
            }
            raw.to_string()
        },
        _ => bail!("Unsupported image source"),
    };
    Ok(ContentPart {
        image: Some(ImagePart {
            data,
            mime_type: mime.map(str::to_owned),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn float_option(value: Option<&Value>, name: &str) -> anyhow::Result<Option<f32>> {
    value
        .filter(|v| !v.is_null())
        .map(|v| {
            v.as_f64()
                .filter(|v| v.is_finite() && v.abs() <= f32::MAX as f64)
                .map(|v| v as f32)
                .with_context(|| format!("Invalid {name}"))
        })
        .transpose()
}

pub fn required<'a>(value: &'a Value, field: &str) -> anyhow::Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .with_context(|| format!("Missing {field}"))
}

pub fn tool_result(id: &str, name: &str, result: &Value, is_error: bool) -> CoreMessage {
    CoreMessage {
        role: 3,
        tool_content: Some(ToolResultContent {
            parts: vec![ToolResultPart {
                tool_call_id: id.into(),
                tool_name: name.into(),
                result: Some(json_to_prost_value(result)),
                is_error,
                ..Default::default()
            }],
        }),
        ..Default::default()
    }
}

/// Reuse the shared Responses history/tool conversion while retaining Bot
/// options that the Cursor Agent bridge cannot represent.
pub fn from_responses(body: &Value, model: &str) -> anyhow::Result<MessagesRequest> {
    let mut normalized = body.clone();
    crate::openai::request::normalize_request(&mut normalized)?;
    let body = &normalized;
    for item in body
        .get("input")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if matches!(item.get("type").and_then(Value::as_str), None | Some("message")) {
            for part in item
                .get("content")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let kind = part.get("type").and_then(Value::as_str).unwrap_or("text");
                if !matches!(
                    kind,
                    "input_text"
                        | "output_text"
                        | "text"
                        | "input_image"
                        | "image"
                        | "input_file"
                        | "document"
                        | "compaction"
                ) {
                    bail!("Unsupported Grok Bot Responses content: {kind}");
                }
            }
        }
    }
    if let Some(value) = body
        .get("max_output_tokens")
        .or_else(|| body.get("max_tokens"))
    {
        if !value.is_null()
            && !value
                .as_u64()
                .is_some_and(|n| n > 0 && n <= i32::MAX as u64)
        {
            bail!("max_output_tokens must be a positive int32");
        }
    }
    if let Some(choice) = body.get("tool_choice").filter(|v| !v.is_null()) {
        if !matches!(choice.as_str(), Some("auto" | "none")) {
            bail!("Grok Bot InferenceService supports tool_choice auto or none");
        }
    }
    let parallel_tool_calls = body
        .get("parallel_tool_calls")
        .filter(|v| !v.is_null())
        .map(|v| v.as_bool().context("parallel_tool_calls must be a boolean"))
        .transpose()?;
    for tool in body
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let kind = tool
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("function");
        if !matches!(kind, "function" | "web_search" | "web_search_preview" | "web_fetch") {
            bail!("Unsupported Grok Bot Responses tool: {kind}");
        }
        if kind != "function" {
            for field in [
                "allowed_domains",
                "blocked_domains",
                "user_location",
                "filters",
                "search_context_size",
                "max_content_tokens",
            ] {
                if tool.get(field).is_some_and(|v| !v.is_null()) {
                    bail!("Grok Bot web tools do not support {field}");
                }
            }
            if tool.get("external_web_access") == Some(&Value::Bool(false)) {
                bail!("Grok Bot search cannot disable external web access");
            }
        }
    }
    let mut messages = crate::openai::responses_to_messages(body)?;
    messages.model = Some(model.into());
    if let Some(parallel) = parallel_tool_calls {
        let choice = body
            .get("tool_choice")
            .and_then(Value::as_str)
            .unwrap_or("auto");
        messages.extra.insert(
            "tool_choice".into(),
            json!({"type":choice,"disable_parallel_tool_use":!parallel}),
        );
    }
    if let Some(options) = body.get("grok_bot") {
        messages.extra.insert("grok_bot".into(), options.clone());
    }
    Ok(messages)
}
