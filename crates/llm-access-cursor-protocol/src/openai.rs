use serde_json::{Map, Value, json};

pub mod compatibility;
pub mod request;

use crate::anthropic::{
    schema::{Message, MessagesRequest},
    sse::{SseEvent, encode_sse_event, parse_sse_events},
};

pub fn catalog_model(id: &str, owned_by: &str) -> Value {
    // grok-build's official Grok path is OpenAI Responses (`/v1/responses`).
    // Custom `[model.*]` blocks default to Chat Completions if this field is
    // omitted; advertising `messages` forced Anthropic onto grok-build.
    let api_backend = "responses";
    let context_window = if id.contains("[1m]") || id.contains("fable") {
        1_000_000
    } else if owned_by == "grok" {
        500_000
    } else {
        256_000
    };
    let supports_reasoning_effort = match owned_by {
        "grok" => true,
        "cursor" if cursor_honors_effort(id) => true,
        _ => false,
    };
    let (reasoning_effort, reasoning_efforts, supports_backend_search) = match (owned_by, id) {
        ("grok", "grok-4.6" | "grok:grok-4.6") => ("high", grok46_reasoning_efforts(), true),
        ("cursor", id) if id.contains("grok-4.6") => ("high", grok46_reasoning_efforts(), true),
        ("grok", "grok-4.5") => ("high", grok45_reasoning_efforts(), false),
        ("grok", _) => ("high", generic_reasoning_efforts(), false),
        ("cursor", _) if supports_reasoning_effort => ("high", cursor_reasoning_efforts(), true),
        ("cursor" | "grok_bot", _) => ("high", json!([]), true),
        _ if supports_reasoning_effort => ("high", generic_reasoning_efforts(), false),
        _ => ("high", json!([]), false),
    };
    let mut model = json!({
        "id": id,
        "model": id,
        "object": "model",
        "created": 0,
        "owned_by": owned_by,
        "api_backend": api_backend,
        "context_window": context_window,
        "supports_reasoning_effort": supports_reasoning_effort,
        "supports_tool_use": matches!(owned_by, "cursor" | "grok" | "grok_bot"),
        "supports_backend_search": supports_backend_search,
    });
    if supports_reasoning_effort {
        model["reasoning_effort"] = json!(reasoning_effort);
        model["reasoning_efforts"] = reasoning_efforts;
    }
    model
}

fn grok46_reasoning_efforts() -> Value {
    json!([
        {
            "value": "xhigh",
            "label": "Extra High Effort",
            "description": "Highest effort and reasoning level"
        },
        {
            "value": "high",
            "label": "High Effort",
            "description": "Higher implementation quality with extensive reasoning",
            "default": true
        },
        {
            "value": "medium",
            "label": "Medium Effort",
            "description": "Balanced effort with standard implementation and testing"
        },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

fn grok45_reasoning_efforts() -> Value {
    json!([
        {
            "value": "high",
            "label": "High Effort",
            "description": "Highest implementation quality with extensive reasoning",
            "default": true
        },
        {
            "value": "medium",
            "label": "Medium Effort",
            "description": "Balanced effort with standard implementation and testing"
        },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

fn cursor_reasoning_efforts() -> Value {
    json!([
        {
            "value": "max",
            "label": "Max Effort",
            "description": "Highest implementation quality"
        },
        {
            "value": "high",
            "label": "High Effort",
            "description": "Higher implementation quality",
            "default": true
        },
        {
            "value": "medium",
            "label": "Medium Effort",
            "description": "Balanced effort"
        },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

fn cursor_honors_effort(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    if lower.contains("grok-4.6") {
        return true;
    }
    if lower.contains("grok") || lower == "auto" {
        return false;
    }
    lower.contains("fable")
        || lower.contains("composer")
        || lower == "cursor"
        || lower == "cursor-agent"
        || lower == "cursor-plan"
        || lower == "cursor-ask"
        || lower.starts_with("cursor-composer")
}

fn generic_reasoning_efforts() -> Value {
    json!([
        {
            "value": "high",
            "label": "High Effort",
            "default": true
        },
        { "value": "medium", "label": "Medium Effort" },
        {
            "value": "low",
            "label": "Low Effort",
            "description": "Quick, fast implementations"
        }
    ])
}

pub fn responses_model(body: &Value) -> Option<String> {
    body.get("model")
        .and_then(Value::as_str)
        .filter(|model| !model.is_empty())
        .map(str::to_string)
}

pub fn responses_to_messages(body: &Value) -> anyhow::Result<MessagesRequest> {
    // Both raw Grok Responses and Cursor's Messages bridge use the same Lite
    // lowering. Borrow ordinary requests; clone only when a declaration exists.
    let mut normalized;
    let body = if body
        .get("input")
        .and_then(Value::as_array)
        .is_some_and(|items| items.iter().any(|item| item["type"] == "additional_tools"))
    {
        normalized = body.clone();
        request::normalize_request(&mut normalized)?;
        &normalized
    } else {
        body
    };
    let model = responses_model(body);
    let max_tokens = body
        .get("max_output_tokens")
        .or_else(|| body.get("max_tokens"))
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok());
    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let mut extra = Map::new();
    if let Some(instructions) = body.get("instructions") {
        extra.insert("system".into(), instructions.clone());
    }
    if let Some(tools) = body.get("tools") {
        // This bridge serves Cursor irrespective of the model family. Grok
        // OAuth uses raw Responses and never executes the converted request.
        extra.insert("tools".into(), convert_tools(tools)?);
    } else {
        // Absence of Responses tools is an empty client catalog, never
        // permission to expose Cursor's implicit filesystem/shell tools.
        extra.insert("tools".into(), json!([]));
    }
    if let Some(effort) = body.pointer("/reasoning/effort") {
        if let Some(value) = effort.as_str() {
            crate::providers::translate_shared::parse_effort_str(value)?;
        } else if !effort.is_null() {
            anyhow::bail!("Invalid reasoning.effort: must be a string");
        }
        extra.insert("output_config".into(), json!({ "effort": effort }));
    }
    if let Some(thinking) = body.get("thinking") {
        extra.insert("thinking".into(), thinking.clone());
    }
    if let Some(tool_choice) = body.get("tool_choice") {
        extra.insert("tool_choice".into(), convert_tool_choice(tool_choice));
    }
    if let Some(temperature) = body.get("temperature") {
        extra.insert("temperature".into(), temperature.clone());
    }
    if let Some(top_p) = body.get("top_p") {
        extra.insert("top_p".into(), top_p.clone());
    }
    if let Some(previous) = body.get("previous_response_id") {
        extra.insert("previous_response_id".into(), previous.clone());
    }
    if let Some(metadata) = body.get("metadata") {
        extra.insert("metadata".into(), metadata.clone());
    }
    // Responses clients may use Anthropic's server-side compaction extension.
    // Keep it in the flattened Messages request so providers can translate
    // the edit or isolate the dedicated xai-compact operation.
    if let Some(context_management) = body.get("context_management") {
        extra.insert("context_management".into(), context_management.clone());
    }
    let (messages, system_parts) = convert_input(body.get("input"))?;
    if !system_parts.is_empty() {
        let existing = extra
            .get("system")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut parts = Vec::new();
        if !existing.is_empty() {
            parts.push(existing);
        }
        parts.extend(system_parts);
        extra.insert("system".into(), json!(parts.join("\n")));
    }
    Ok(MessagesRequest {
        model,
        max_tokens,
        messages,
        stream,
        extra,
    })
}

fn convert_tools(tools: &Value) -> anyhow::Result<Value> {
    let Some(items) = tools.as_array() else {
        anyhow::bail!("tools must be an array");
    };
    let mut out = Vec::new();
    for tool in items {
        let kind = tool
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("function");
        match kind {
            "web_search" | "web_search_preview" => out.push(json!({
                "type": "web_search_20250305",
                "name": "web_search"
            })),
            "web_fetch" => out.push(json!({
                "type": "web_fetch_20250910",
                "name": "web_fetch"
            })),
            "x_search" => out.push(json!({
                "name": "XSearch",
                "description": "Search X",
                "input_schema": {"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}
            })),
            "function" => {
                let name = tool
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("function tool lacks name"))?;
                let schema = tool
                    .get("parameters")
                    .or_else(|| tool.get("input_schema"))
                    .cloned()
                    .unwrap_or_else(|| json!({"type":"object"}));
                out.push(json!({
                    "name": name,
                    "description": tool.get("description").cloned().unwrap_or(json!("")),
                    "input_schema": schema
                }));
            }
            _ => anyhow::bail!("unsupported Responses tool type for Cursor: {kind}"),
        }
    }
    // Responses' web_search capability includes opening result pages. Keep
    // both operations server-owned; never convert either into a client
    // function simply because an agent also has a custom WebSearch tool.
    if out.iter().any(|tool| tool["type"] == "web_search_20250305")
        && !out.iter().any(|tool| tool["type"] == "web_fetch_20250910")
    {
        out.push(json!({"type":"web_fetch_20250910","name":"web_fetch"}));
    }
    Ok(Value::Array(out))
}

fn convert_tool_choice(value: &Value) -> Value {
    match value {
        Value::String(choice) => match choice.as_str() {
            "required" => json!({"type": "any"}),
            "none" => json!({"type": "none"}),
            _ => json!({"type": "auto"}),
        },
        Value::Object(object) if object.get("type").and_then(Value::as_str) == Some("function") => {
            json!({
                "type": "tool",
                "name": object.get("name").cloned().unwrap_or(json!(""))
            })
        },
        Value::Object(object)
            if matches!(
                object.get("type").and_then(Value::as_str),
                Some("web_search" | "web_search_preview")
            ) =>
        {
            json!({"type":"tool","name":"web_search"})
        },
        other => other.clone(),
    }
}

fn convert_input(input: Option<&Value>) -> anyhow::Result<(Vec<Message>, Vec<String>)> {
    let Some(input) = input else {
        return Ok((Vec::new(), Vec::new()));
    };
    if let Some(text) = input.as_str() {
        return Ok((
            vec![Message {
                role: "user".into(),
                content: json!(text),
            }],
            Vec::new(),
        ));
    }
    let Some(items) = input.as_array() else {
        anyhow::bail!("input must be a string or array");
    };
    let mut messages = Vec::new();
    let mut system_parts = Vec::new();
    for item in items {
        let kind = item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("message");
        match kind {
            "message" => {
                let role = item
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or("user")
                    .to_string();
                if role == "system" {
                    let text = flatten_text_content(item.get("content"));
                    if !text.is_empty() {
                        system_parts.push(text);
                    }
                    continue;
                }
                messages.push(Message {
                    role,
                    content: convert_message_content(item.get("content"))?,
                });
            },
            "reasoning" => {
                let text = reasoning_text(item);
                let signature = item
                    .get("encrypted_content")
                    .and_then(Value::as_str)
                    .filter(|v| !v.is_empty());
                if !text.is_empty() {
                    let mut block = json!({"type":"thinking","thinking":text});
                    if let Some(signature) = signature {
                        block["signature"] = json!(signature);
                    }
                    messages.push(Message {
                        role: "assistant".into(),
                        content: json!([block]),
                    });
                } else if let Some(data) = signature {
                    messages.push(Message {
                        role: "assistant".into(),
                        content: json!([{"type":"redacted_thinking","data":data}]),
                    });
                }
            },
            "function_call" => {
                let id = item
                    .get("call_id")
                    .or_else(|| item.get("id"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("function_call lacks call_id"))?;
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("function_call lacks name"))?;
                let arguments = item.get("arguments").cloned().unwrap_or(json!("{}"));
                let input = match arguments {
                    Value::String(raw) => serde_json::from_str(&raw).map_err(|error| {
                        anyhow::anyhow!("invalid function_call arguments: {error}")
                    })?,
                    other => other,
                };
                messages.push(Message {
                    role: "assistant".into(),
                    content: json!([{
                        "type": "tool_use",
                        "id": id,
                        "name": name,
                        "input": input
                    }]),
                });
            },
            "function_call_output" => {
                let id = item
                    .get("call_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("function_call_output lacks call_id"))?;
                let output = item.get("output").cloned().unwrap_or(json!(""));
                let content = match output {
                    Value::String(text) => json!(text),
                    Value::Array(_) => convert_message_content(Some(&output))?,
                    other => json!(other.to_string()),
                };
                messages.push(Message {
                    role: "user".into(),
                    content: json!([{
                        "type": "tool_result",
                        "tool_use_id": id,
                        "content": content
                    }]),
                });
            },
            "web_search_call" => {
                item.get("id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("web_search_call lacks id"))?;
                // Responses replay contains action/source metadata, not
                // Anthropic's encrypted search content or fetched document.
                // Preserve exactly that evidence instead of inventing a
                // successful empty server-tool result (or dropping sources).
                messages.push(Message {
                    role: "assistant".into(),
                    content: json!([{"type":"text", "text": format!(
                        "Previous hosted web tool activity (action metadata only; no page body):\n{item}"
                    )}]),
                });
            },
            // Responses may carry a compaction result as a standalone item.
            // Preserve it as an assistant compaction block instead of silently
            // dropping the summary before it reaches the provider.
            "compaction" => {
                let content = item
                    .get("content")
                    .or_else(|| item.get("text"))
                    .cloned()
                    .unwrap_or_else(|| json!(""));
                messages.push(Message {
                    role: "assistant".into(),
                    content: json!([{"type":"compaction","content":content}]),
                });
            },
            _ => anyhow::bail!("unsupported Responses input item type for Cursor: {kind}"),
        }
    }
    Ok((messages, system_parts))
}

fn flatten_text_content(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(|part| {
                part.get("text")
                    .and_then(Value::as_str)
                    .or_else(|| part.as_str())
            })
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn reasoning_text(item: &Value) -> String {
    for key in ["content", "summary"] {
        if let Some(parts) = item.get(key).and_then(Value::as_array) {
            let text = parts
                .iter()
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("");
            if !text.is_empty() {
                return text;
            }
        }
    }
    item.get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn convert_message_content(content: Option<&Value>) -> anyhow::Result<Value> {
    let Some(content) = content else {
        return Ok(json!(""));
    };
    if let Some(text) = content.as_str() {
        return Ok(json!(text));
    }
    let Some(parts) = content.as_array() else {
        anyhow::bail!("message content must be text or parts");
    };
    let mut blocks = Vec::new();
    for part in parts {
        let kind = part.get("type").and_then(Value::as_str).unwrap_or("text");
        match kind {
            "input_text" | "output_text" | "text" => {
                if let Some(text) = part.get("text").and_then(Value::as_str) {
                    blocks.push(json!({"type":"text","text": text}));
                }
            },
            "input_image" | "image" => {
                if let Some(url) = part.get("image_url").and_then(|value| {
                    value
                        .as_str()
                        .or_else(|| value.get("url").and_then(Value::as_str))
                }) {
                    if let Some(image) = data_uri_image(url)? {
                        blocks.push(image);
                    } else {
                        blocks.push(json!({
                            "type": "image",
                            "source": { "type": "url", "url": url }
                        }));
                    }
                } else if let Some(source) = part.get("source") {
                    blocks.push(json!({"type":"image","source": source}));
                }
            },
            "compaction" => {
                let content = part
                    .get("content")
                    .or_else(|| part.get("text"))
                    .cloned()
                    .unwrap_or_else(|| json!(""));
                blocks.push(json!({"type":"compaction","content":content}));
            },
            _ => {},
        }
    }
    Ok(Value::Array(blocks))
}

const MAX_DATA_URI_CHARS: usize = 15 * 1024 * 1024;

fn data_uri_image(url: &str) -> anyhow::Result<Option<Value>> {
    let Some(rest) = url.strip_prefix("data:") else {
        return Ok(None);
    };
    let Some((meta, data)) = rest.split_once(',') else {
        anyhow::bail!("invalid data-URI image");
    };
    if data.len() > MAX_DATA_URI_CHARS {
        anyhow::bail!("data-URI image exceeds the size limit");
    }
    if !meta.contains("base64") {
        anyhow::bail!("data-URI image must be base64");
    }
    let media_type = meta.split(';').next().unwrap_or("image/png");
    if !media_type.starts_with("image/") {
        anyhow::bail!("data-URI must be an image");
    }
    Ok(Some(json!({
        "type": "image",
        "source": {
            "type": "base64",
            "media_type": media_type,
            "data": data
        }
    })))
}

#[derive(Default)]
pub struct AnthropicToResponses {
    cursor_usage: Option<crate::providers::cursor::usage::CursorUsageHandle>,
    buffer: Vec<u8>,
    id: String,
    model: String,
    function_names: request::FunctionNames,
    started: bool,
    finished: bool,
    failed: bool,
    failed_kind: Option<String>,
    failed_message: Option<String>,
    saw_keepalive: bool,
    sequence: u64,
    input_tokens: u64,
    output_tokens: u64,
    cached_tokens: u64,
    cache_write_tokens: u64,
    tool_index: usize,
    next_output_index: usize,
    text_output_index: Option<usize>,
    tool_output_indexes: Vec<usize>,
    text_item_id: Option<String>,
    text: String,
    reasoning_text: String,
    reasoning_signature: String,
    reasoning_blocks: Vec<(usize, Value)>,
    reasoning_active_index: Option<usize>,
    reasoning_output_index: Option<usize>,
    compaction_text: String,
    compaction_item_id: Option<String>,
    compaction_output_index: Option<usize>,
    compaction_active_index: Option<usize>,
    tool_item_ids: Vec<String>,
    hosted_tools: Vec<HostedResponsesTool>,
    output_items: Vec<Value>,
    stop_reason: Option<String>,
}

#[derive(Debug, Clone)]
struct HostedResponsesTool {
    anthropic_index: usize,
    tool_use_id: String,
    item_id: String,
    name: String,
    arguments: String,
    output_index: usize,
    completed: bool,
}

impl HostedResponsesTool {
    fn action(&self, sources: Vec<Value>) -> Value {
        let arguments = serde_json::from_str::<Value>(&self.arguments).unwrap_or(Value::Null);
        if self.name == "web_fetch" {
            json!({"type":"open_page","url":arguments.get("url").and_then(Value::as_str)})
        } else {
            json!({"type":"search","query":arguments.get("query").and_then(Value::as_str),"sources":sources})
        }
    }
}

impl AnthropicToResponses {
    pub fn with_cursor_usage(
        mut self,
        usage: Option<crate::providers::cursor::usage::CursorUsageHandle>,
    ) -> Self {
        self.cursor_usage = usage;
        self
    }
    /// Preserve the client's function identity across Cursor's MCP transport.
    pub fn with_function_names(mut self, names: request::FunctionNames) -> Self {
        self.function_names = names;
        self
    }

    pub fn new(id: String, model: String) -> Self {
        Self {
            id,
            model,
            ..Self::default()
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.buffer.extend_from_slice(chunk);
        let mut out = Vec::new();
        if let Some(split) = self
            .buffer
            .windows(2)
            .rposition(|window| window == b"\n\n")
            .map(|index| index + 2)
        {
            let ready: Vec<u8> = self.buffer.drain(..split).collect();
            for event in parse_sse_events(&ready) {
                out.extend(self.render(&event));
            }
        }
        out
    }

    pub fn finish(&mut self) -> Vec<u8> {
        let rest = std::mem::take(&mut self.buffer);
        let mut out = Vec::new();
        for event in parse_sse_events(&rest) {
            out.extend(self.render(&event));
        }
        if self.started && !self.finished && !self.failed {
            if self.has_deliverable_output() {
                // grok-build retries a failed Responses stream. A text (or
                // tool_use) turn that lost `message_stop` must complete.
                out.extend(self.completed());
            } else {
                out.extend(self.fail("upstream stream ended without completion"));
            }
        }
        out
    }

    pub fn fail(&mut self, message: &str) -> Vec<u8> {
        self.fail_with("api_error", message)
    }

    fn fail_with(&mut self, kind: &str, message: &str) -> Vec<u8> {
        if self.finished || self.failed {
            return Vec::new();
        }
        self.failed_kind = Some(kind.to_string());
        self.failed_message = Some(message.to_string());
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            out.extend(self.emit(json!({
                "type": "response.created",
                "response": self.base_response("in_progress", json!([]))
            })));
        }
        out.extend(self.failed_event(message));
        out
    }

    pub fn failure_message(&self) -> Option<&str> {
        self.failed_message.as_deref()
    }

    /// HTTP status grok-build should see when this failure happened before any
    /// model output. `None` means keep the streaming 200 and `response.failed`.
    pub fn http_error_status(&self) -> Option<u16> {
        if !self.failed || self.has_deliverable_output() {
            return None;
        }
        let message = self.failed_message.as_deref().unwrap_or("");
        let kind = self.failed_kind.as_deref().unwrap_or("");
        let from_kind = match kind {
            "rate_limit_error" => 429,
            "authentication_error" => 401,
            "permission_error" => 403,
            "invalid_request_error" => 400,
            "not_found_error" => 404,
            _ => crate::retry::classify_proxy_error_status(502, message),
        };
        let status = crate::retry::classify_proxy_error_status(from_kind, message);
        (400..500).contains(&status).then_some(status)
    }

    pub(crate) fn should_stop_error_peek(&self) -> bool {
        self.has_deliverable_output()
            || self.saw_keepalive
            || (self.failed && self.http_error_status().is_none())
    }

    fn render(&mut self, event: &SseEvent) -> Vec<u8> {
        if self.finished || self.failed {
            return Vec::new();
        }
        let Ok(value) = serde_json::from_str::<Value>(&event.data) else {
            return Vec::new();
        };
        let typ = value.get("type").and_then(Value::as_str).unwrap_or("");
        match typ {
            "message_start" => {
                if let Some(model) = value.pointer("/message/model").and_then(Value::as_str) {
                    self.model = model.to_string();
                }
                if let Some(usage) = value.pointer("/message/usage") {
                    self.ingest_usage(usage);
                }
                self.start_response()
            },
            "content_block_delta" => {
                let delta = value.get("delta").cloned().unwrap_or(Value::Null);
                match delta.get("type").and_then(Value::as_str) {
                    Some("thinking_delta") => {
                        self.reasoning_active_index = value
                            .get("index")
                            .and_then(Value::as_u64)
                            .map(|v| v as usize);
                        if let Some(text) = delta.get("thinking").and_then(Value::as_str) {
                            self.reasoning_delta(text)
                        } else {
                            Vec::new()
                        }
                    },
                    Some("signature_delta") => {
                        self.reasoning_active_index = value
                            .get("index")
                            .and_then(Value::as_u64)
                            .map(|v| v as usize);
                        let out = if self.reasoning_output_index.is_none() {
                            self.reasoning_delta("")
                        } else {
                            Vec::new()
                        };
                        if let Some(signature) = delta.get("signature").and_then(Value::as_str) {
                            self.reasoning_signature.push_str(signature);
                        }
                        out
                    },
                    Some("compaction_delta") => {
                        let Some(text) = delta.get("content").and_then(Value::as_str) else {
                            return Vec::new();
                        };
                        // xAI's Responses decoder does not define a
                        // `response.compaction.*` stream event. Compaction
                        // summaries are represented as ordinary assistant
                        // output text so strict clients can decode them.
                        self.compaction_text_delta(text)
                    },
                    Some("text_delta") => {
                        self.text_delta(delta.get("text").and_then(Value::as_str))
                    },
                    Some("input_json_delta") => {
                        if let Some(partial) = delta.get("partial_json").and_then(Value::as_str) {
                            let content_index = value
                                .get("index")
                                .and_then(Value::as_u64)
                                .unwrap_or(usize::MAX as u64)
                                as usize;
                            if let Some(hosted) = self
                                .hosted_tools
                                .iter_mut()
                                .find(|tool| tool.anthropic_index == content_index)
                            {
                                hosted.arguments.push_str(partial);
                                return Vec::new();
                            }
                            let index = self.tool_index.saturating_sub(1);
                            let tool_item_id = self.tool_item_ids.get(index).map(String::as_str);
                            if let Some(item) = self.output_items.iter_mut().find(|item| {
                                tool_item_id.is_some_and(|id| {
                                    item.get("id").and_then(Value::as_str) == Some(id)
                                })
                            }) {
                                let current = item
                                    .get("arguments")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                                item["arguments"] = json!(format!("{current}{partial}"));
                            }
                            let item_id = self
                                .tool_item_ids
                                .get(index)
                                .cloned()
                                .unwrap_or_else(|| format!("fc_{index}"));
                            self.emit(json!({
                                "type": "response.function_call_arguments.delta",
                                "item_id": item_id,
                                "output_index": self.tool_output_index(index),
                                "delta": partial
                            }))
                        } else {
                            Vec::new()
                        }
                    },
                    _ => Vec::new(),
                }
            },
            "content_block_start" => {
                let block = value.get("content_block").cloned().unwrap_or(Value::Null);
                if block.get("type").and_then(Value::as_str) == Some("compaction") {
                    let index = value.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                    let item_id = format!("msg_cmp_{}_{}", self.id, index);
                    let output_index = self.allocate_output_index();
                    self.compaction_item_id = Some(item_id.clone());
                    self.compaction_output_index = Some(output_index);
                    self.compaction_active_index = Some(index);
                    self.compaction_text.clear();
                    let item = json!({
                        "type": "message",
                        "id": item_id,
                        "role": "assistant",
                        "status": "in_progress",
                        "content": []
                    });
                    self.output_items.push(item.clone());
                    let mut out = self.emit(json!({
                        "type": "response.output_item.added",
                        "output_index": output_index,
                        "item": item
                    }));
                    out.extend(self.emit(json!({
                        "type": "response.content_part.added",
                        "item_id": self.compaction_item_id.clone().unwrap_or_default(),
                        "output_index": output_index,
                        "content_index": 0,
                        "part": {
                            "type": "output_text",
                            "text": "",
                            "annotations": [],
                            "logprobs": []
                        }
                    })));
                    if let Some(content) = block.get("content").and_then(Value::as_str) {
                        out.extend(self.compaction_text_delta(content));
                    }
                    out
                } else if block.get("type").and_then(Value::as_str) == Some("tool_use") {
                    self.tool_index += 1;
                    let call_id = block
                        .get("id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let wire_name = block.get("name").and_then(Value::as_str).unwrap_or("");
                    let name = self
                        .function_names
                        .get(wire_name)
                        .map(String::as_str)
                        .unwrap_or(wire_name)
                        .to_string();
                    let item_id = format!("fc_{call_id}");
                    self.tool_item_ids.push(item_id.clone());
                    let output_index = self.allocate_output_index();
                    self.tool_output_indexes.push(output_index);
                    let item = json!({
                        "type": "function_call",
                        "id": item_id,
                        "call_id": call_id,
                        "name": name,
                        "arguments": "",
                        "status": "in_progress"
                    });
                    self.output_items.push(item.clone());
                    self.emit(json!({
                        "type": "response.output_item.added",
                        "output_index": output_index,
                        "item": item
                    }))
                } else if block.get("type").and_then(Value::as_str) == Some("server_tool_use") {
                    self.start_hosted_tool(
                        value.get("index").and_then(Value::as_u64).unwrap_or(0) as usize,
                        &block,
                    )
                } else if matches!(
                    block.get("type").and_then(Value::as_str),
                    Some("web_search_tool_result" | "web_fetch_tool_result")
                ) {
                    self.finish_hosted_tool(&block)
                } else {
                    Vec::new()
                }
            },
            "message_delta" => {
                if let Some(reason) = value
                    .pointer("/delta/stop_reason")
                    .and_then(Value::as_str)
                    .filter(|reason| !reason.is_empty())
                {
                    self.stop_reason = Some(reason.to_string());
                }
                if let Some(usage) = value.get("usage") {
                    self.ingest_usage(usage);
                }
                Vec::new()
            },
            "content_block_stop" => {
                let index = value
                    .get("index")
                    .and_then(Value::as_u64)
                    .unwrap_or(usize::MAX as u64) as usize;
                if self.reasoning_active_index == Some(index) {
                    self.close_reasoning()
                } else if self.compaction_active_index == Some(index) {
                    self.compaction_active_index = None;
                    self.close_compaction_item()
                } else {
                    Vec::new()
                }
            },
            "message_stop" => self.completed(),
            "error" => {
                let message = value
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("upstream error");
                let kind = value
                    .pointer("/error/type")
                    .and_then(Value::as_str)
                    .unwrap_or("api_error");
                self.fail_with(kind, message)
            },
            "ping" => {
                self.saw_keepalive = true;
                // grok-build /v1/responses idle-watchdogs on a silent body.
                // Anthropic `ping` must become Responses bytes, not drop.
                if !self.started {
                    return self.start_response();
                }
                self.emit(json!({
                    "type": "response.in_progress",
                    "response": self.base_response(
                        "in_progress",
                        json!(self.output_items.clone())
                    )
                }))
            },
            _ => Vec::new(),
        }
    }

    fn start_response(&mut self) -> Vec<u8> {
        if self.started {
            return Vec::new();
        }
        self.started = true;
        let mut out = self.emit(json!({
            "type": "response.created",
            "response": self.base_response("in_progress", json!([]))
        }));
        out.extend(self.emit(json!({
            "type": "response.in_progress",
            "response": self.base_response("in_progress", json!([]))
        })));
        out
    }

    fn reasoning_delta(&mut self, text: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let output_index = if let Some(index) = self.reasoning_output_index {
            index
        } else {
            let index = self.allocate_output_index();
            self.reasoning_output_index = Some(index);
            out.extend(self.emit(json!({
                "type": "response.output_item.added",
                "output_index": index,
                "item": self.reasoning_item("in_progress")
            })));
            index
        };
        self.reasoning_text.push_str(text);
        out.extend(self.emit(json!({
            "type": "response.reasoning_text.delta",
            "item_id": format!("rs_{}_{}", self.id, self.reasoning_output_index.unwrap_or(0)),
            "output_index": output_index,
            "content_index": 0,
            "delta": text
        })));
        out
    }

    fn reasoning_item(&self, status: &str) -> Value {
        let mut item = json!({
            "type": "reasoning",
            "id": format!("rs_{}_{}", self.id, self.reasoning_output_index.unwrap_or(0)),
            "status": status,
            "summary": [],
            "content": [{"type": "reasoning_text", "text": self.reasoning_text}]
        });
        if !self.reasoning_signature.is_empty() {
            item["encrypted_content"] = json!(self.reasoning_signature);
        }
        item
    }

    fn close_reasoning(&mut self) -> Vec<u8> {
        let Some(index) = self.reasoning_output_index else {
            return Vec::new();
        };
        let item = self.reasoning_item("completed");
        let mut out = self.emit(json!({
            "type":"response.reasoning_text.done","item_id":item["id"],
            "output_index":index,"content_index":0,"text":self.reasoning_text,
        }));
        out.extend(
            self.emit(json!({"type":"response.output_item.done","output_index":index,"item":item})),
        );
        self.reasoning_blocks.push((index, item));
        self.reasoning_output_index = None;
        self.reasoning_active_index = None;
        self.reasoning_text.clear();
        self.reasoning_signature.clear();
        out
    }

    fn text_delta(&mut self, text: Option<&str>) -> Vec<u8> {
        let Some(text) = text else {
            return Vec::new();
        };
        self.text.push_str(text);
        let mut out = Vec::new();
        if self.text_item_id.is_none() {
            let item_id = format!("msg_{}", self.id);
            let output_index = self.allocate_output_index();
            self.text_item_id = Some(item_id.clone());
            self.text_output_index = Some(output_index);
            out.extend(self.emit(json!({
                "type": "response.output_item.added",
                "output_index": output_index,
                "item": {
                    "type": "message",
                    "id": item_id,
                    "role": "assistant",
                    "status": "in_progress",
                    "content": []
                }
            })));
            out.extend(self.emit(json!({
                "type": "response.content_part.added",
                "item_id": item_id,
                "output_index": output_index,
                "content_index": 0,
                "part": { "type": "output_text", "text": "", "annotations": [], "logprobs": [] }
            })));
        }
        let item_id = self.text_item_id.clone().unwrap_or_default();
        let output_index = self.text_output_index.unwrap_or(0);
        out.extend(self.emit(json!({
            "type": "response.output_text.delta",
            "item_id": item_id,
            "output_index": output_index,
            "content_index": 0,
            "delta": text,
            "logprobs": []
        })));
        out
    }

    fn start_hosted_tool(&mut self, anthropic_index: usize, block: &Value) -> Vec<u8> {
        if !matches!(block.get("name").and_then(Value::as_str), Some("web_search" | "web_fetch")) {
            return Vec::new();
        }
        let tool_use_id = block
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let name = block
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("web_search")
            .to_string();
        let item_id = format!(
            "ws_{}",
            tool_use_id
                .strip_prefix("srvtoolu_")
                .unwrap_or(&tool_use_id)
        );
        let output_index = self.allocate_output_index();
        let item = json!({
            "type": "web_search_call",
            "id": item_id,
            "status": "in_progress",
            "action": {"type": if name == "web_fetch" { "open_page" } else { "search" }}
        });
        self.output_items.push(item.clone());
        self.hosted_tools.push(HostedResponsesTool {
            anthropic_index,
            tool_use_id,
            item_id: item_id.clone(),
            name,
            arguments: String::new(),
            output_index,
            completed: false,
        });
        let mut out = self.emit(json!({
            "type": "response.output_item.added",
            "output_index": output_index,
            "item": item
        }));
        out.extend(self.emit(json!({
            "type": "response.web_search_call.in_progress",
            "output_index": output_index,
            "item_id": item_id
        })));
        out.extend(self.emit(json!({
            "type": "response.web_search_call.searching",
            "output_index": output_index,
            "item_id": item_id
        })));
        out
    }

    fn finish_hosted_tool(&mut self, block: &Value) -> Vec<u8> {
        let tool_use_id = block
            .get("tool_use_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let Some(index) = self
            .hosted_tools
            .iter()
            .position(|tool| tool.tool_use_id == tool_use_id && !tool.completed)
        else {
            return Vec::new();
        };
        let (item_id, output_index, action) = {
            let tool = &self.hosted_tools[index];
            let sources = block
                .get("content")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|result| {
                    result
                        .get("url")
                        .and_then(Value::as_str)
                        .filter(|url| !url.trim().is_empty())
                        .map(|url| json!({"type": "url", "url": url}))
                })
                .collect();
            (tool.item_id.clone(), tool.output_index, tool.action(sources))
        };
        let failed = block
            .get("content")
            .and_then(|content| content.get("type"))
            .and_then(Value::as_str)
            .is_some_and(|kind| {
                matches!(kind, "web_search_tool_result_error" | "web_fetch_tool_result_error")
            });
        let item = json!({
            "type": "web_search_call",
            "id": item_id,
            "status": if failed { "failed" } else { "completed" },
            "action": action
        });
        if let Some(stored) = self
            .output_items
            .iter_mut()
            .find(|stored| stored.get("id").and_then(Value::as_str) == Some(item_id.as_str()))
        {
            *stored = item.clone();
        }
        self.hosted_tools[index].completed = true;
        let mut out = if failed {
            Vec::new()
        } else {
            self.emit(json!({
                "type": "response.web_search_call.completed",
                "output_index": output_index,
                "item_id": item_id
            }))
        };
        out.extend(self.emit(json!({
            "type": "response.output_item.done",
            "output_index": output_index,
            "item": item
        })));
        out
    }

    fn has_deliverable_output(&self) -> bool {
        !self.text.is_empty()
            || !self.output_items.is_empty()
            || !self.reasoning_text.is_empty()
            || !self.reasoning_blocks.is_empty()
    }

    fn compaction_text_delta(&mut self, text: &str) -> Vec<u8> {
        if text.is_empty() {
            return Vec::new();
        }
        let Some(item_id) = self.compaction_item_id.clone() else {
            // A well-formed Anthropic stream starts a compaction block before
            // sending its deltas. Drop an orphan delta rather than emitting a
            // Responses event with an empty item id that strict clients reject.
            return Vec::new();
        };
        self.compaction_text.push_str(text);
        if let Some(item) = self
            .output_items
            .iter_mut()
            .find(|item| item.get("id").and_then(Value::as_str) == Some(item_id.as_str()))
        {
            item["content"] = json!([{
                "type": "output_text",
                "text": self.compaction_text.clone(),
                "annotations": [],
                "logprobs": []
            }]);
        }
        self.emit(json!({
            "type": "response.output_text.delta",
            "item_id": item_id,
            "output_index": self.compaction_output_index.unwrap_or(0),
            "content_index": 0,
            "delta": text,
            "logprobs": []
        }))
    }

    fn close_compaction_item(&mut self) -> Vec<u8> {
        let Some(item_id) = self.compaction_item_id.clone() else {
            return Vec::new();
        };
        let output_index = self.compaction_output_index.unwrap_or(0);
        let text = self.compaction_text.clone();
        let mut item = self
            .output_items
            .iter()
            .find(|item| item.get("id").and_then(Value::as_str) == Some(item_id.as_str()))
            .cloned();
        let Some(mut item) = item.take() else {
            return Vec::new();
        };
        if item.get("status").and_then(Value::as_str) == Some("completed") {
            return Vec::new();
        }
        item["status"] = json!("completed");
        item["content"] = json!([{
            "type": "output_text",
            "text": text,
            "annotations": [],
            "logprobs": []
        }]);
        if let Some(stored) = self
            .output_items
            .iter_mut()
            .find(|stored| stored.get("id").and_then(Value::as_str) == Some(item_id.as_str()))
        {
            *stored = item.clone();
        }
        let mut out = self.emit(json!({
            "type": "response.output_text.done",
            "item_id": item_id,
            "output_index": output_index,
            "content_index": 0,
            "text": text,
            "logprobs": []
        }));
        out.extend(self.emit(json!({
            "type": "response.content_part.done",
            "item_id": self.compaction_item_id.clone().unwrap_or_default(),
            "output_index": output_index,
            "content_index": 0,
            "part": {
                "type": "output_text",
                "text": self.compaction_text,
                "annotations": [],
                "logprobs": []
            }
        })));
        out.extend(self.emit(json!({
            "type": "response.output_item.done",
            "output_index": output_index,
            "item": item
        })));
        out
    }

    fn completed(&mut self) -> Vec<u8> {
        if self.finished || self.failed {
            return Vec::new();
        }
        if self.stop_reason.as_deref() == Some("max_tokens") {
            return self.incomplete();
        }
        self.finished = true;
        let mut out = self.close_open_items();
        out.extend(self.emit(json!({
            "type": "response.completed",
            "response": self.base_response("completed", self.final_output())
        })));
        out.extend(emit_data(Value::String("[DONE]".into())));
        out
    }

    fn incomplete(&mut self) -> Vec<u8> {
        self.finished = true;
        let mut out = self.close_open_items();
        let mut response = self.base_response("incomplete", self.final_output());
        response["incomplete_details"] = json!({ "reason": "max_output_tokens" });
        out.extend(self.emit(json!({
            "type": "response.incomplete",
            "response": response
        })));
        out.extend(emit_data(Value::String("[DONE]".into())));
        out
    }

    fn close_open_items(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(self.close_reasoning());
        if let Some(item_id) = self.text_item_id.clone() {
            let output_index = self.text_output_index.unwrap_or(0);
            out.extend(self.emit(json!({
                "type": "response.output_text.done",
                "item_id": item_id,
                "output_index": output_index,
                "content_index": 0,
                "text": self.text,
                "logprobs": []
            })));
            out.extend(self.emit(json!({
                "type": "response.content_part.done",
                "item_id": item_id,
                "output_index": output_index,
                "content_index": 0,
                "part": {
                    "type": "output_text",
                    "text": self.text,
                    "annotations": [],
                    "logprobs": []
                }
            })));
            out.extend(self.emit(json!({
                "type": "response.output_item.done",
                "output_index": output_index,
                "item": {
                    "type": "message",
                    "id": item_id,
                    "role": "assistant",
                    "status": "completed",
                    "content": [{
                        "type": "output_text",
                        "text": self.text,
                        "annotations": [],
                        "logprobs": []
                    }]
                }
            })));
        }
        for (index, mut item) in self.output_items.clone().into_iter().enumerate() {
            if matches!(
                item.get("status").and_then(Value::as_str),
                Some("completed" | "failed" | "incomplete")
            ) {
                continue;
            }
            if item.get("type").and_then(Value::as_str) == Some("web_search_call") {
                // A client-tool pause or interrupted stream is not a
                // successful web search. Retain the real allocated index
                // and terminal item status in both SSE and final output.
                let hosted = self
                    .hosted_tools
                    .iter()
                    .find(|tool| item["id"] == tool.item_id);
                let output_index = hosted.map_or(index, |tool| tool.output_index);
                item["status"] = json!("incomplete");
                if let Some(hosted) = hosted {
                    item["action"] = hosted.action(Vec::new());
                }
                self.output_items[index] = item.clone();
                out.extend(self.emit(json!({"type":"response.output_item.done",
                    "output_index":output_index,"item":item})));
                continue;
            }
            if item.get("id").and_then(Value::as_str) == self.compaction_item_id.as_deref() {
                out.extend(self.close_compaction_item());
                continue;
            }
            let output_index = if item.get("type").and_then(Value::as_str) == Some("function_call")
            {
                let item_id = item.get("id").and_then(Value::as_str);
                self.tool_item_ids
                    .iter()
                    .position(|id| Some(id.as_str()) == item_id)
                    .map(|tool_index| self.tool_output_index(tool_index))
                    .unwrap_or(index)
            } else {
                self.compaction_output_index.unwrap_or(index)
            };
            if item.get("type").and_then(Value::as_str) != Some("function_call") {
                item["status"] = json!("completed");
                out.extend(self.emit(json!({
                    "type": "response.output_item.done",
                    "output_index": output_index,
                    "item": item
                })));
                continue;
            }
            item["status"] = json!("completed");
            out.extend(self.emit(json!({
                "type": "response.function_call_arguments.done",
                "item_id": item.get("id").cloned().unwrap_or(json!("")),
                "output_index": output_index,
                "arguments": item.get("arguments").cloned().unwrap_or(json!(""))
            })));
            out.extend(self.emit(json!({
                "type": "response.output_item.done",
                "output_index": output_index,
                "item": item
            })));
        }
        out
    }

    fn failed_event(&mut self, message: &str) -> Vec<u8> {
        self.failed = true;
        self.finished = true;
        let code = crate::retry::responses_error_code(self.failed_kind.as_deref(), message);
        let mut response = self.base_response("failed", self.final_output());
        response["error"] = json!({
            "code": code,
            "message": message
        });
        let mut out = self.emit(json!({
            "type": "response.failed",
            "response": response
        }));
        out.extend(emit_data(Value::String("[DONE]".into())));
        out
    }

    fn final_output(&self) -> Value {
        let mut indexed_output = self.reasoning_blocks.clone();
        if let Some(output_index) = self.reasoning_output_index {
            indexed_output.push((output_index, self.reasoning_item("completed")));
        }
        if let Some(item_id) = &self.text_item_id {
            indexed_output.push((
                self.text_output_index.unwrap_or(usize::MAX),
                json!({
                    "type": "message",
                    "id": item_id,
                    "role": "assistant",
                    "status": "completed",
                    "content": [{
                        "type": "output_text",
                        "text": self.text,
                        "annotations": [],
                        "logprobs": []
                    }]
                }),
            ));
        }
        for (fallback_index, mut item) in self.output_items.iter().cloned().enumerate() {
            if item.get("type").and_then(Value::as_str) != Some("web_search_call") {
                item["status"] = json!("completed");
            }
            let item_id = item.get("id").and_then(Value::as_str);
            let output_index = match item.get("type").and_then(Value::as_str) {
                Some("function_call") => self
                    .tool_item_ids
                    .iter()
                    .position(|id| Some(id.as_str()) == item_id)
                    .map(|tool_index| self.tool_output_index(tool_index)),
                Some("web_search_call") => self
                    .hosted_tools
                    .iter()
                    .find(|tool| Some(tool.item_id.as_str()) == item_id)
                    .map(|tool| tool.output_index),
                Some("message") if item_id == self.compaction_item_id.as_deref() => {
                    self.compaction_output_index
                },
                _ => None,
            }
            .unwrap_or(fallback_index);
            indexed_output.push((output_index, item));
        }
        indexed_output.sort_by_key(|(index, _)| *index);
        Value::Array(indexed_output.into_iter().map(|(_, item)| item).collect())
    }

    fn base_response(&self, status: &str, output: Value) -> Value {
        json!({
            "id": self.id,
            "object": "response",
            "created_at": 0,
            "model": self.model,
            "status": status,
            "output": output,
            "usage": self.usage_object()
        })
    }

    fn usage_object(&self) -> Value {
        if let Some(usage) = self.cursor_usage.as_ref() {
            return usage.snapshot().responses_usage();
        }
        // Messages input excludes cache reads and writes; Responses input is
        // their inclusive total. Keep the same accounting for SSE and JSON.
        let input_tokens = self
            .input_tokens
            .saturating_add(self.cached_tokens)
            .saturating_add(self.cache_write_tokens);
        json!({
            "input_tokens": input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": input_tokens.saturating_add(self.output_tokens),
            "input_tokens_details": {
                "cached_tokens": self.cached_tokens,
                "cache_write_tokens": self.cache_write_tokens
            },
            "output_tokens_details": { "reasoning_tokens": 0 }
        })
    }

    fn ingest_usage(&mut self, usage: &Value) {
        if let Some(input) = usage.get("input_tokens").and_then(Value::as_u64) {
            self.input_tokens = input;
        }
        if let Some(output) = usage.get("output_tokens").and_then(Value::as_u64) {
            self.output_tokens = output;
        }
        if let Some(cached) = usage.get("cache_read_input_tokens").and_then(Value::as_u64) {
            self.cached_tokens = cached;
        }
        if let Some(written) = usage
            .get("cache_creation_input_tokens")
            .and_then(Value::as_u64)
        {
            self.cache_write_tokens = written;
        }
    }

    fn allocate_output_index(&mut self) -> usize {
        let index = self.next_output_index;
        self.next_output_index = self.next_output_index.saturating_add(1);
        index
    }

    fn tool_output_index(&self, tool_index: usize) -> usize {
        self.tool_output_indexes
            .get(tool_index)
            .copied()
            .unwrap_or(tool_index)
    }

    fn emit(&mut self, mut value: Value) -> Vec<u8> {
        if let Some(object) = value.as_object_mut() {
            object
                .entry("sequence_number")
                .or_insert_with(|| json!(self.next_seq()));
        }
        emit_data(value)
    }

    fn next_seq(&mut self) -> u64 {
        let sequence = self.sequence;
        self.sequence = self.sequence.saturating_add(1);
        sequence
    }
}

pub fn messages_json_to_responses(value: &Value, id: &str, model: &str) -> Value {
    messages_json_to_responses_with_functions(value, id, model, request::FunctionNames::new())
}

pub fn messages_json_to_responses_with_functions(
    value: &Value,
    id: &str,
    model: &str,
    names: request::FunctionNames,
) -> Value {
    messages_json_to_responses_with_usage(value, id, model, names, None)
}

pub(crate) fn messages_json_to_responses_with_usage(
    value: &Value,
    id: &str,
    model: &str,
    names: request::FunctionNames,
    usage: Option<crate::providers::cursor::usage::CursorUsageHandle>,
) -> Value {
    let mut translator = AnthropicToResponses::new(id.to_string(), model.to_string())
        .with_function_names(names)
        .with_cursor_usage(usage);
    let sse = anthropic_message_to_sse(value, model);
    let mut bytes = translator.push(&sse);
    bytes.extend(translator.finish());
    terminal_response(&bytes).unwrap_or_else(|| {
        let mut translator = AnthropicToResponses::new(id.to_string(), model.to_string());
        let failed = translator.fail("upstream response is not a Messages object");
        terminal_response(&failed).unwrap_or_else(|| {
            json!({
                "id": id,
                "object": "response",
                "created_at": 0,
                "model": model,
                "status": "failed",
                "output": [],
                "usage": {
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "total_tokens": 0,
                    "input_tokens_details": { "cached_tokens": 0 },
                    "output_tokens_details": { "reasoning_tokens": 0 }
                },
                "error": { "code": "server_error", "message": "upstream response is not a Messages object" }
            })
        })
    })
}

fn anthropic_message_to_sse(value: &Value, model: &str) -> Vec<u8> {
    let resolved_model = value.get("model").and_then(Value::as_str).unwrap_or(model);
    let mut events = encode_sse_event(
        Some("message_start"),
        &json!({
            "type": "message_start",
            "message": { "model": resolved_model }
        })
        .to_string(),
    );
    let content = value
        .get("content")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for (index, block) in content.iter().enumerate() {
        match block.get("type").and_then(Value::as_str).unwrap_or("") {
            "text" => {
                let text = block.get("text").and_then(Value::as_str).unwrap_or("");
                events.extend(encode_sse_event(
                    Some("content_block_delta"),
                    &json!({
                        "type": "content_block_delta",
                        "index": index,
                        "delta": { "type": "text_delta", "text": text }
                    })
                    .to_string(),
                ));
            },
            "tool_use" => {
                events.extend(encode_sse_event(
                    Some("content_block_start"),
                    &json!({
                        "type": "content_block_start",
                        "index": index,
                        "content_block": {
                            "type": "tool_use",
                            "id": block.get("id").cloned().unwrap_or(json!("")),
                            "name": block.get("name").cloned().unwrap_or(json!(""))
                        }
                    })
                    .to_string(),
                ));
                let input = block.get("input").cloned().unwrap_or(json!({}));
                let partial = match input {
                    Value::String(raw) => raw,
                    other => other.to_string(),
                };
                events.extend(encode_sse_event(
                    Some("content_block_delta"),
                    &json!({
                        "type": "content_block_delta",
                        "index": index,
                        "delta": { "type": "input_json_delta", "partial_json": partial }
                    })
                    .to_string(),
                ));
            },
            "server_tool_use" => {
                events.extend(encode_sse_event(
                    Some("content_block_start"),
                    &json!({
                        "type": "content_block_start",
                        "index": index,
                        "content_block": {
                            "type": "server_tool_use",
                            "id": block.get("id").cloned().unwrap_or(json!("")),
                            "name": block.get("name").cloned().unwrap_or(json!("web_search"))
                        }
                    })
                    .to_string(),
                ));
                let input = block.get("input").cloned().unwrap_or(json!({}));
                events.extend(encode_sse_event(
                    Some("content_block_delta"),
                    &json!({
                        "type": "content_block_delta",
                        "index": index,
                        "delta": {
                            "type": "input_json_delta",
                            "partial_json": input.to_string()
                        }
                    })
                    .to_string(),
                ));
            },
            "web_search_tool_result" | "web_fetch_tool_result" => {
                events.extend(encode_sse_event(
                    Some("content_block_start"),
                    &json!({
                        "type": "content_block_start",
                        "index": index,
                        "content_block": block
                    })
                    .to_string(),
                ));
            },
            "thinking" => {
                let text = block.get("thinking").and_then(Value::as_str).unwrap_or("");
                events.extend(encode_sse_event(
                    Some("content_block_delta"),
                    &json!({
                        "type": "content_block_delta",
                        "index": index,
                        "delta": { "type": "thinking_delta", "thinking": text }
                    })
                    .to_string(),
                ));
                if let Some(signature) = block.get("signature").and_then(Value::as_str) {
                    events.extend(encode_sse_event(
                        Some("content_block_delta"),
                        &json!({
                            "type":"content_block_delta","index":index,
                            "delta":{"type":"signature_delta","signature":signature}
                        })
                        .to_string(),
                    ));
                }
                events.extend(encode_sse_event(
                    Some("content_block_stop"),
                    &json!({"type":"content_block_stop","index":index}).to_string(),
                ));
            },
            "compaction" => {
                let content = block.get("content").and_then(Value::as_str).unwrap_or("");
                events.extend(encode_sse_event(
                    Some("content_block_start"),
                    &json!({
                        "type": "content_block_start",
                        "index": index,
                        // Keep the initial block empty. The summary is emitted
                        // once through `compaction_delta`; putting it in both
                        // places makes downstream aggregation duplicate it.
                        "content_block": {"type": "compaction", "content": ""}
                    })
                    .to_string(),
                ));
                if !content.is_empty() {
                    events.extend(encode_sse_event(
                        Some("content_block_delta"),
                        &json!({
                            "type": "content_block_delta",
                            "index": index,
                            "delta": {"type": "compaction_delta", "content": content}
                        })
                        .to_string(),
                    ));
                }
                events.extend(encode_sse_event(
                    Some("content_block_stop"),
                    &json!({"type":"content_block_stop","index":index}).to_string(),
                ));
            },
            _ => {},
        }
    }
    events.extend(encode_sse_event(
        Some("message_delta"),
        &json!({
            "type": "message_delta",
            "delta": { "stop_reason": value.get("stop_reason").cloned().unwrap_or(Value::Null) },
            "usage": value.get("usage").cloned().unwrap_or(json!({}))
        })
        .to_string(),
    ));
    events.extend(encode_sse_event(Some("message_stop"), r#"{"type":"message_stop"}"#));
    events
}

fn terminal_response(bytes: &[u8]) -> Option<Value> {
    let text = String::from_utf8_lossy(bytes);
    let mut last = None;
    for block in text.split("\n\n") {
        let Some(data) = block.lines().find_map(|line| line.strip_prefix("data: ")) else {
            continue;
        };
        if data == "[DONE]" {
            continue;
        }
        let Ok(event) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if matches!(
            event.get("type").and_then(Value::as_str),
            Some("response.completed" | "response.incomplete" | "response.failed")
        ) {
            last = event.get("response").cloned();
        }
    }
    last
}

fn emit_data(value: Value) -> Vec<u8> {
    match value {
        Value::String(data) if data == "[DONE]" => encode_sse_event(None, "[DONE]"),
        other => encode_sse_event(None, &other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_lite_conversion_preserves_developer_tools_results_and_default_json() {
        let body = json!({"model":"grok-4.6", "reasoning":{"context":"all_turns","effort":"low"}, "input":[
            {"type":"additional_tools","role":"developer","tools":[
                {"type":"function","name":"read","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}},
                {"type":"web_search"}
            ]},
            {"role":"developer","content":[{"type":"input_text","text":"Keep these rules."}]},
            {"role":"user","content":"Read"},
            {"type":"function_call","call_id":"read_1","name":"read","arguments":"{\"path\":\"fixture\"}"},
            {"type":"function_call_output","call_id":"read_1","output":[{"type":"input_text","text":"image below"},
                {"type":"input_image","image_url":"data:image/png;base64,YQ=="}]}
        ]});
        let request = responses_to_messages(&body).unwrap();
        assert!(!request.stream);
        assert_eq!(
            request.extra["tools"][0]["input_schema"],
            body["input"][0]["tools"][0]["parameters"]
        );
        assert_eq!(request.extra["tools"][2]["type"], "web_fetch_20250910");
        assert_eq!(request.messages.len(), 4);
        assert_eq!(request.messages[0].role, "developer");
        assert_eq!(request.messages[0].content[0]["text"], "Keep these rules.");
        assert_eq!(request.messages[2].content[0]["id"], "read_1");
        assert_eq!(request.messages[2].content[0]["input"]["path"], "fixture");
        assert_eq!(request.messages[3].content[0]["tool_use_id"], "read_1");
        assert_eq!(request.messages[3].content[0]["content"][1]["source"]["data"], "YQ==");
    }

    #[test]
    fn cursor_conversion_rejects_invalid_arguments_and_unknown_history_instead_of_erasing_them() {
        for item in [
            json!({"type":"function_call","call_id":"c1","name":"read","arguments":"{broken"}),
            json!({"type":"unknown_future_item","data":"must not disappear"}),
        ] {
            assert!(responses_to_messages(&json!({"input":[item]})).is_err());
        }
    }

    #[test]
    fn catalog_marks_cursor_as_responses() {
        let model = catalog_model("cursor-grok-4.6-xhigh-fast", "cursor");
        assert_eq!(
            model["api_backend"], "responses",
            "grok-build official wire is /v1/responses, not Anthropic Messages"
        );
        let fable = catalog_model("claude-fable-5[1m]", "cursor");
        assert_eq!(fable["api_backend"], "responses");
        for id in ["cursor-grok-4.6-high", "claude-fable-5-1-high[1m]", "gpt-6-astra"] {
            let model = catalog_model(id, "cursor");
            assert_eq!(model["supports_backend_search"], true);
            assert_eq!(model["supports_tool_use"], true);
            let request = responses_to_messages(&json!({
                "model": id,
                "input": "search",
                "tools": [{"type": "web_search"}]
            }))
            .unwrap();
            assert_eq!(
                crate::providers::cursor::request::cursor_request_context(&request)
                    .web_search_enabled,
                Some(true)
            );
        }
        assert_eq!(catalog_model("grok-4.5", "grok")["supports_backend_search"], false);
        assert_eq!(catalog_model("unknown", "configured")["supports_backend_search"], false);
    }

    #[test]
    fn catalog_marks_grok_as_responses() {
        let model = catalog_model("grok-4.6", "grok");
        assert_eq!(model["api_backend"], "responses");
        assert_eq!(model["context_window"], 500_000);
        assert_eq!(model["model"], "grok-4.6");
        assert_eq!(model["supports_reasoning_effort"], true);
        assert_eq!(model["supports_backend_search"], true);
        assert!(
            model["reasoning_efforts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["value"] == "low")
        );
    }

    #[test]
    fn responses_usage_includes_cache_reads_and_writes_in_stream_and_json() {
        for (input, cached, written, output) in
            [(4, 26_201, 336, 20), (14_872, 512, 0, 47), (16, 0, 0, 39), (0, 0, 2_000, 1)]
        {
            let message = json!({
                "model": "claude-fixture",
                "content": [{"type":"text", "text":"complete answer"}],
                "stop_reason": "end_turn",
                "usage": {
                    "input_tokens":input, "output_tokens":output,
                    "cache_read_input_tokens":cached,
                    "cache_creation_input_tokens":written
                }
            });
            let response = messages_json_to_responses(&message, "resp_cache", "claude-fixture");
            let expected = json!({
                "input_tokens": input + cached + written,
                "output_tokens": output,
                "total_tokens": input + cached + written + output,
                "input_tokens_details": {"cached_tokens":cached,"cache_write_tokens":written},
                "output_tokens_details": {"reasoning_tokens":0}
            });
            assert_eq!(response["status"], "completed");
            assert_eq!(response["usage"], expected);

            // Start carries input/cache counters; later output-only updates
            // and nullable heartbeats must not discard or double-count them.
            let mut translator =
                AnthropicToResponses::new("resp_cache".into(), "claude-fixture".into());
            let mut bytes = translator.push(&encode_sse_event(
                None,
                &json!({
                    "type":"message_start", "message":{"usage":message["usage"]}
                })
                .to_string(),
            ));
            for usage in [
                json!({"output_tokens":output}),
                json!({"input_tokens":null,"cache_read_input_tokens":null,"cache_creation_input_tokens":null}),
            ] {
                bytes.extend(
                    translator.push(&encode_sse_event(
                        None,
                        &json!({
                            "type":"message_delta", "usage":usage
                        })
                        .to_string(),
                    )),
                );
            }
            bytes.extend(translator.push(&encode_sse_event(None, r#"{"type":"message_stop"}"#)));
            bytes.extend(translator.finish());
            assert_eq!(terminal_response(&bytes).unwrap()["usage"], expected);
        }
    }

    #[test]
    fn responses_to_messages_maps_function_round_trip() {
        let body = json!({
            "model": "claude-fable-5[1m]",
            "instructions": "rules",
            "input": [
                {"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]},
                {"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":1}"},
                {"type":"function_call_output","call_id":"call_1","output":"ok"}
            ],
            "tools": [{"type":"function","name":"lookup","parameters":{"type":"object"}}],
            "reasoning": {"effort": "high"},
            "stream": true
        });
        let request = responses_to_messages(&body).unwrap();
        assert_eq!(request.model.as_deref(), Some("claude-fable-5[1m]"));
        assert_eq!(request.messages.len(), 3);
        assert_eq!(request.extra["output_config"]["effort"], "high");
        assert_eq!(request.extra["tools"][0]["name"], "lookup");
    }

    #[test]
    fn responses_to_messages_maps_hosted_web_tools_and_history() {
        let body = json!({
            "model": "claude-fable-5-1",
            "input": [
                {"type":"web_search_call","id":"ws_search","status":"completed","action":{
                    "type":"search","query":"rust async","sources":[]
                }},
                {"type":"web_search_call","id":"ws_fetch","status":"completed","action":{
                    "type":"open_page","url":"https://example.com/doc"
                }}
            ],
            "tools": [{"type":"web_search"}, {"type":"web_fetch"}]
        });
        let request = responses_to_messages(&body).unwrap();
        assert_eq!(request.extra["tools"][0]["type"], "web_search_20250305");
        assert_eq!(request.extra["tools"][1]["type"], "web_fetch_20250910");
        for (message, item) in request
            .messages
            .iter()
            .zip(body["input"].as_array().unwrap())
        {
            assert_eq!(message.content[0]["type"], "text");
            assert!(
                message.content[0]["text"]
                    .as_str()
                    .unwrap()
                    .contains(&item.to_string())
            );
            assert_eq!(message.content.as_array().unwrap().len(), 1);
        }
    }

    #[test]
    fn messages_to_responses_exposes_hosted_search_and_fetch_as_web_calls() {
        let response = messages_json_to_responses(
            &json!({
                "model":"claude-fable-5-1",
                "content":[
                    {"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"rust async"}},
                    {"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":[]},
                    {"type":"server_tool_use","id":"srvtoolu_fetch","name":"web_fetch","input":{"url":"https://example.com/doc"}},
                    {"type":"web_fetch_tool_result","tool_use_id":"srvtoolu_fetch","content":{
                        "type":"web_fetch_result","url":"https://example.com/doc","content":{
                            "type":"document","source":{"type":"text","media_type":"text/plain","data":"body"}
                        }
                    }},
                    {"type":"text","text":"done"}
                ],
                "stop_reason":"end_turn",
                "usage":{"input_tokens":4,"output_tokens":2}
            }),
            "resp_web",
            "claude-fable-5-1",
        );
        let calls = response["output"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "web_search_call")
            .collect::<Vec<_>>();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0]["status"], "completed");
        assert_eq!(calls[0]["action"]["type"], "search");
        assert_eq!(calls[0]["action"]["query"], "rust async");
        assert_eq!(calls[1]["action"]["type"], "open_page");
        assert_eq!(calls[1]["action"]["url"], "https://example.com/doc");
        assert_eq!(response["output"][0]["type"], "web_search_call");
        assert_eq!(response["output"][1]["type"], "web_search_call");
        assert_eq!(response["output"][2]["type"], "message");
    }

    #[test]
    fn streamed_messages_expose_standard_web_search_call_lifecycle() {
        let mut translator = AnthropicToResponses::new(
            "resp_stream_web".to_string(),
            "claude-fable-5-1".to_string(),
        );
        let anthropic = anthropic_message_to_sse(
            &json!({
                "model":"claude-fable-5-1",
                "content":[
                    {"type":"server_tool_use","id":"srvtoolu_fetch","name":"web_fetch","input":{"url":"https://example.com/doc"}},
                    {"type":"web_fetch_tool_result","tool_use_id":"srvtoolu_fetch","content":{
                        "type":"web_fetch_result","url":"https://example.com/doc","content":{
                            "type":"document","source":{"type":"text","media_type":"text/plain","data":"body"}
                        }
                    }},
                    {"type":"text","text":"done"}
                ],
                "stop_reason":"end_turn",
                "usage":{"input_tokens":4,"output_tokens":2}
            }),
            "claude-fable-5-1",
        );
        let mut bytes = translator.push(&anthropic);
        bytes.extend(translator.finish());
        let rendered = String::from_utf8(bytes).unwrap();
        assert!(rendered.contains("\"type\":\"response.web_search_call.in_progress\""));
        assert!(rendered.contains("\"type\":\"response.web_search_call.searching\""));
        assert!(rendered.contains("\"type\":\"response.web_search_call.completed\""));
        assert!(rendered.contains("\"type\":\"open_page\""));
        assert!(rendered.contains("https://example.com/doc"));
    }

    #[test]
    fn web_tool_failures_and_pauses_are_not_completed_searches() {
        for (result, status) in [
            (
                Some(json!({"type":"web_search_tool_result_error","error_code":"unavailable"})),
                "failed",
            ),
            (None, "incomplete"),
        ] {
            let mut content = vec![
                json!({"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"weather"}}),
            ];
            if let Some(result) = result {
                content.push(json!({"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":result}));
            }
            let input = json!({"content":content,"stop_reason":"tool_use","usage":{"input_tokens":1,"output_tokens":1}});
            let mut translator = AnthropicToResponses::new("resp_test".into(), "fable".into());
            let bytes = translator.push(&anthropic_message_to_sse(&input, "fable"));
            let rendered = String::from_utf8(bytes).unwrap();
            assert!(!rendered.contains("response.web_search_call.completed"));
            let response = messages_json_to_responses(&input, "resp_test", "fable");
            assert_eq!(response["output"][0]["status"], status);
            assert_eq!(response["output"][0]["action"]["type"], "search");
            assert_eq!(response["output"][0]["action"]["query"], "weather");
        }
    }

    #[test]
    fn responses_custom_web_search_function_remains_client_owned() {
        let request = responses_to_messages(&json!({"input":"search","tools":[
            {"type":"function","name":"WebSearch","parameters":{"type":"object","required":["query"]}}
        ]})).unwrap();
        assert!(request.extra["tools"][0].get("type").is_none());
        assert_eq!(request.extra["tools"][0]["name"], "WebSearch");
        assert_eq!(
            crate::providers::cursor::request::cursor_request_context(&request).web_search_enabled,
            Some(false)
        );
        let hosted = responses_to_messages(&json!({"input":"search","tools":[{"type":"web_search"}], "tool_choice":{"type":"web_search"}})).unwrap();
        let context = crate::providers::cursor::request::cursor_request_context(&hosted);
        assert_eq!(context.web_search_enabled, Some(true));
        assert_eq!(context.web_fetch_enabled, Some(true));
        assert!(
            crate::providers::cursor::tool_bridge::advertised_tool_names(&hosted)
                .unwrap()
                .is_empty()
        );
        assert_eq!(hosted.extra["tool_choice"], json!({"type":"tool","name":"web_search"}));
    }

    #[test]
    fn cursor_web_alignment_preserves_grok_responses_tools() {
        let mut body = json!({"model":"grok-4.6","input":"search","tools":[{"type":"web_search"}]});
        let request = responses_to_messages(&body).unwrap();
        assert_eq!(request.extra["tools"].as_array().unwrap().len(), 2);
        // OAuth uses the shared normalization and raw Responses path, not a
        // Responses -> Cursor Messages -> Grok round trip.
        assert!(!request::normalize_request(&mut body).unwrap());
        assert_eq!(body["tools"], json!([{"type":"web_search"}]));
    }

    #[test]
    fn responses_to_messages_preserves_compaction_control_and_summary() {
        let body = json!({
            "model": "claude-fable-5[1m]",
            "context_management": {"edits": [{"type": "compact_20260112"}]},
            "input": [
                {"type":"message","role":"assistant","content":[
                    {"type":"compaction","content":"summary"}
                ]}
            ]
        });
        let request = responses_to_messages(&body).unwrap();
        assert_eq!(request.extra["context_management"]["edits"][0]["type"], "compact_20260112");
        assert_eq!(request.messages[0].role, "assistant");
        assert_eq!(request.messages[0].content[0]["type"], "compaction");
        assert_eq!(request.messages[0].content[0]["content"], "summary");
    }

    #[test]
    fn messages_to_responses_preserves_compaction_output_block() {
        let response = messages_json_to_responses(
            &json!({
                "model":"claude-fable-5[1m]",
                "content":[{"type":"compaction","content":"summary"}],
                "stop_reason":"end_turn",
                "usage":{"input_tokens":4,"output_tokens":2}
            }),
            "resp_compact",
            "claude-fable-5[1m]",
        );
        assert_eq!(response["status"], "completed");
        assert_eq!(response["output"][0]["type"], "message");
        assert_eq!(response["output"][0]["role"], "assistant");
        assert_eq!(response["output"][0]["content"][0]["type"], "output_text");
        assert_eq!(response["output"][0]["content"][0]["text"], "summary");
        assert!(response["output"][0].get("encrypted_content").is_none());
    }

    #[test]
    fn anthropic_to_responses_compaction_uses_standard_output_text_lifecycle() {
        let mut translator =
            AnthropicToResponses::new("resp_compact_stream".into(), "claude-fable-5".into());
        let input = encode_sse_event(
            Some("message_start"),
            r#"{"type":"message_start","message":{"model":"claude-fable-5"}}"#,
        );
        let mut bytes = translator.push(&input);
        bytes.extend(translator.push(&encode_sse_event(
            Some("content_block_start"),
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"compaction","content":""}}"#,
        )));
        bytes.extend(translator.push(&encode_sse_event(
            Some("content_block_delta"),
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"compaction_delta","content":"summary"}}"#,
        )));
        bytes.extend(translator.push(&encode_sse_event(
            Some("content_block_stop"),
            r#"{"type":"content_block_stop","index":0}"#,
        )));
        bytes.extend(
            translator.push(&encode_sse_event(Some("message_stop"), r#"{"type":"message_stop"}"#)),
        );
        let events = parse_sse_events(&bytes);
        let types: Vec<String> = events
            .iter()
            .filter_map(|event| {
                serde_json::from_str::<Value>(&event.data)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("type")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
            })
            .collect();
        assert_eq!(types, vec![
            "response.created".to_string(),
            "response.in_progress".to_string(),
            "response.output_item.added".to_string(),
            "response.content_part.added".to_string(),
            "response.output_text.delta".to_string(),
            "response.output_text.done".to_string(),
            "response.content_part.done".to_string(),
            "response.output_item.done".to_string(),
            "response.completed".to_string()
        ]);
        assert!(
            !bytes
                .windows("response.compaction.".len())
                .any(|window| window == b"response.compaction."),
            "Grok's Responses schema has no compaction stream events: {:?}",
            String::from_utf8_lossy(&bytes)
        );
        let completed = events
            .iter()
            .find_map(|event| {
                serde_json::from_str::<Value>(&event.data)
                    .ok()
                    .filter(|value| {
                        value.get("type").and_then(Value::as_str) == Some("response.completed")
                    })
            })
            .expect("response.completed event");
        assert_eq!(completed["response"]["output"][0]["content"][0]["text"], "summary");
    }

    #[test]
    fn anthropic_to_responses_finish_emits_completed_once() {
        let mut translator =
            AnthropicToResponses::new("resp_1".into(), "claude-fable-5[1m]".into());
        let first = translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"claude-fable-5[1m]"}}

event: content_block_delta
data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"hi"}}

event: message_stop
data: {"type":"message_stop"}

"#,
        );
        let first_text = String::from_utf8(first).unwrap();
        assert!(first_text.contains("response.created"));
        assert!(first_text.contains("response.output_text.delta"));
        assert_eq!(first_text.matches("response.completed").count(), 1);
        let rest = translator.finish();
        assert!(
            !String::from_utf8(rest)
                .unwrap()
                .contains("response.completed")
        );
    }

    #[test]
    fn anthropic_to_responses_finish_completes_when_text_arrived_without_stop() {
        let mut translator =
            AnthropicToResponses::new("resp_idle".into(), "cursor-grok-4.5-high-fast".into());
        translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: content_block_delta
data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"tools restored"}}

"#,
        );
        let rest = String::from_utf8(translator.finish()).unwrap();
        assert!(
            rest.contains("response.completed"),
            "text-only Anthropic cutoff must complete so grok-build does not retry: {rest}"
        );
        assert!(
            !rest.contains("server_error"),
            "a delivered text turn must not become response.failed: {rest}"
        );
    }

    #[test]
    fn anthropic_to_responses_rate_limit_is_not_server_error() {
        let mut translator =
            AnthropicToResponses::new("resp_429".into(), "cursor-grok-4.5-high-fast".into());
        let bytes = translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: error
data: {"type":"error","error":{"type":"rate_limit_error","message":"Connect error 429: ERROR_RATE_LIMITED: You have an unpaid invoice - pay your invoice. [resource_exhausted]"}}

"#,
        );
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("unpaid invoice"), "billing text must reach grok-build: {text}");
        assert!(
            !text.contains("\"code\":\"server_error\"")
                && !text.contains("\"code\": \"server_error\""),
            "rate_limit_error must not become Responses server_error (HTTP 500): {text}"
        );
        assert!(
            translator.http_error_status() == Some(429),
            "pre-output Cursor 429 must surface as HTTP 429, not 500: {:?}",
            translator.http_error_status()
        );
    }

    #[test]
    fn anthropic_to_responses_geo_block_is_not_server_error() {
        let mut translator =
            AnthropicToResponses::new("resp_geo".into(), "cursor-grok-4.5-high-fast".into());
        let bytes = translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: error
data: {"type":"error","error":{"type":"api_error","message":"Connect error 502: This model is not available in your country or region [internal]"}}

"#,
        );
        let text = String::from_utf8(bytes).unwrap();
        assert!(text.contains("country or region"), "geo text must reach grok-build: {text}");
        assert!(
            !text.contains("\"code\":\"server_error\"")
                && !text.contains("\"code\": \"server_error\""),
            "geo blocks must not become Responses server_error (HTTP 500): {text}"
        );
        assert_eq!(
            translator.http_error_status(),
            Some(403),
            "pre-output geo 502 must surface as HTTP 403, not 500"
        );
    }

    #[test]
    fn anthropic_to_responses_ambiguous_live_open_is_http_409() {
        let mut translator =
            AnthropicToResponses::new("resp_open".into(), "cursor-grok-4.5-high-fast".into());
        translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: error
data: {"type":"error","error":{"type":"api_error","message":"Cursor error 504: Cursor live open timed out after 20s"}}

"#,
        );
        assert_eq!(
            translator.http_error_status(),
            Some(409),
            "pre-output live-open timeout must be JSON 409, not streamed 500: {:?}",
            translator.http_error_status()
        );
    }

    #[test]
    fn anthropic_to_responses_ambiguous_live_completion_is_http_409() {
        let mut translator =
            AnthropicToResponses::new("resp_stall".into(), "cursor-grok-4.6-xhigh-fast".into());
        translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.6-xhigh-fast"}}

event: error
data: {"type":"error","error":{"type":"api_error","message":"Cursor stream produced no useful progress; upstream transport remained live, so completion is ambiguous"}}

"#,
        );
        assert_eq!(
            translator.http_error_status(),
            Some(409),
            "pre-output ambiguous completion must be JSON 409 on its first response"
        );
    }

    #[test]
    fn anthropic_to_responses_finish_fails_when_started_with_no_output() {
        let mut translator =
            AnthropicToResponses::new("resp_empty".into(), "cursor-grok-4.5-high-fast".into());
        translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

"#,
        );
        let rest = String::from_utf8(translator.finish()).unwrap();
        assert!(
            rest.contains("upstream stream ended without completion"),
            "empty cutoff must still fail closed: {rest}"
        );
    }

    #[test]
    fn anthropic_to_responses_reasoning_only_eof_emits_terminal_event() {
        let mut translator =
            AnthropicToResponses::new("resp_reasoning".into(), "cursor-grok-4.5-high-fast".into());
        translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.5-high-fast"}}

event: content_block_delta
data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"working"}}

"#,
        );
        let rest = String::from_utf8(translator.finish()).unwrap();
        assert!(
            rest.contains("\"type\":\"response.completed\""),
            "reasoning must not end as bare EOF: {rest}"
        );
        assert!(rest.contains("data: [DONE]"), "{rest}");
        assert!(!rest.contains("\"type\":\"response.failed\""), "{rest}");
    }

    #[test]
    fn reasoning_and_web_search_keep_allocated_indexes_and_item_lifecycles() {
        let message = json!({
            "content": [
                {"type":"text","text":"Checking."},
                {"type":"thinking","thinking":"checking sources"},
                {"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"Rust docs"}},
                {"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":[]}
            ],
            "stop_reason":"end_turn"
        });
        let mut translator =
            AnthropicToResponses::new("resp_indexes".into(), "claude-fable-5-1".into());
        let bytes = translator.push(&anthropic_message_to_sse(&message, "claude-fable-5-1"));
        let events: Vec<Value> = parse_sse_events(&bytes)
            .iter()
            .filter_map(|event| serde_json::from_str(&event.data).ok())
            .collect();
        assert_eq!(events[0]["type"], "response.created");
        assert_eq!(events[1]["type"], "response.in_progress");
        let mut added = std::collections::HashMap::new();
        let mut done = std::collections::HashSet::new();
        for event in &events {
            if event["type"] == "response.output_item.added" {
                let id = event["item"]["id"].as_str().unwrap();
                assert!(
                    added
                        .insert(id, event["output_index"].as_u64().unwrap())
                        .is_none()
                );
            }
            if let Some(id) = event.get("item_id").and_then(Value::as_str) {
                assert_eq!(added.get(id).copied(), event["output_index"].as_u64());
            }
            if event["type"] == "response.output_item.done" {
                let id = event["item"]["id"].as_str().unwrap();
                assert_eq!(added.get(id).copied(), event["output_index"].as_u64());
                assert!(done.insert(id));
            }
        }
        let response = terminal_response(&bytes).unwrap();
        let output = response["output"].as_array().unwrap();
        assert_eq!(output.len(), 3);
        for (index, item) in output.iter().enumerate() {
            let id = item["id"].as_str().unwrap();
            assert_eq!(added[id], index as u64);
            assert!(done.contains(id));
        }
        assert_eq!(output[1]["type"], "reasoning");
        assert_eq!(output[1]["content"][0]["type"], "reasoning_text");
        assert_eq!(output[1]["content"][0]["text"], "checking sources");
        assert_eq!(output[1]["summary"], json!([]));
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "response.reasoning_text.done")
        );
        assert_eq!(reasoning_text(&output[1]), "checking sources");
    }

    #[test]
    fn ping_before_message_start_does_not_duplicate_response_creation() {
        let mut translator =
            AnthropicToResponses::new("resp_ping_first".into(), "claude-fable-5-1".into());
        let mut bytes = translator.push(&encode_sse_event(Some("ping"), r#"{"type":"ping"}"#));
        bytes.extend(translator.push(&encode_sse_event(Some("message_start"),
            r#"{"type":"message_start","message":{"model":"claude-fable-5-1","usage":{"input_tokens":4}}}"#)));
        let text = String::from_utf8(bytes).unwrap();
        assert_eq!(text.matches("response.created").count(), 1);
        assert_eq!(text.matches("response.in_progress").count(), 1);
        assert_eq!(translator.input_tokens, 4);
    }

    #[test]
    fn anthropic_ping_emits_responses_in_progress() {
        let mut translator =
            AnthropicToResponses::new("resp_ping".into(), "cursor-grok-4.6".into());
        let started = translator.push(
            br#"event: message_start
data: {"type":"message_start","message":{"model":"cursor-grok-4.6"}}

"#,
        );
        assert!(
            String::from_utf8(started)
                .unwrap()
                .contains("response.created")
        );
        let ping = translator.push(
            br#"event: ping
data: {"type":"ping"}

"#,
        );
        let ping_text = String::from_utf8(ping).unwrap();
        assert!(
            ping_text.contains("response.in_progress"),
            "Anthropic ping must become Responses bytes, got {ping_text:?}"
        );
        assert!(
            !ping_text.contains("response.completed"),
            "a keepalive must not complete the Responses stream"
        );
    }
}
