use std::collections::HashSet;

use serde::Serialize;
use serde_json::Value;

use crate::anthropic::schema::{Message, MessagesRequest};

#[derive(Debug, Clone, Serialize)]
pub struct GrokResponsesRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_cache_key: Option<String>,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    pub input: Vec<GrokInputItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<GrokTool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<GrokToolChoice>,
    pub store: bool,
    pub stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tool_calls: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<GrokReasoning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parallel_tool_calls: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_tool_calls: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GrokReasoning {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    // Explicit null disables summaries, matching Grok Build ReasoningSummary::None.
    pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type")]
pub enum GrokInputItem {
    #[serde(rename = "reasoning")]
    Reasoning {
        #[serde(flatten)]
        fields: serde_json::Map<String, Value>,
    },
    #[serde(rename = "message")]
    Message { role: String, content: Vec<GrokContentPart> },
    #[serde(rename = "function_call")]
    FunctionCall { call_id: String, name: String, arguments: String },
    #[serde(rename = "function_call_output")]
    FunctionCallOutput { call_id: String, output: GrokToolOutput },
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum GrokToolOutput {
    Text(String),
    Content(Vec<GrokContentPart>),
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GrokContentPart {
    InputText { text: String },
    OutputText { text: String },
    InputImage { image_url: String, detail: &'static str },
}

impl GrokContentPart {
    fn input_image(image_url: String) -> Self {
        Self::InputImage {
            image_url,
            detail: "auto",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct GrokTool {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filters: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_x_handles: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub excluded_x_handles: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strict: Option<bool>,
}

impl GrokTool {
    fn hosted(kind: &str) -> Self {
        Self {
            kind: kind.into(),
            name: None,
            description: None,
            parameters: None,
            filters: None,
            allowed_x_handles: None,
            excluded_x_handles: None,
            from_date: None,
            to_date: None,
            strict: None,
        }
    }

    fn function(name: &str, description: Option<String>, parameters: Value) -> Self {
        Self {
            kind: "function".into(),
            name: Some(name.into()),
            description,
            parameters: Some(parameters),
            filters: None,
            allowed_x_handles: None,
            excluded_x_handles: None,
            from_date: None,
            to_date: None,
            strict: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum GrokToolChoice {
    Auto(String),
    Required(String),
    None(String),
    Function { r#type: String, name: String },
}

pub fn translate_request(
    req: &MessagesRequest,
    model: String,
) -> anyhow::Result<GrokResponsesRequest> {
    reject_unknown_top_level(req)?;
    super::capabilities::controls(req)?;
    let instructions = parse_system(req.extra.get("system"))?;
    let declared = req
        .extra
        .get("tools")
        .map(|tools| {
            tools
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("tools must be an array"))
        })
        .transpose()?;
    let catalog = llm_access_support::tool_additions::resolve(
        declared.map(Vec::as_slice).unwrap_or_default(),
        req.messages.iter().map(|m| (m.role.as_str(), &m.content)),
        |tool| tool["name"].as_str().unwrap_or_default(),
    )?;
    let mut loaded = catalog.loaded;
    super::capabilities::load_referenced_tools(req, &catalog.tools, &mut loaded)?;
    let mut tools = if declared.is_none() && catalog.tools.is_empty() {
        None
    } else {
        Some(parse_tools(&catalog.tools, &loaded)?)
    };
    let mut tool_choice = parse_tool_choice(req.extra.get("tool_choice"), tools.as_ref())?;
    if tools.as_ref().is_none_or(Vec::is_empty)
        && matches!(tool_choice, Some(GrokToolChoice::Auto(_) | GrokToolChoice::None(_)))
    {
        // Grok rejects even a no-op choice when there is no tool catalog.
        tool_choice = None;
    }
    if req
        .extra
        .get("tool_choice")
        .is_some_and(|choice| choice["type"] == "tool" && choice["name"] == "web_search")
        && let Some(tools) = tools.as_mut()
        && tools.iter().any(|tool| tool.kind == "web_search")
    {
        // The OAuth CLI endpoint accepts `required`, but rejects a hosted
        // {type:web_search} tool_choice (422). An explicitly forced server
        // tool is represented by its sole definition plus `required`.
        tools.retain(|tool| tool.kind == "web_search");
    }
    // Web search is the sole supported Messages server tool here. Its
    // per-turn cap therefore maps to Responses' built-in-tool cap without
    // restricting client function calls or guessing intent from user text.
    let max_tool_calls = req
        .extra
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|tool| is_hosted_web_search(tool))
        .and_then(|tool| tool.get("max_uses").and_then(Value::as_u64))
        .map(|limit| {
            u32::try_from(limit).map_err(|_| anyhow::anyhow!("web_search max_uses exceeds u32"))
        })
        .transpose()?;
    let mut call_ids = HashSet::new();
    let mut input = Vec::new();
    for message in &req.messages {
        parse_message(message, &mut input, &mut call_ids)?;
    }
    let reasoning = super::capabilities::reasoning(req, &model)?;
    Ok(GrokResponsesRequest {
        prompt_cache_key: req
            .extra
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .filter(|key| !key.trim().is_empty())
            .map(str::to_owned),
        model,
        instructions,
        input,
        tools,
        tool_choice,
        store: false,
        stream: true,
        max_output_tokens: req.max_tokens,
        max_tool_calls,
        reasoning,
        temperature: sampling_number(req.extra.get("temperature"), "temperature", 2.0)?,
        top_p: sampling_number(req.extra.get("top_p"), "top_p", 1.0)?,
        text: structured_output(req.extra.get("output_config"))?,
        parallel_tool_calls: req
            .extra
            .get("tool_choice")
            .and_then(|choice| choice.get("disable_parallel_tool_use"))
            .map(|value| {
                value
                    .as_bool()
                    .map(|disabled| !disabled)
                    .ok_or_else(|| anyhow::anyhow!("disable_parallel_tool_use must be boolean"))
            })
            .transpose()?,
        stream_tool_calls: req
            .extra
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| {
                tools
                    .iter()
                    .any(|tool| tool["eager_input_streaming"] == true)
            })
            .then_some(true),
    })
}

fn sampling_number(value: Option<&Value>, name: &str, max: f64) -> anyhow::Result<Option<f64>> {
    value
        .filter(|value| !value.is_null())
        .map(|value| {
            value
                .as_f64()
                .filter(|number| (0.0..=max).contains(number))
                .ok_or_else(|| anyhow::anyhow!("{name} must be a number between 0 and {max}"))
        })
        .transpose()
}

fn structured_output(config: Option<&Value>) -> anyhow::Result<Option<Value>> {
    let Some(format) = config
        .and_then(|config| config.get("format"))
        .filter(|value| !value.is_null())
    else {
        return Ok(None);
    };
    if format["type"] != "json_schema" || !format["schema"].is_object() {
        anyhow::bail!("Grok output_config.format requires a json_schema object");
    }
    let mut schema = format["schema"].clone();
    super::schema::normalize_patterns(&mut schema);
    Ok(Some(serde_json::json!({"format": {
        "type": "json_schema", "name": "structured_output", "strict": true,
        "schema": schema
    }})))
}

/// Translate Anthropic's context-management edits into the headers consumed
/// by grok-build. The Grok Responses body has no equivalent field, while the
/// official client communicates the compaction trigger and remaining budget
/// as request headers.
pub fn grok_compaction_headers(req: &MessagesRequest) -> Vec<(String, String)> {
    grok_compaction_headers_from_value(req.extra.get("context_management"))
}

/// Apply the selected Grok model's effort range to both API transports.
/// https://docs.x.ai/developers/model-capabilities/text/reasoning
pub fn normalized_reasoning_effort<'a>(model: &str, effort: &'a str) -> &'a str {
    match effort {
        "none" | "fast" | "minimal" => "low",
        "max" | "ultra" if matches!(model, "grok-4.6" | "grok-4.7") => "xhigh",
        "max" | "ultra" => "high",
        "xhigh" if model == "grok-4.5" => "high",
        _ => effort,
    }
}

/// Normalize only effort, retaining summary and other reasoning controls.
pub fn normalize_responses_reasoning(body: &mut Value, model: &str) -> bool {
    let Some(effort) = body.pointer("/reasoning/effort").and_then(Value::as_str) else {
        return false;
    };
    let normalized = normalized_reasoning_effort(model, effort);
    if normalized == effort {
        return false;
    }
    body["reasoning"]["effort"] = Value::String(normalized.to_string());
    true
}

/// xAI's root-object check cannot resolve unions of local schema references.
/// Put the union constraints in an allOf conjunct, keeping the object root,
/// definitions, and every constraint intact. No properties are flattened or
/// discarded, and the tool's argument wire format remains unchanged.
fn normalize_function_schema(schema: &mut Value) -> anyhow::Result<bool> {
    let changed = super::schema::normalize_patterns(schema);
    if schema["type"] != "object"
        || (schema.get("anyOf").is_none() && schema.get("oneOf").is_none())
    {
        return Ok(changed);
    }
    fn references_union(value: &Value) -> bool {
        match value {
            Value::Object(object) => {
                object
                    .get("$ref")
                    .and_then(Value::as_str)
                    .is_some_and(|reference| {
                        reference.starts_with("#/anyOf")
                            || reference.starts_with("#/oneOf")
                            || (reference.starts_with('#') && reference.contains('%'))
                    })
                    || object.values().any(references_union)
            },
            Value::Array(values) => values.iter().any(references_union),
            _ => false,
        }
    }
    if references_union(schema) {
        anyhow::bail!("Grok cannot represent a root union referenced by JSON pointer; use $defs");
    }
    let object = schema.as_object_mut().expect("object schema");
    if object.get("allOf").is_some_and(|value| !value.is_array()) {
        anyhow::bail!("tool schema allOf must be an array");
    }
    for keyword in ["anyOf", "oneOf"] {
        if let Some(branches) = object.remove(keyword) {
            let conjunction = object
                .entry("allOf")
                .or_insert_with(|| serde_json::json!([]));
            conjunction
                .as_array_mut()
                .expect("allOf array")
                .push(serde_json::json!({keyword:branches}));
        }
    }
    Ok(true)
}

pub fn normalize_responses_function_schemas(body: &mut Value) -> anyhow::Result<bool> {
    let mut changed = false;
    if body.pointer("/text/format/type").and_then(Value::as_str) == Some("json_schema")
        && let Some(schema) = body.pointer_mut("/text/format/schema")
    {
        changed |= super::schema::normalize_patterns(schema);
    }
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            if tool["type"] == "function"
                && let Some(parameters) = tool.get_mut("parameters")
            {
                changed |= normalize_function_schema(parameters)?;
            }
        }
    }
    Ok(changed)
}

/// Map OpenAI's live text/image search options onto native xAI capabilities.
/// This gateway maps Responses API cached search to live search by operator policy.
/// The caller records that capability change in per-request Usage diagnostics.
pub fn normalize_responses_web_search(body: &mut Value) -> anyhow::Result<bool> {
    let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) else {
        return Ok(false);
    };
    let mut changed = false;
    for tool in tools {
        if !matches!(tool["type"].as_str(), Some("web_search" | "web_search_preview")) {
            continue;
        }
        if tool["type"] == "web_search_preview" {
            tool["type"] = Value::String("web_search".into());
            changed = true;
        }
        let object = tool.as_object_mut().expect("hosted tool");
        if let Some(access) = object.remove("external_web_access") {
            if !access.is_boolean() && !access.is_null() {
                anyhow::bail!("web_search external_web_access must be a boolean");
            }
            changed = true;
        }
        if let Some(types) = object.remove("search_content_types") {
            let types = types
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("search_content_types must be an array"))?;
            if !types.iter().any(|value| value == "text")
                || types
                    .iter()
                    .any(|value| value != "text" && value != "image")
            {
                anyhow::bail!("Grok supports text search with optional image results");
            }
            let images = types.iter().any(|value| value == "image");
            if object
                .get("enable_image_search")
                .is_some_and(|enabled| enabled != images)
            {
                anyhow::bail!("conflicting web_search image options");
            }
            object.insert("enable_image_search".into(), Value::Bool(images));
            changed = true;
        }
    }
    Ok(changed)
}

/// The OAuth CLI Responses endpoint rejects OpenAI's forced hosted-tool
/// choice. Express that same selection using its supported `required` form,
/// preserving the selected tool's filters and every unrelated body field.
/// Ordinary Responses requests continue through the native passthrough path.
pub fn normalize_responses_tool_choice(body: &mut Value) -> anyhow::Result<bool> {
    if body
        .get("tools")
        .is_none_or(|tools| tools.is_null() || tools.as_array().is_some_and(Vec::is_empty))
        && matches!(body.get("tool_choice").and_then(Value::as_str), Some("auto" | "none"))
    {
        body.as_object_mut().unwrap().remove("tool_choice");
        return Ok(true);
    }
    if body.pointer("/tool_choice/type").and_then(Value::as_str) != Some("web_search") {
        return Ok(false);
    }
    let selected = body
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|tool| tool.get("type").and_then(Value::as_str) == Some("web_search"))
        .cloned()
        .collect::<Vec<_>>();
    if selected.len() != 1 {
        anyhow::bail!("forced web_search requires exactly one declared built-in web_search tool");
    }
    body["tools"] = Value::Array(selected);
    body["tool_choice"] = Value::String("required".into());
    Ok(true)
}

/// Extract compaction headers from a raw request value. This is shared by the
/// Anthropic Messages path and the OpenAI Responses passthrough path.
pub fn grok_compaction_headers_from_value(value: Option<&Value>) -> Vec<(String, String)> {
    let Some(edits) = value
        .and_then(Value::as_object)
        .and_then(|object| object.get("edits"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };

    let mut thresholds = edits
        .iter()
        .filter(|edit| {
            matches!(
                edit.get("type").and_then(Value::as_str),
                Some("clear_tool_uses_20250919" | "compact_20260112")
            )
        })
        .filter_map(|edit| {
            // Immediate server-side compaction has no input-token threshold.
            // It is handled by the isolated xai-compact request path; only
            // context-edit thresholds become Grok headers here.
            if edit.get("type").and_then(Value::as_str) == Some("compact_20260112") {
                return None;
            }
            let trigger = edit.get("trigger").and_then(Value::as_object)?;
            if trigger.get("type").and_then(Value::as_str) != Some("input_tokens") {
                return None;
            }
            let value = trigger.get("value").and_then(Value::as_u64)?;
            (value > 0 && value <= 999_999_999).then_some(value)
        })
        .collect::<Vec<_>>();
    if thresholds.is_empty() {
        return Vec::new();
    }

    thresholds.sort_unstable();
    vec![
        ("x-compaction-at".into(), thresholds[0].to_string()),
        ("x-compactions-remaining".into(), thresholds.len().to_string()),
    ]
}

fn reject_unknown_top_level(req: &MessagesRequest) -> anyhow::Result<()> {
    if !valid_diagnostics(req.extra.get("diagnostics")) {
        anyhow::bail!("unsupported diagnostics");
    }
    Ok(())
}

fn valid_diagnostics(value: Option<&Value>) -> bool {
    let Some(value) = value else { return true };
    let Some(object) = value.as_object() else {
        return value.is_null();
    };
    object.keys().all(|key| key == "previous_message_id")
        && object.get("previous_message_id").is_none_or(|id| {
            id.is_null()
                || id
                    .as_str()
                    .is_some_and(|previous_message_id| !previous_message_id.is_empty())
        })
}

fn parse_system(value: Option<&Value>) -> anyhow::Result<Option<String>> {
    let Some(value) = value else { return Ok(None) };
    match value {
        Value::String(text) => Ok(Some(text.clone())),
        Value::Array(blocks) => {
            let mut text = String::new();
            for block in blocks {
                let object = block
                    .as_object()
                    .ok_or_else(|| anyhow::anyhow!("system content must contain text blocks"))?;
                if object
                    .keys()
                    .any(|key| !["type", "text", "cache_control"].contains(&key.as_str()))
                    || object.get("type").and_then(Value::as_str) != Some("text")
                    || !valid_cache_control(object.get("cache_control"))
                {
                    anyhow::bail!("unsupported system block");
                }
                let part = object
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("system text is invalid"))?;
                text.push_str(part);
            }
            Ok(Some(text))
        },
        _ => anyhow::bail!("system must be text"),
    }
}

fn parse_tools(tools: &[Value], loaded: &HashSet<String>) -> anyhow::Result<Vec<GrokTool>> {
    let mut names = HashSet::new();
    let mut out = Vec::new();
    for tool in tools {
        let obj = tool
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("tool must be an object"))?;
        if is_hosted_web_search(tool) {
            if tool.get("name").and_then(Value::as_str) != Some("web_search") {
                anyhow::bail!("versioned web search tool must be named web_search");
            }
            if !names.insert("web_search".to_string()) {
                anyhow::bail!("duplicate tool name");
            }
            for key in obj.keys() {
                if ![
                    "type",
                    "name",
                    "max_uses",
                    "allowed_domains",
                    "blocked_domains",
                    "cache_control",
                ]
                .contains(&key.as_str())
                {
                    anyhow::bail!("unsupported Grok web_search field: {key}");
                }
            }
            if !valid_cache_control(obj.get("cache_control")) {
                anyhow::bail!("unsupported tool cache_control");
            }
            if obj.get("max_uses").is_some_and(|value| {
                value
                    .as_u64()
                    .is_none_or(|limit| limit == 0 || limit > u32::MAX as u64)
            }) {
                anyhow::bail!("web_search max_uses must be a positive u32");
            }
            let mut filters = serde_json::Map::new();
            for (source, target) in
                [("allowed_domains", "allowed_domains"), ("blocked_domains", "excluded_domains")]
            {
                if let Some(value) = obj.get(source) {
                    let domains = value
                        .as_array()
                        .ok_or_else(|| anyhow::anyhow!("web_search {source} must be an array"))?;
                    if domains.len() > 5
                        || domains.iter().any(|domain| {
                            domain
                                .as_str()
                                .is_none_or(|domain| domain.trim().is_empty())
                        })
                    {
                        anyhow::bail!(
                            "Grok web_search {source} supports at most five non-empty domains"
                        );
                    }
                    if !domains.is_empty() {
                        filters.insert(target.into(), value.clone());
                    }
                }
            }
            if filters.len() > 1 {
                anyhow::bail!("Grok web_search cannot combine allowed_domains and blocked_domains");
            }
            let mut hosted = GrokTool::hosted("web_search");
            hosted.filters = (!filters.is_empty()).then_some(Value::Object(filters));
            out.push(hosted);
            continue;
        }
        for key in obj.keys() {
            if ![
                "name",
                "description",
                "input_schema",
                "cache_control",
                "eager_input_streaming",
                "type",
                "defer_loading",
                "input_examples",
                "allowed_callers",
                "strict",
            ]
            .contains(&key.as_str())
            {
                anyhow::bail!("unsupported tool field: {key}");
            }
        }
        if !valid_cache_control(obj.get("cache_control")) {
            anyhow::bail!("unsupported tool cache_control");
        }
        if let Some(kind) = obj.get("type").filter(|v| !v.is_null()) {
            if kind != "custom" {
                return Err(super::capabilities::unsupported(format!(
                    "Messages server tool {kind}"
                )));
            }
        }
        if let Some(deferred) = obj.get("defer_loading").filter(|v| !v.is_null()) {
            anyhow::ensure!(deferred.is_boolean(), "defer_loading must be boolean");
        }
        if let Some(callers) = obj.get("allowed_callers").filter(|v| !v.is_null()) {
            anyhow::ensure!(
                callers
                    .as_array()
                    .is_some_and(|v| !v.is_empty() && v.iter().all(Value::is_string)),
                "allowed_callers must contain caller names"
            );
            if callers != &serde_json::json!(["direct"]) {
                return Err(super::capabilities::unsupported("non-direct tool execution"));
            }
        }
        if obj
            .get("strict")
            .is_some_and(|v| !v.is_null() && !v.is_boolean())
        {
            anyhow::bail!("tool strict must be boolean");
        }
        if obj
            .get("eager_input_streaming")
            .is_some_and(|value| !value.is_null() && !value.is_boolean())
        {
            anyhow::bail!("tool eager_input_streaming must be boolean");
        }
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("tool name is invalid"))?;
        if !names.insert(name.to_string()) {
            anyhow::bail!("duplicate tool name");
        }
        let mut parameters = obj
            .get("input_schema")
            .filter(|value| value.is_object())
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("tool input_schema must be an object"))?;
        normalize_function_schema(&mut parameters)?;
        let mut description = obj
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if let Some(examples) = obj.get("input_examples").filter(|v| !v.is_null()) {
            anyhow::ensure!(
                examples
                    .as_array()
                    .is_some_and(|v| v.iter().all(Value::is_object)),
                "input_examples must be an array of objects"
            );
            description.push_str("\nInput examples: ");
            description.push_str(&serde_json::to_string(examples)?);
        }
        let mut tool =
            GrokTool::function(name, (!description.is_empty()).then_some(description), parameters);
        tool.strict = obj.get("strict").and_then(Value::as_bool);
        // ToolSearch remains a client function. Load only declarations named by
        // actual tool_reference results or system tool additions.
        if obj.get("defer_loading") != Some(&Value::Bool(true)) || loaded.contains(name) {
            out.push(tool);
        }
    }
    Ok(out)
}

fn is_hosted_web_search(tool: &Value) -> bool {
    tool.get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| kind.starts_with("web_search_"))
}

fn parse_tool_choice(
    value: Option<&Value>,
    tools: Option<&Vec<GrokTool>>,
) -> anyhow::Result<Option<GrokToolChoice>> {
    let Some(value) = value else { return Ok(None) };
    let obj = value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("tool_choice must be an object"))?;
    let kind = obj
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("tool_choice type is invalid"))?;
    if obj
        .keys()
        .any(|key| !["type", "name", "disable_parallel_tool_use"].contains(&key.as_str()))
    {
        anyhow::bail!("unsupported tool_choice field");
    }
    match kind {
        "auto" if !obj.contains_key("name") => Ok(Some(GrokToolChoice::Auto("auto".into()))),
        "any" if !obj.contains_key("name") => Ok(Some(GrokToolChoice::Required("required".into()))),
        "none" if !obj.contains_key("name") => Ok(Some(GrokToolChoice::None("none".into()))),
        "tool" => {
            let name = obj
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("tool_choice name is invalid"))?;
            let selected = tools.and_then(|items| {
                items.iter().find(|tool| {
                    tool.name.as_deref() == Some(name)
                        || (tool.kind == "web_search" && name == "web_search")
                })
            });
            let Some(selected) = selected else {
                anyhow::bail!("tool_choice references an unknown tool");
            };
            if selected.kind == "web_search" {
                return Ok(Some(GrokToolChoice::Required("required".into())));
            }
            Ok(Some(GrokToolChoice::Function {
                r#type: "function".into(),
                name: name.into(),
            }))
        },
        _ => anyhow::bail!("unsupported tool_choice"),
    }
}

fn parse_message(
    message: &Message,
    out: &mut Vec<GrokInputItem>,
    calls: &mut HashSet<String>,
) -> anyhow::Result<()> {
    if !["system", "user", "assistant"].contains(&message.role.as_str()) {
        anyhow::bail!("unsupported message role");
    }
    let blocks: Vec<Value> = match &message.content {
        Value::String(text) => vec![serde_json::json!({"type":"text", "text":text})],
        Value::Array(items) => items.clone(),
        _ => anyhow::bail!("message content must be text or blocks"),
    };
    let mut content = Vec::new();
    for block in blocks {
        let object = block
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("content block must be an object"))?;
        let typ = object
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("content block type is invalid"))?;
        match (message.role.as_str(), typ) {
            // Validated and applied to the catalog before translating history.
            ("system", "tool_addition") => {},
            ("assistant", "thinking") => {
                if let Some(signature) = object.get("signature").and_then(Value::as_str)
                    && let Some(item) = super::reasoning::decode(signature)?
                {
                    flush_message(&message.role, &mut content, out);
                    let mut fields = item.as_object().expect("reasoning object").clone();
                    fields.remove("type");
                    fields.remove("status");
                    out.push(GrokInputItem::Reasoning {
                        fields,
                    });
                } else if let Some(text) = object
                    .get("thinking")
                    .and_then(Value::as_str)
                    .filter(|text| !text.is_empty())
                {
                    // Foreign signatures cannot be decrypted by Grok. Retain the
                    // readable assistant history without forwarding its signature.
                    content.push(GrokContentPart::OutputText {
                        text: text.to_owned(),
                    });
                }
            },
            (_, "thinking") | (_, "redacted_thinking") => {},
            (_, "document") => {
                let text = super::capabilities::document_text(&block)?;
                content.push(if message.role == "assistant" {
                    GrokContentPart::OutputText {
                        text,
                    }
                } else {
                    GrokContentPart::InputText {
                        text,
                    }
                });
            },
            (_, "image") => {
                let image_url = image_url_from_block(object)?;
                content.push(GrokContentPart::input_image(image_url));
            },
            (_, "text") => {
                if object.keys().any(|key| {
                    !["type", "text", "cache_control", "citations"].contains(&key.as_str())
                }) || !valid_cache_control(object.get("cache_control"))
                {
                    anyhow::bail!("unsupported text block field");
                }
                let text = object
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow::anyhow!("text block is invalid"))?;
                content.push(if message.role == "assistant" {
                    GrokContentPart::OutputText {
                        text: text.into(),
                    }
                } else {
                    GrokContentPart::InputText {
                        text: text.into(),
                    }
                });
                if let Some(citations) = object.get("citations") {
                    if !citations.is_array() {
                        anyhow::bail!("text citations must be an array");
                    }
                    if citations
                        .as_array()
                        .is_some_and(|citations| !citations.is_empty())
                    {
                        let text = format!("Citations: {citations}");
                        content.push(if message.role == "assistant" {
                            GrokContentPart::OutputText {
                                text,
                            }
                        } else {
                            GrokContentPart::InputText {
                                text,
                            }
                        });
                    }
                }
            },
            ("assistant", "server_tool_use") => {
                let name = object.get("name").and_then(Value::as_str);
                if !matches!(name, Some("web_search" | "x_search")) {
                    anyhow::bail!("unsupported server tool use");
                }
                // These are server-owned records, not client functions. The
                // Messages history has no original Grok response checkpoint;
                // retain its actual metadata as context without inventing a
                // function call/result or discarding search evidence.
                content.push(GrokContentPart::OutputText {
                    text: format!("Hosted search call: {}", Value::Object(object.clone())),
                });
            },
            ("assistant", "web_search_tool_result" | "x_search_tool_result")
            | ("user", "web_search_tool_result" | "x_search_tool_result") => {
                let text = format!("Hosted search result: {}", Value::Object(object.clone()));
                content.push(if message.role == "assistant" {
                    GrokContentPart::OutputText {
                        text,
                    }
                } else {
                    GrokContentPart::InputText {
                        text,
                    }
                });
            },
            ("assistant", "compaction") => {
                if object
                    .keys()
                    .any(|key| !["type", "content"].contains(&key.as_str()))
                {
                    anyhow::bail!("unsupported compaction field");
                }
                // The API marks compaction content nullable when a summary is
                // unavailable. Preserve the block as an empty summary rather
                // than rejecting the whole follow-up request.
                let summary = object
                    .get("content")
                    .and_then(|value| value.as_str().or_else(|| value.is_null().then_some("")))
                    .ok_or_else(|| anyhow::anyhow!("compaction content is invalid"))?;
                // Responses has no separate input compaction item. Preserve the
                // summary as assistant output_text so it survives the next
                // turn instead of being discarded as an unknown block.
                flush_message(&message.role, &mut content, out);
                out.push(GrokInputItem::Message {
                    role: "assistant".into(),
                    content: vec![GrokContentPart::OutputText {
                        text: summary.to_string(),
                    }],
                });
            },
            ("assistant", "tool_use") => {
                // Project the historical call onto Grok's wire fields. Provider
                // annotations (e.g. caller) never become function arguments.
                if object.keys().any(|key| !matches!(key.as_str(),
                    "type" | "id" | "name" | "input" | "cache_control" | "caller" | "toolset_name" | "signature"
                )) || !valid_cache_control(object.get("cache_control").filter(|v| !v.is_null()))
                    || !valid_call_annotations(&block)
                {
                    anyhow::bail!("unsupported tool_use field");
                }
                flush_message(&message.role, &mut content, out);
                let id = object
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| anyhow::anyhow!("tool call id is invalid"))?;
                let name = object
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| anyhow::anyhow!("tool call name is invalid"))?;
                let input = object
                    .get("input")
                    .filter(|value| value.is_object())
                    .ok_or_else(|| anyhow::anyhow!("tool call input must be an object"))?;
                if !calls.insert(id.into()) {
                    anyhow::bail!("duplicate tool call id");
                }
                out.push(GrokInputItem::FunctionCall {
                    call_id: id.into(),
                    name: name.into(),
                    arguments: serde_json::to_string(input)?,
                });
            },
            ("user", "tool_result") => {
                if object.keys().any(|key| {
                    !["type", "tool_use_id", "content", "is_error", "cache_control"]
                        .contains(&key.as_str())
                }) {
                    anyhow::bail!("unsupported tool_result field");
                }
                if let Some(is_error) = object.get("is_error")
                    && !is_error.is_boolean()
                {
                    anyhow::bail!("tool result is_error must be boolean");
                }
                flush_message(&message.role, &mut content, out);
                let id = object
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("tool result id is invalid"))?;
                if !calls.remove(id) {
                    anyhow::bail!("tool result references an unknown or resolved tool call");
                }
                if !valid_cache_control(object.get("cache_control")) {
                    anyhow::bail!("unsupported tool_result cache_control");
                }
                let output = parse_tool_output(object.get("content"))?;
                out.push(GrokInputItem::FunctionCallOutput {
                    call_id: id.into(),
                    output,
                });
            },
            _ => anyhow::bail!("unsupported content block: {typ}"),
        }
    }
    flush_message(&message.role, &mut content, out);
    Ok(())
}

fn parse_tool_output(value: Option<&Value>) -> anyhow::Result<GrokToolOutput> {
    let Some(value) = value else {
        return Ok(GrokToolOutput::Text(String::new()));
    };
    if let Some(text) = value.as_str() {
        return Ok(GrokToolOutput::Text(text.to_owned()));
    }
    let parts = value
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("tool result must be text or content blocks"))?;
    let mut content = Vec::new();
    let mut has_images = false;
    for part in parts {
        let object = part
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("tool result child must be an object"))?;
        if !valid_cache_control(object.get("cache_control")) {
            anyhow::bail!("unsupported tool result child cache_control");
        }
        match part["type"].as_str() {
            Some("text") => {
                if object
                    .keys()
                    .any(|key| !["type", "text", "cache_control"].contains(&key.as_str()))
                {
                    anyhow::bail!("unsupported tool result text field");
                }
                content.push(GrokContentPart::InputText {
                    text: part["text"]
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("tool result text is invalid"))?
                        .to_owned(),
                });
            },
            Some("document") => {
                content.push(GrokContentPart::InputText {
                    text: super::capabilities::document_text(part)?,
                });
            },
            Some("image") => {
                content.push(GrokContentPart::input_image(image_url_from_block(object)?));
                has_images = true;
            },
            Some("tool_reference") => {
                if object
                    .keys()
                    .any(|key| !["type", "tool_name", "cache_control"].contains(&key.as_str()))
                    || part["tool_name"].as_str().is_none_or(str::is_empty)
                {
                    anyhow::bail!("unsupported tool_reference child");
                }
                content.push(GrokContentPart::InputText {
                    text: format!(
                        "Available tool: {}\n",
                        part["tool_name"].as_str().expect("validated name")
                    ),
                });
            },
            _ => anyhow::bail!("unsupported tool result content type"),
        }
    }
    if has_images {
        Ok(GrokToolOutput::Content(content))
    } else {
        Ok(GrokToolOutput::Text(
            content
                .into_iter()
                .filter_map(|part| {
                    if let GrokContentPart::InputText {
                        text,
                    } = part
                    {
                        Some(text)
                    } else {
                        None
                    }
                })
                .collect(),
        ))
    }
}

fn valid_call_annotations(block: &Value) -> bool {
    let caller = &block["caller"];
    let valid_caller = match caller["type"].as_str() {
        None => caller.is_null(),
        Some("direct") => true,
        Some("code_execution_20250825" | "code_execution_20260120") => caller["tool_id"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty()),
        _ => false,
    };
    valid_caller
        && ["toolset_name", "signature"]
            .iter()
            .all(|key| block[*key].is_null() || block[*key].is_string())
}

fn valid_cache_control(value: Option<&Value>) -> bool {
    let Some(value) = value else { return true };
    let Some(object) = value.as_object() else {
        return false;
    };
    object
        .keys()
        .all(|key| key == "type" || key == "ttl" || key == "scope")
        && object.get("type").and_then(Value::as_str) == Some("ephemeral")
        && object
            .get("ttl")
            .is_none_or(|ttl| matches!(ttl.as_str(), Some("5m") | Some("1h")))
        && object
            .get("scope")
            .is_none_or(|scope| matches!(scope.as_str(), Some("global")))
}

fn image_url_from_block(object: &serde_json::Map<String, Value>) -> anyhow::Result<String> {
    if let Some(url) = object
        .get("source")
        .and_then(|source| source.get("url"))
        .and_then(Value::as_str)
        .filter(|url| !url.is_empty())
    {
        return Ok(url.to_string());
    }
    let source = object
        .get("source")
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow::anyhow!("image block source is invalid"))?;
    if source.get("type").and_then(Value::as_str) != Some("base64") {
        anyhow::bail!("unsupported image source");
    }
    let media_type = source
        .get("media_type")
        .and_then(Value::as_str)
        .filter(|value| value.starts_with("image/"))
        .ok_or_else(|| anyhow::anyhow!("image media type is invalid"))?;
    let data = source
        .get("data")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow::anyhow!("image data is invalid"))?;
    Ok(format!("data:{media_type};base64,{data}"))
}

fn flush_message(role: &str, content: &mut Vec<GrokContentPart>, out: &mut Vec<GrokInputItem>) {
    if !content.is_empty() {
        out.push(GrokInputItem::Message {
            role: role.into(),
            content: std::mem::take(content),
        });
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn messages_cache_key_survives_translation_and_history_growth() {
        let mut request: MessagesRequest = serde_json::from_value(serde_json::json!({"model":"grok-4.6","messages":[{"role":"user","content":"hello"}],"prompt_cache_key":"stable-session"})).expect("valid test fixture");
        for _ in 0..2 {
            let value = serde_json::to_value(
                translate_request(&request, "grok-4.6".into()).expect("valid test fixture"),
            )
            .expect("valid test fixture");
            assert_eq!(value["prompt_cache_key"], "stable-session");
            request.messages.push(Message {
                role: "user".into(),
                content: serde_json::json!("next"),
            });
        }
    }

    #[test]
    fn root_schema_unions_retain_constraints_and_local_definitions() {
        let mut schema = serde_json::json!({
            "type":"object", "properties":{},
            "$defs":{"read":{"type":"object","properties":{"mode":{"const":"read"}},"required":["mode"],"additionalProperties":false}},
            "oneOf":[{"$ref":"#/$defs/read"},{"type":"object","required":["id"]}],
            "allOf":[{"maxProperties":3}]
        });
        let original = schema.clone();
        assert!(super::normalize_function_schema(&mut schema).unwrap());
        assert_eq!(schema["$defs"], original["$defs"]);
        assert_eq!(schema["allOf"][0], original["allOf"][0]);
        assert_eq!(schema["allOf"][1]["oneOf"], original["oneOf"]);
        assert_eq!(schema["type"], "object");
        assert!(schema.get("oneOf").is_none());
        assert!(!super::normalize_function_schema(&mut schema).unwrap());
        let mut referenced = original;
        referenced["$defs"]["cycle"] = serde_json::json!({"$ref":"#/oneOf/0"});
        assert!(super::normalize_function_schema(&mut referenced).is_err());
    }

    #[test]
    fn messages_and_responses_share_the_same_function_schema_normalization() {
        let schema = serde_json::json!({"type":"object","anyOf":[{"required":["id"]},{"required":["name"]}]});
        let mut responses =
            serde_json::json!({"tools":[{"type":"function","name":"lookup","parameters":schema}]});
        assert!(super::normalize_responses_function_schemas(&mut responses).unwrap());
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.6","max_tokens":64,"messages":[{"role":"user","content":"test"}],
            "tools":[{"name":"lookup","input_schema":schema}]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.6".into()).unwrap()).unwrap();
        assert_eq!(responses["tools"][0]["parameters"], translated["tools"][0]["parameters"]);
    }

    #[test]
    fn foreign_unicode_schemas_work_on_both_transports_and_structured_output() {
        let schema = serde_json::json!({"type":"object","properties":{
            "expected_server_path":{"type":"string","allOf":[
                {"minLength":1},{"pattern":r"^[^\uD800-\uDFFF]*$"}
            ]}
        }});
        let mut responses = serde_json::json!({
            "tools":[{"type":"function","name":"check","parameters":schema,"strict":true}],
            "text":{"format":{"type":"json_schema","name":"result","schema":schema,"strict":true}}
        });
        let messages: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.7","max_tokens":128,"messages":[{"role":"user","content":"hello"}],
            "tools":[{"name":"check","input_schema":schema,"strict":true}],
            "output_config":{"format":{"type":"json_schema","schema":schema}}
        }))
        .unwrap();
        let wire =
            serde_json::to_value(translate_request(&messages, "grok-4.7".into()).unwrap()).unwrap();
        assert!(normalize_responses_function_schemas(&mut responses).unwrap());
        assert_eq!(responses["tools"][0]["parameters"], wire["tools"][0]["parameters"]);
        assert_eq!(responses["text"]["format"]["schema"], wire["text"]["format"]["schema"]);
        assert_eq!(
            wire["tools"][0]["parameters"]["properties"]["expected_server_path"]["allOf"][1]
                ["pattern"],
            r"^[\s\S]*$"
        );
        assert_eq!(wire["tools"][0]["strict"], true);
        assert!(!normalize_responses_function_schemas(&mut responses).unwrap());
    }

    #[test]
    fn responses_search_maps_to_grok_live_search_and_preserves_filters() {
        let mut request = serde_json::json!({"tools":[{"type":"web_search","external_web_access":true,"search_content_types":["text","image"],"filters":{"allowed_domains":["example.com"]}}]});
        assert!(super::normalize_responses_web_search(&mut request).unwrap());
        assert_eq!(
            request["tools"][0],
            serde_json::json!({"type":"web_search","enable_image_search":true,"filters":{"allowed_domains":["example.com"]}})
        );
        assert!(!super::normalize_responses_web_search(&mut request).unwrap());
        request["tools"][0]["external_web_access"] = serde_json::json!(false);
        assert!(super::normalize_responses_web_search(&mut request).unwrap());
        assert!(request["tools"][0].get("external_web_access").is_none());
        assert_eq!(request["tools"][0]["filters"]["allowed_domains"][0], "example.com");
        request["tools"][0]["external_web_access"] = serde_json::json!("false");
        assert!(super::normalize_responses_web_search(&mut request).is_err());
    }
    #[test]
    fn reasoning_effort_is_clamped_to_the_selected_grok_model() {
        use super::{normalize_responses_reasoning, normalized_reasoning_effort};
        let mut body = serde_json::json!({"reasoning":{"effort":"max","summary":"auto"}});
        assert!(normalize_responses_reasoning(&mut body, "grok-4.6"));
        assert_eq!(body, serde_json::json!({"reasoning":{"effort":"xhigh","summary":"auto"}}));
        assert!(!normalize_responses_reasoning(&mut body, "grok-4.6"));
        assert_eq!(normalized_reasoning_effort("grok-4.5", "max"), "high");
        assert_eq!(normalized_reasoning_effort("grok-4.7", "max"), "xhigh");
        assert_eq!(normalized_reasoning_effort("grok-4.6", "minimal"), "low");
        assert_eq!(normalized_reasoning_effort("grok-4.6", "low"), "low");
    }
    use super::*;

    #[test]
    fn forced_responses_web_search_preserves_native_payload_and_filters() {
        let mut request = serde_json::json!({
            "model":"grok-4.6","input":[{"type":"web_search_call","id":"ws_old","action":{"type":"search","query":"old"},"status":"completed"}],
            "tools":[{"type":"web_search","filters":{"allowed_domains":["rust-lang.org"]}},{"type":"function","name":"WebSearch","parameters":{"type":"object"}}],
            "tool_choice":{"type":"web_search"},"include":["web_search_call.action.sources"],"max_tool_calls":2,"vendor_field":{"opaque":true}
        });
        let original = request.clone();
        assert!(normalize_responses_tool_choice(&mut request).unwrap());
        assert_eq!(request["tools"], serde_json::json!([original["tools"][0]]));
        assert_eq!(request["tool_choice"], "required");
        for (field, value) in original.as_object().unwrap() {
            if field != "tools" && field != "tool_choice" {
                assert_eq!(&request[field], value);
            }
        }
        assert!(!normalize_responses_tool_choice(&mut request).unwrap());
        let mut custom = original;
        custom["tool_choice"] = serde_json::json!({"type":"function","name":"WebSearch"});
        let unchanged = custom.clone();
        assert!(!normalize_responses_tool_choice(&mut custom).unwrap());
        assert_eq!(custom, unchanged);
        let mut undeclared = serde_json::json!({"tool_choice":{"type":"web_search"},"tools":[]});
        assert!(normalize_responses_tool_choice(&mut undeclared).is_err());
    }

    #[test]
    fn empty_tool_catalog_omits_noop_choice_in_both_api_paths() {
        for choice in ["auto", "none"] {
            let mut body = serde_json::json!({"input":"continue","tools":[],"tool_choice":choice});
            assert!(normalize_responses_tool_choice(&mut body).unwrap());
            assert!(body.get("tool_choice").is_none());
            assert_eq!(body["input"], "continue");
            let request: MessagesRequest = serde_json::from_value(serde_json::json!({
                "messages":[{"role":"user","content":"continue"}],"tools":[],"tool_choice":{"type":choice}
            })).unwrap();
            assert!(
                translate_request(&request, "grok-4.6".into())
                    .unwrap()
                    .tool_choice
                    .is_none()
            );
        }
    }

    #[test]
    fn grok_translation_replays_hosted_search_history() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[
                {"role":"user","content":"search X for the project"},
                {"role":"assistant","content":[
                    {"type":"server_tool_use","id":"srvtoolu_1","name":"x_search","input":{"query":"project"}},
                    {"type":"x_search_tool_result","tool_use_id":"srvtoolu_1","content":[]},
                    {"type":"text","text":"Found it"}
                ]},
                {"role":"user","content":"summarize it"}
            ]
        }))
        .unwrap();
        let translated = translate_request(&request, "grok-4.5".into()).unwrap();
        let value = serde_json::to_value(translated).unwrap();
        assert!(value["input"].as_array().unwrap().iter().any(|item| {
            item["role"] == "assistant"
                && item["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|part| part["text"] == "Found it")
        }));
        assert!(value.to_string().contains("srvtoolu_1"));
        assert!(value.to_string().contains("Hosted search result"));
    }

    #[test]
    fn grok_translation_maps_text_and_function_round_trip() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5", "max_tokens":12, "system":"rules",
            "tools":[{"name":"lookup","input_schema":{"type":"object"}}],
            "tool_choice":{"type":"tool","name":"lookup"},
            "messages":[
              {"role":"user","content":"hello"},
              {"role":"assistant","content":[{"type":"tool_use","id":"call_1","name":"lookup","input":{"q":"a"}}]},
              {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"result"}]}
            ]
        })).unwrap();
        let value =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert!(value["instructions"].as_str().unwrap().starts_with("rules"));
        assert_eq!(value["input"][1]["type"], "function_call");
        assert_eq!(value["input"][2]["type"], "function_call_output");
        assert_eq!(value["tool_choice"]["type"], "function");
    }
    #[test]
    fn grok_translation_preserves_custom_web_search_ownership() {
        for name in ["WebSearch", "web_search"] {
            let request: MessagesRequest = serde_json::from_value(serde_json::json!({
                "model":"grok-4.5",
                "messages":[{"role":"user","content":"search online for the project"}],
                "tools":[{
                    "name":name,
                    "description":"Search the web",
                    "input_schema":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}
                }]
            }))
            .unwrap();
            let translated =
                serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap())
                    .unwrap();
            assert_eq!(translated["tools"][0]["type"], "function", "{name}");
            assert_eq!(translated["tools"][0]["name"], name);
            assert_eq!(
                translated["tools"][0]["parameters"],
                request.extra["tools"][0]["input_schema"]
            );
            assert!(translated.get("instructions").is_none());
            assert!(translated.get("tool_choice").is_none());
        }
    }

    #[test]
    fn grok_translation_never_replaces_tools_based_on_user_text() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"Search X for recent posts mentioning llm-access-cursor"}],
            "tools":[
                {"name":"Bash","description":"Run a command","input_schema":{"type":"object"}},
                {"name":"WebSearch","description":"Search the web","input_schema":{"type":"object","properties":{"query":{"type":"string"}}}}
            ]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert_eq!(translated["tools"][0]["name"], "Bash");
        assert_eq!(translated["tools"][1]["name"], "WebSearch");
        assert!(translated.get("tool_choice").is_none());
    }

    #[test]
    fn grok_translation_maps_dedicated_xsearch_with_domain_schema() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"find relevant posts"}],
            "tools":[{
                "name":"XSearch",
                "description":"Search X posts",
                "input_schema":{
                    "type":"object",
                    "properties":{
                        "query":{"type":"string"},
                        "allowed_x_handles":{"type":"array","items":{"type":"string"}},
                        "excluded_x_handles":{"type":"array","items":{"type":"string"}},
                        "from_date":{"type":"string","format":"date"},
                        "to_date":{"type":"string","format":"date"}
                    },
                    "required":["query"]
                }
            }]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert_eq!(translated["tools"][0]["type"], "function");
        assert_eq!(translated["tools"][0]["name"], "XSearch");
        assert_eq!(translated["tools"][0]["parameters"], request.extra["tools"][0]["input_schema"]);
        assert!(translated.get("tool_choice").is_none());
    }

    #[test]
    fn grok_hosted_search_preserves_limits_filters_and_tool_choice() {
        for (choice, expected) in [
            (serde_json::json!({"type":"auto"}), serde_json::json!("auto")),
            (serde_json::json!({"type":"none"}), serde_json::json!("none")),
            (serde_json::json!({"type":"tool","name":"web_search"}), serde_json::json!("required")),
            (
                serde_json::json!({"type":"tool","name":"WebSearch"}),
                serde_json::json!({"type":"function","name":"WebSearch"}),
            ),
        ] {
            let request: MessagesRequest = serde_json::from_value(serde_json::json!({
                "system":"Only the user's instructions",
                "messages":[{"role":"user","content":"Search X and search the web"}],
                "tool_choice":choice,
                "tools":[
                    {"type":"web_search_20250305","name":"web_search","max_uses":8,"blocked_domains":["example.com"]},
                    {"name":"WebSearch","input_schema":{"type":"object","required":["query"]}}
                ]
            })).unwrap();
            let translated =
                serde_json::to_value(translate_request(&request, "grok-4.6".into()).unwrap())
                    .unwrap();
            assert_eq!(translated["instructions"], "Only the user's instructions");
            assert_eq!(
                translated["tools"][0],
                serde_json::json!({"type":"web_search","filters":{"excluded_domains":["example.com"]}})
            );
            if choice["type"] == "tool" && choice["name"] == "web_search" {
                assert_eq!(translated["tools"].as_array().unwrap().len(), 1);
            } else {
                assert_eq!(translated["tools"][1]["name"], "WebSearch");
            }
            assert_eq!(translated["max_tool_calls"], 8);
            assert_eq!(translated["tool_choice"], expected);
        }
    }

    #[test]
    fn grok_rejects_unrepresentable_hosted_search_constraints() {
        for extra in [
            serde_json::json!({"allowed_domains":["a"],"blocked_domains":["b"]}),
            serde_json::json!({"allowed_domains":["1","2","3","4","5","6"]}),
            serde_json::json!({"blocked_domains":[""]}),
            serde_json::json!({"max_uses":-1}),
            serde_json::json!({"max_uses":"8"}),
            serde_json::json!({"user_location":{"city":"Singapore"}}),
        ] {
            let mut tool = serde_json::json!({"type":"web_search_20250305","name":"web_search"});
            tool.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let request: MessagesRequest = serde_json::from_value(serde_json::json!({
                "messages":[{"role":"user","content":"search"}],"tools":[tool]
            }))
            .unwrap();
            assert!(translate_request(&request, "grok-4.6".into()).is_err(), "{extra}");
        }
    }

    #[test]
    fn grok_search_history_keeps_sources_and_text_citations() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "messages":[{"role":"assistant","content":[
                {"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"Rust docs"}},
                {"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":[{"type":"web_search_result","url":"https://doc.rust-lang.org/","title":"Rust docs"}]},
                {"type":"text","text":"Found it","citations":[{"type":"web_search_result_location","url":"https://doc.rust-lang.org/","title":"Rust docs","cited_text":"Documentation"}]}
            ]},{"role":"user","content":"Repeat the URL without searching"}]
        })).unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.6".into()).unwrap()).unwrap();
        let rendered = translated.to_string();
        assert!(rendered.contains("Rust docs"));
        assert!(rendered.contains("https://doc.rust-lang.org/"));
        assert!(rendered.contains("Documentation"));
        assert!(!rendered.contains("function_call"));
        assert!(translated.get("tools").is_none());
    }

    #[test]
    fn grok_translation_accepts_claude_code_context_management() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-composer-2.5-fast",
            "messages":[{"role":"user","content":"hello"}],
            "context_management":{"edits":[{"type":"clear_tool_uses_20250919","trigger":{"type":"input_tokens","value":100000}}]}
        }))
        .unwrap();
        let translated = translate_request(&request, "grok-composer-2.5-fast".into()).unwrap();
        assert_eq!(translated.input.len(), 1);
        assert_eq!(grok_compaction_headers(&request), vec![
            ("x-compaction-at".into(), "100000".into()),
            ("x-compactions-remaining".into(), "1".into())
        ]);
    }

    #[test]
    fn grok_compaction_headers_ignore_unknown_and_invalid_edits() {
        let value = serde_json::json!({
            "edits": [
                {"type":"clear_tool_uses_20250919", "trigger":{"type":"input_tokens","value":0}},
                {"type":"clear_tool_uses_20250919", "trigger":{"type":"output_tokens","value":10}},
                {"type":"other", "trigger":{"type":"input_tokens","value":20}},
                {"type":"clear_tool_uses_20250919", "trigger":{"type":"input_tokens","value":300}}
            ]
        });
        assert_eq!(grok_compaction_headers_from_value(Some(&value)), vec![
            ("x-compaction-at".into(), "300".into()),
            ("x-compactions-remaining".into(), "1".into())
        ]);
        assert!(
            grok_compaction_headers_from_value(Some(&serde_json::json!({
                "edits": true
            })))
            .is_empty()
        );
    }

    #[test]
    fn grok_translation_accepts_compaction_edit_and_replays_summary_block() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.6",
            "messages":[
                {"role":"assistant","content":[{"type":"compaction","content":"summary of prior work"}]},
                {"role":"user","content":"continue"}
            ],
            "context_management":{"edits":[{"type":"compact_20260112"}]}
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.6".into()).unwrap()).unwrap();
        assert_eq!(
            translated["input"][0],
            serde_json::json!({
                "type":"message",
                "role":"assistant",
                "content":[{"type":"output_text","text":"summary of prior work"}]
            })
        );
        assert!(grok_compaction_headers(&request).is_empty());
    }

    #[test]
    fn grok_translation_accepts_cache_diagnostics_without_forwarding_it() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"hello"}],
            "diagnostics":{"previous_message_id":"msg_previous"}
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert!(!translated.to_string().contains("diagnostics"));
    }

    #[test]
    fn grok_translation_rejects_malformed_cache_diagnostics() {
        for diagnostics in [
            serde_json::json!(true),
            serde_json::json!({"previous_message_id": 1}),
            serde_json::json!({"previous_message_id": ""}),
            serde_json::json!({"previous_message_id": null, "unknown": true}),
        ] {
            let request: MessagesRequest = serde_json::from_value(serde_json::json!({
                "model":"grok-4.5",
                "messages":[{"role":"user","content":"hello"}],
                "diagnostics": diagnostics
            }))
            .unwrap();
            assert!(translate_request(&request, "grok-4.5".into()).is_err());
        }
    }

    #[test]
    fn grok_translation_accepts_cache_control_scope_without_forwarding_it() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "system":[{"type":"text","text":"rules","cache_control":{"type":"ephemeral","ttl":"1h","scope":"global"}}],
            "messages":[{"role":"user","content":"hello"}]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert!(
            translated["instructions"]
                .as_str()
                .unwrap()
                .starts_with("rules")
        );
        assert!(!translated.to_string().contains("cache_control"));
    }

    #[test]
    fn grok_translation_rejects_unknown_cache_control_scope() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral","scope":"session"}}]}]
        }))
        .unwrap();
        assert!(translate_request(&request, "grok-4.5".into()).is_err());
    }

    #[test]
    fn grok_translation_accepts_claude_code_eager_input_streaming_without_forwarding_it() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"hello"}],
            "tools":[{
                "name":"lookup",
                "description":"d",
                "input_schema":{"type":"object"},
                "eager_input_streaming":true
            }]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert!(
            translated["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| { tool["type"] == "function" && tool["name"] == "lookup" })
        );
        assert!(!translated.to_string().contains("eager_input_streaming"));
    }

    #[test]
    fn grok_translation_rejects_malformed_eager_input_streaming() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"hello"}],
            "tools":[{
                "name":"lookup",
                "input_schema":{"type":"object"},
                "eager_input_streaming":"true"
            }]
        }))
        .unwrap();
        assert!(translate_request(&request, "grok-4.5".into()).is_err());
    }

    #[test]
    fn grok_translation_retains_tool_reference_names_in_tool_results() {
        let mut request = request_with_blocks(serde_json::json!([
            {"type":"tool_result","tool_use_id":"call_1","content":[
                {"type":"text","text":"ok"},
                {"type":"tool_reference","tool_name":"lookup"}
            ]}
        ]));
        request.extra.insert("tools".into(), serde_json::json!([{"name":"lookup","input_schema":{"type":"object"},"defer_loading":true}]));
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        let rendered = translated.to_string();
        assert!(!rendered.contains("tool_reference"));
        assert!(rendered.contains("ok"));
        assert!(rendered.contains("Available tool: lookup"));
    }

    #[test]
    fn grok_translation_rejects_malformed_tool_reference_children() {
        for child in [
            serde_json::json!({"type":"tool_reference","name":"lookup"}),
            serde_json::json!({"type":"tool_reference","tool_name":""}),
            serde_json::json!({"type":"tool_reference","tool_name":"lookup","unknown":true}),
            serde_json::json!({"type":"tool_reference","tool_name":"lookup","cache_control":{"type":"persistent"}}),
        ] {
            let request = request_with_blocks(serde_json::json!([
                {"type":"tool_result","tool_use_id":"call_1","content":[child]}
            ]));
            assert!(translate_request(&request, "grok-4.5".into()).is_err());
        }
    }

    #[test]
    fn grok_translation_serializes_images_as_input_image() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":[
                {"type":"text","text":"look"},
                {"type":"image","source":{"type":"url","url":"https://example.com/a.png"}}
            ]}]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert_eq!(translated["input"][0]["content"][0]["type"], "input_text");
        assert_eq!(translated["input"][0]["content"][1]["type"], "input_image");
        assert_eq!(translated["input"][0]["content"][1]["image_url"], "https://example.com/a.png");
        assert!(!translated.to_string().contains("ccp:input_image:"));
    }

    #[test]
    fn grok_translation_ignores_unknown_fields() {
        let request: MessagesRequest = serde_json::from_value(
            serde_json::json!({"model":"grok-4.5","messages":[{"role":"user","content":"hi"}],"unknown_field":true}),
        )
        .unwrap();
        assert!(translate_request(&request, "grok-4.5".into()).is_ok());
    }

    #[test]
    fn grok_translation_accepts_verified_cache_control_without_forwarding_it() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "system":[{"type":"text","text":"rules","cache_control":{"type":"ephemeral"}}],
            "messages":[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral","ttl":"5m"}}]}]
        })).unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert!(
            translated["instructions"]
                .as_str()
                .unwrap()
                .starts_with("rules")
        );
        assert_eq!(translated["input"][0]["content"][0]["text"], "hello");
        assert!(!translated.to_string().contains("cache_control"));
    }

    #[test]
    fn grok_translation_rejects_invalid_cache_control() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5", "messages":[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"persistent"}}]}]
        })).unwrap();
        assert!(translate_request(&request, "grok-4.5".into()).is_err());
    }

    fn request_with_blocks(blocks: Value) -> MessagesRequest {
        serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[
                {"role":"assistant","content":[{"type":"tool_use","id":"call_1","name":"lookup","input":{}}]},
                {"role":"user","content":blocks}
            ]
        }))
        .unwrap()
    }

    #[test]
    fn grok_translation_rejects_unknown_tool_block_fields() {
        let mut request = request_with_blocks(serde_json::json!([
            {"type":"tool_result","tool_use_id":"call_1","content":"ok"}
        ]));
        request.messages[0].content[0]["unknown"] = Value::Bool(true);
        assert!(translate_request(&request, "grok-4.5".into()).is_err());

        let request = request_with_blocks(serde_json::json!([
            {"type":"tool_result","tool_use_id":"call_1","content":"ok","unknown":true}
        ]));
        assert!(translate_request(&request, "grok-4.5".into()).is_err());
    }

    #[test]
    fn grok_translation_rejects_malformed_tool_result_children() {
        for child in [
            serde_json::json!("text"),
            serde_json::json!({"text":"ok"}),
            serde_json::json!({"type":"image","text":"ok"}),
            serde_json::json!({"type":"text","text":1}),
            serde_json::json!({"type":"text","text":"ok","unknown":true}),
        ] {
            let request = request_with_blocks(serde_json::json!([
                {"type":"tool_result","tool_use_id":"call_1","content":[child]}
            ]));
            assert!(translate_request(&request, "grok-4.5".into()).is_err());
        }
    }

    #[test]
    fn grok_translation_rejects_duplicate_tool_results() {
        let request = request_with_blocks(serde_json::json!([
            {"type":"tool_result","tool_use_id":"call_1","content":"first"},
            {"type":"tool_result","tool_use_id":"call_1","content":"second"}
        ]));
        assert!(translate_request(&request, "grok-4.5".into()).is_err());
    }

    #[test]
    fn grok_translation_accepts_tool_cache_control_without_forwarding_it() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"hello"}],
            "tools":[{
                "name":"lookup",
                "description":"Look things up",
                "input_schema":{"type":"object"},
                "cache_control":{"type":"ephemeral"}
            }]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert!(
            translated["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| { tool["type"] == "function" && tool["name"] == "lookup" })
        );
        assert!(!translated.to_string().contains("cache_control"));
    }

    #[test]
    fn grok_translation_rejects_invalid_tool_cache_control() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[{"role":"user","content":"hello"}],
            "tools":[{
                "name":"lookup",
                "input_schema":{"type":"object"},
                "cache_control":{"type":"persistent"}
            }]
        }))
        .unwrap();
        assert!(translate_request(&request, "grok-4.5".into()).is_err());
    }

    #[test]
    fn grok_translation_accepts_cache_control_on_tool_use_and_tool_result() {
        let request: MessagesRequest = serde_json::from_value(serde_json::json!({
            "model":"grok-4.5",
            "messages":[
                {"role":"assistant","content":[
                    {"type":"tool_use","id":"call_1","name":"lookup","input":{"q":"a"},"cache_control":{"type":"ephemeral","ttl":"1h"}}
                ]},
                {"role":"user","content":[
                    {"type":"tool_result","tool_use_id":"call_1","content":[
                        {"type":"text","text":"result","cache_control":{"type":"ephemeral"}}
                    ]}
                ]}
            ]
        }))
        .unwrap();
        let translated =
            serde_json::to_value(translate_request(&request, "grok-4.5".into()).unwrap()).unwrap();
        assert_eq!(translated["input"][0]["type"], "function_call");
        assert_eq!(translated["input"][1]["type"], "function_call_output");
        assert_eq!(translated["input"][1]["output"], "result");
        assert!(!translated.to_string().contains("cache_control"));
    }

    #[test]
    fn fallback_projects_annotated_calls_and_resolves_system_additions() {
        use serde_json::json;
        let mut req: MessagesRequest = serde_json::from_value(json!({
            "model":"grok-4.7",
            "tools":[
                {"name":"lookup","input_schema":{"type":"object"},"defer_loading":true},
                {"name":"hidden","input_schema":{"type":"object"},"defer_loading":true}
            ],
            "messages":[
                {"role":"user","content":"Look this up."},
                {"role":"system","content":[
                    {"type":"text","text":"Keep this."},
                    {"type":"tool_addition","tool":{"type":"tool_reference","name":"lookup"}},
                    {"type":"tool_addition","tool":{"type":"tool_definition","definition":{
                        "name":"read","input_schema":{"type":"object"}
                    }}}
                ]},
                {"role":"assistant","content":[
                    {"type":"redacted_thinking","data":"foreign:opaque"},
                    {"type":"tool_use","id":"call_1","name":"lookup","caller":{"type":"direct"},
                     "signature":"private","toolset_name":"local","cache_control":null,
                     "input":{"caller":"argument","type":"tool_addition","tool":{"type":"tool_reference","name":"hidden"}}}
                ]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"found"}]}
            ]
        })).expect("annotated history");
        let wire =
            serde_json::to_value(translate_request(&req, "grok-4.7".into()).expect("fallback"))
                .expect("wire");
        assert_eq!(wire["tools"].as_array().expect("catalog").len(), 2);
        assert_eq!(wire["tools"][0]["name"], "lookup");
        assert_eq!(wire["tools"][1]["name"], "read");
        assert_eq!(wire["input"][1]["content"][0]["text"], "Keep this.");
        let call = &wire["input"][2];
        assert_eq!(call["call_id"], "call_1");
        assert_eq!(call["name"], "lookup");
        for field in ["caller", "signature", "toolset_name"] {
            assert!(call.get(field).is_none());
        }
        let arguments: Value =
            serde_json::from_str(call["arguments"].as_str().expect("args")).expect("json");
        assert_eq!(arguments, req.messages[2].content[1]["input"]);
        assert_eq!(wire["input"][3]["call_id"], "call_1");
        assert_eq!(wire["input"][3]["output"], "found");
        for (key, value) in [
            ("caller", json!({"type":"code_execution_20260120"})),
            ("toolset_name", json!({})),
            ("id", json!(" ")),
            ("name", json!("")),
            ("input", json!([])),
            ("cache_control", json!({"type":"persistent"})),
        ] {
            let field = &mut req.messages[2].content[1][key];
            let original = std::mem::replace(field, value);
            assert!(translate_request(&req, "grok-4.7".into()).is_err());
            req.messages[2].content[1][key] = original;
        }
    }
}
