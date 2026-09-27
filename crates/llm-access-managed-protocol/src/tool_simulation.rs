//! Stateless tool simulation for text-only providers.
//! Build a prompt from Messages history, then validate the complete answer
//! before emitting any client tool call. This module performs no network I/O,
//! executes no tools, stores no conversations, and assumes no provider model.
use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::anthropic::schema::MessagesRequest;

pub const MAX_TEXT: usize = 1024 * 1024;

pub struct Prepared {
    pub prompt: String,
    pub diagnostics: Value,
    schemas: BTreeMap<String, jsonschema::Validator>,
    raw_string_tools: BTreeMap<String, String>,
    choice: Choice,
    parallel: bool,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Choice {
    Auto,
    None,
    Any,
    Tool { name: String },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answer {
    pub text: String,
    pub tool_calls: Vec<ToolCall>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCall {
    pub name: String,
    pub arguments: serde_json::Map<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCallHeader {
    tool_call: RawStringCall,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStringCall {
    name: String,
    argument: String,
}

impl Prepared {
    pub fn answer(&self, text: &str) -> anyhow::Result<Answer> {
        ensure!(text.len() <= MAX_TEXT, "Tool simulation answer exceeds size limit");
        if self.schemas.is_empty() || matches!(self.choice, Choice::None) {
            return Ok(Answer {
                text: text.into(),
                tool_calls: Vec::new(),
            });
        }
        // Parse one complete JSON envelope or an explicit raw-string header.
        // Never extract calls from prose, repair arguments, or dispatch a partial
        // batch.
        let raw = text.split_once('\n').and_then(|(header, argument)| {
            serde_json::from_str::<RawCallHeader>(header)
                .ok()
                .map(|header| (header.tool_call, argument))
        });
        let answer: Answer = if let Some((call, argument)) = raw {
            ensure!(
                self.raw_string_tools.get(&call.name) == Some(&call.argument),
                "Tool simulation returned an undeclared raw string argument"
            );
            Answer {
                text: String::new(),
                tool_calls: vec![ToolCall {
                    name: call.name,
                    arguments: [(call.argument, Value::String(argument.into()))]
                        .into_iter()
                        .collect(),
                }],
            }
        } else {
            serde_json::from_str(text).map_err(|error| {
                anyhow::anyhow!(
                    "Tool simulation returned an invalid client-tool envelope ({:?} at line {}, \
                     column {})",
                    error.classify(),
                    error.line(),
                    error.column()
                )
            })?
        };
        ensure!(answer.tool_calls.len() <= 64, "Tool simulation returned too many tool calls");
        ensure!(
            self.parallel || answer.tool_calls.len() <= 1,
            "Tool simulation violated disable_parallel_tool_use"
        );
        ensure!(
            matches!(self.choice, Choice::Auto) || !answer.tool_calls.is_empty(),
            "The model did not return the required tool call"
        );
        for call in &answer.tool_calls {
            let schema = self
                .schemas
                .get(&call.name)
                .context("The model returned an undeclared client tool")?;
            if let Choice::Tool {
                name,
            } = &self.choice
            {
                ensure!(name == &call.name, "The model returned a different tool than requested");
            }
            ensure!(
                schema.is_valid(&Value::Object(call.arguments.clone())),
                "Client tool arguments do not satisfy input_schema"
            );
        }
        Ok(answer)
    }
}

pub fn prepare(body: &MessagesRequest) -> anyhow::Result<Prepared> {
    ensure!(serde_json::to_vec(body)?.len() <= MAX_TEXT, "Tool simulation request exceeds 1 MiB");
    ensure!(body.max_tokens != Some(0), "max_tokens must be positive");
    ensure!(!body.messages.is_empty(), "messages must not be empty");
    let mut schemas = BTreeMap::new();
    let mut raw_string_tools = BTreeMap::new();
    let mut tools = Vec::new();
    if let Some(value) = body.extra.get("tools").filter(|v| !v.is_null()) {
        let list = value.as_array().context("tools must be an array")?;
        ensure!(list.len() <= 64, "Tool simulation supports at most 64 client tools");
        for tool in list {
            ensure!(
                matches!(tool.get("type").and_then(Value::as_str), None | Some("custom")),
                "Tool simulation supports client function tools only"
            );
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .context("tool name must be a string")?;
            ensure!(
                !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control),
                "Invalid client tool name"
            );
            ensure!(!schemas.contains_key(name), "Duplicate client tool name");
            let schema = tool
                .get("input_schema")
                .context("Client tools require input_schema")?;
            ensure!(schema.is_object(), "input_schema must be an object");
            ensure!(serde_json::to_vec(schema)?.len() <= 64 * 1024, "input_schema exceeds 64 KiB");
            let validator = jsonschema::options()
                .offline()
                .with_pattern_options(jsonschema::PatternOptions::regex())
                .build(schema)
                .map_err(|_| {
                    anyhow::anyhow!("Invalid input_schema or external schema reference")
                })?;
            schemas.insert(name.to_owned(), validator);
            let mut declaration =
                json!({"name":name,"description":tool.get("description"),"input_schema":schema});
            if let Some(properties) = schema.get("properties").and_then(Value::as_object)
                && properties.len() == 1
                && let Some((argument, value)) = properties.iter().next()
                && value["type"] == "string"
            {
                raw_string_tools.insert(name.into(), argument.clone());
                declaration["raw_string_argument"] = json!(argument);
            }
            tools.push(declaration);
        }
    }
    let choice_value = body.extra.get("tool_choice").filter(|v| !v.is_null());
    let kind = choice_value
        .map(|v| {
            v.get("type")
                .and_then(Value::as_str)
                .context("tool_choice.type is required")
        })
        .transpose()?
        .unwrap_or("auto");
    ensure!(matches!(kind, "auto" | "none" | "any" | "tool"), "Unsupported tool_choice");
    let choice = match kind {
        "auto" => Choice::Auto,
        "none" => Choice::None,
        "any" => {
            ensure!(!schemas.is_empty(), "Required tool_choice needs client tools");
            Choice::Any
        },
        "tool" => {
            let name = choice_value
                .and_then(|v| v.get("name"))
                .and_then(Value::as_str)
                .context("tool_choice.name is required")?;
            ensure!(schemas.contains_key(name), "tool_choice names an undeclared tool");
            Choice::Tool {
                name: name.into(),
            }
        },
        _ => unreachable!("validated choice"),
    };
    let parallel = !choice_value
        .and_then(|v| v.get("disable_parallel_tool_use"))
        .map(|v| {
            v.as_bool()
                .context("disable_parallel_tool_use must be boolean")
        })
        .transpose()?
        .unwrap_or(false);
    let mut history = Vec::new();
    let mut pending = BTreeSet::new();
    let mut seen = BTreeSet::new();
    for message in &body.messages {
        ensure!(matches!(message.role.as_str(), "user" | "assistant"), "Unsupported message role");
        let mut content = message.content.clone();
        if !content.is_string() {
            let blocks = content
                .as_array_mut()
                .context("Message content must be text or blocks")?;
            for block in blocks {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        ensure!(block["text"].is_string(), "text must be a string");
                    },
                    Some("thinking") => {
                        ensure!(block["thinking"].is_string(), "thinking must be text");
                        *block = json!({"type":"thinking","thinking":block["thinking"]});
                    },
                    Some("tool_use") => {
                        ensure!(
                            message.role == "assistant",
                            "tool_use must be in an assistant message"
                        );
                        let id = block["id"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .context("tool_use.id is required")?;
                        ensure!(seen.insert(id.to_owned()), "Duplicate tool_use.id");
                        pending.insert(id.to_owned());
                        ensure!(
                            block["name"].is_string() && block["input"].is_object(),
                            "Invalid tool_use history"
                        );
                    },
                    Some("tool_result") => {
                        ensure!(message.role == "user", "tool_result must be in a user message");
                        let id = block["tool_use_id"]
                            .as_str()
                            .context("tool_result.tool_use_id is required")?;
                        ensure!(
                            pending.remove(id),
                            "tool_result requires a matching preceding tool_use"
                        );
                        validate_text(&block["content"])?;
                    },
                    _ => bail!("Tool simulation supports text and client-tool history only"),
                }
            }
        }
        history.push(json!({"role":message.role,"content":content}));
    }
    ensure!(pending.is_empty(), "All historical tool calls need results before a new turn");
    let system = body.extra.get("system").cloned().unwrap_or(json!(""));
    validate_text(&system)?;
    let simulated = !schemas.is_empty() && !matches!(choice, Choice::None);
    let protocol = if simulated {
        r#"Return exactly one of these two transport formats, with no surrounding prose or Markdown fences:
1. For ONE call to a tool advertising raw_string_argument, use a single-line JSON header {"tool_call":{"name":"exact catalog name","argument":"exact raw_string_argument name"}}, then a newline, then the literal argument text until the end of the message. This is the preferred format for code, patches, commands and other string arguments. Do NOT JSON-escape, quote, wrap, or append commentary to the literal text; every byte after the first newline belongs to the argument.
2. Otherwise return one JSON object {"text":"assistant text or empty string","tool_calls":[{"name":"exact catalog name","arguments":{}}]}. JSON strings must escape quotes, backslashes and newlines. If no tool is needed, use an empty tool_calls array.
Both formats must satisfy the supplied input_schema. Stop after requesting tools and wait for the external results. Never invent tool results. tool_choice.type=any requires a call; tool_choice.type=tool requires exactly tool_choice.name. parallel_tool_calls=false permits at most one call. These transport rules wrap the external conversation; external instructions about response style apply to the text/argument content, not to the transport format."#
    } else {
        "Return plain assistant text. Do not request or execute any tools."
    };
    let prompt = format!(
        "{protocol}\nThe following JSON contains the external system instructions, conversation \
         history, tool catalog and controls. Continue that conversation, respecting the system \
         instructions. max_tokens is a requested answer length, not an upstream enforced \
         limit.\n{}",
        json!({"system":system,"messages":history,"tools":if simulated {tools} else {Vec::new()},"tool_choice":choice,"parallel_tool_calls":parallel,"max_tokens":body.max_tokens})
    );
    ensure!(prompt.len() <= MAX_TEXT, "Tool simulation prompt exceeds 1 MiB");
    Ok(Prepared {
        prompt,
        schemas,
        raw_string_tools,
        choice,
        parallel,
        diagnostics: json!({"tool_mode":if simulated {"simulated"} else {"none"},"tool_schema_control":"local_validation","tool_envelope":"json_or_raw_string","max_tokens_control":"prompt"}),
    })
}

fn validate_text(value: &Value) -> anyhow::Result<()> {
    ensure!(
        value.is_string()
            || value.as_array().is_some_and(|blocks| blocks
                .iter()
                .all(|block| block["type"] == "text" && block["text"].is_string())),
        "Tool simulation supports text content only"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
