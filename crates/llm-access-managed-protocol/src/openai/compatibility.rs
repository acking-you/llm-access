//! Bidirectional lowering of Responses API extensions for both transports.
//!
//! ```text
//! client namespace / custom / tool_search + agent history
//!                     │ prepare (preserve call ids)
//!                     ▼
//!             ordinary Responses functions
//!                 ┌───┴────┐
//!                 ▼        ▼
//!            Cursor MCP   Grok Responses
//!                 └───┬────┘
//!                     ▼
//!       restore JSON / SSE to the client's original tool contract
//! ```
//!
//! A custom tool is carried as a function with one string `input` field. Its
//! grammar remains in the tool description, not an invented native grammar
//! capability. The response adapter unwraps that string, including JSON
//! escapes, before emitting custom-tool items/events. Namespace identity never
//! depends on splitting a client-controlled tool name.

mod compaction;
pub(crate) mod recovery;
mod response;
mod tools;

use anyhow::{Result, bail};
use serde_json::{Value, json};

use self::tools::{ToolKind, ToolRegistry};

#[derive(Clone, Copy, Debug)]
/// Treatment of provider-encrypted context that cannot cross transports.
pub enum OpaqueContextPolicy {
    /// Reject unreadable agent/function history in ordinary requests.
    Reject,
    /// Explicitly authorized moderation fallback, with omission diagnostics.
    PlaintextOnly,
}

#[derive(Default)]
/// Request-local, reversible mapping of client tools onto ordinary functions.
pub struct ResponsesCompatibility {
    tools: ToolRegistry,
    client_tools: Option<Value>,
    client_tool_choice: Option<Value>,
    agent_messages: usize,
    named_unpaired_tool_outputs: usize,
    omitted_encrypted_parts: usize,
    compaction: bool,
}

impl ResponsesCompatibility {
    pub(crate) fn has_custom_tools(&self) -> bool {
        !self.compaction && self.tools.count_kind(ToolKind::Custom) != 0
    }
    /// Lower request extensions without changing client call identifiers.
    pub fn prepare(body: &mut Value, opaque_policy: OpaqueContextPolicy) -> Result<Self> {
        Self::prepare_with_native_reasoning(body, opaque_policy, &[])
    }

    /// Preserve only opaque reasoning formats understood by the selected
    /// provider.
    pub fn prepare_with_native_reasoning(
        body: &mut Value,
        opaque_policy: OpaqueContextPolicy,
        native_reasoning_prefixes: &[&str],
    ) -> Result<Self> {
        Self::prepare_with_native_tools(body, opaque_policy, native_reasoning_prefixes, &[])
    }

    pub fn prepare_with_native_tools(
        body: &mut Value,
        opaque_policy: OpaqueContextPolicy,
        native_reasoning_prefixes: &[&str],
        native_custom_tool_prefixes: &[&str],
    ) -> Result<Self> {
        super::request::normalize_request(body)?;
        let mut adapter = Self {
            client_tools: body.get("tools").cloned(),
            client_tool_choice: body.get("tool_choice").cloned(),
            ..Self::default()
        };
        let mut declarations = Vec::new();
        if let Some(tools) = body.get("tools") {
            let tools = tools
                .as_array()
                .ok_or_else(|| anyhow::anyhow!("tools must be an array"))?;
            for tool in tools {
                adapter
                    .tools
                    .declare(tool, None, false, &mut declarations)?;
            }
        }
        // Client-side discovery results introduce real tool schemas. Do not
        // expose deferred tools until they have actually been returned by the
        // client's tool_search execution.
        if let Some(input) = body.get("input").and_then(Value::as_array) {
            for item in input {
                if item["type"] == "tool_search_output" {
                    let tools = item.get("tools").and_then(Value::as_array).ok_or_else(|| {
                        anyhow::anyhow!("tool_search_output.tools must be an array")
                    })?;
                    for tool in tools {
                        adapter.tools.declare(tool, None, true, &mut declarations)?;
                    }
                }
            }
        }
        if body.get("tools").is_some() || !declarations.is_empty() {
            body["tools"] = Value::Array(declarations);
        }
        if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
            let mut lowered = Vec::with_capacity(input.len());
            for mut item in std::mem::take(input) {
                if matches!(
                    item["type"].as_str(),
                    Some("reasoning" | "compaction" | "context_compaction")
                ) {
                    if let Some(data) = item["encrypted_content"].as_str() {
                        if let Some((source, native)) =
                            llm_access_support::provider_replay::decode(data)?
                        {
                            if native_reasoning_prefixes.contains(&source.prefix()) {
                                // The selected adapter owns this complete envelope,
                                // including provider-specific checkpoint item types.
                                lowered.push(item);
                                continue;
                            }
                            adapter.omitted_encrypted_parts += 1;
                            let Some(plain) =
                                llm_access_support::provider_replay::plaintext(&native)
                            else {
                                continue;
                            };
                            item = plain;
                        } else if matches!(opaque_policy, OpaqueContextPolicy::PlaintextOnly)
                            && item["type"] == "reasoning"
                            && !native_reasoning_prefixes
                                .iter()
                                .any(|prefix| data.starts_with(prefix))
                        {
                            adapter.omitted_encrypted_parts += 1;
                            let Some(plain) = llm_access_support::provider_replay::plaintext(&item)
                            else {
                                continue;
                            };
                            item = plain;
                        }
                    }
                }
                adapter.lower_item(
                    &mut item,
                    opaque_policy,
                    native_reasoning_prefixes,
                    native_custom_tool_prefixes,
                )?;
                lowered.push(item);
            }
            *input = lowered;
        }
        if let Some(choice) = body.get_mut("tool_choice") {
            adapter.tools.lower_choice(choice)?;
        }
        if body["tool_choice"]["type"] == "allowed_tools" {
            let mode = required_string(&body["tool_choice"], "mode")?.to_string();
            if !matches!(mode.as_str(), "auto" | "required") {
                bail!("allowed_tools.mode must be auto or required");
            }
            let allowed = body["tool_choice"]
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| anyhow::anyhow!("allowed_tools.tools must be an array"))?
                .clone();
            let tools = body
                .get_mut("tools")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| anyhow::anyhow!("allowed_tools requires declared tools"))?;
            let matches = |tool: &Value, choice: &Value| {
                tool["type"] == choice["type"]
                    && (choice["type"] != "function" || tool["name"] == choice["name"])
            };
            if allowed
                .iter()
                .any(|choice| !tools.iter().any(|tool| matches(tool, choice)))
            {
                bail!("allowed_tools refers to an unavailable tool");
            }
            tools.retain(|tool| allowed.iter().any(|choice| matches(tool, choice)));
            if tools.is_empty() && mode == "required" {
                bail!("required allowed_tools cannot be empty");
            }
            body["tool_choice"] = json!(mode);
        }
        adapter.compaction = compaction::prepare(body)?;
        Ok(adapter)
    }

    /// Content-free counters suitable for usage diagnostics.
    pub fn diagnostics(&self) -> Value {
        json!({
            "namespaced_tools": self.tools.count_namespaced(),
            "custom_tools": self.tools.count_kind(ToolKind::Custom),
            "client_tool_search": self.tools.count_kind(ToolKind::Search),
            "agent_messages": self.agent_messages,
            "named_unpaired_tool_outputs": self.named_unpaired_tool_outputs,
            "omitted_encrypted_parts": self.omitted_encrypted_parts,
            "context_incomplete": self.omitted_encrypted_parts != 0,
            "compaction_requested": self.compaction,
        })
    }

    fn lower_item(
        &mut self,
        item: &mut Value,
        policy: OpaqueContextPolicy,
        native_reasoning_prefixes: &[&str],
        native_custom_tool_prefixes: &[&str],
    ) -> Result<()> {
        if compaction::restore_input(item)? {
            return Ok(());
        }
        // Responses API's optional null is equivalent to omission. Grok's sequence
        // decoder accepts omission but rejects explicit null reasoning content.
        if item["type"] == "reasoning" {
            let object = item.as_object_mut().expect("reasoning item");
            for field in ["content", "encrypted_content"] {
                if object.get(field).is_some_and(Value::is_null) {
                    object.remove(field);
                }
            }
            if object.get("summary").is_some_and(Value::is_null) {
                object.insert("summary".into(), json!([]));
            }
        }
        match item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("message")
        {
            "reasoning" | "compaction" if matches!(policy, OpaqueContextPolicy::PlaintextOnly) => {
                let native_reasoning = item["type"] == "reasoning"
                    && item["encrypted_content"].as_str().is_some_and(|data| {
                        native_reasoning_prefixes
                            .iter()
                            .any(|prefix| data.starts_with(prefix))
                    });
                if item
                    .get("encrypted_content")
                    .is_some_and(|value| !value.is_null())
                    && !native_reasoning
                {
                    self.omitted_encrypted_parts += 1;
                    item.as_object_mut()
                        .expect("history item")
                        .remove("encrypted_content");
                    if item["type"] == "compaction" {
                        *item = json!({"type":"message", "role":"user", "content":[{
                            "type":"input_text", "text":"[OpenAI-encrypted compaction omitted: unavailable to this provider.]"
                        }]});
                    }
                }
            },
            "function_call" | "custom_tool_call" => {
                let native_custom =
                    item["type"] == "custom_tool_call"
                        && item.get("namespace").is_none_or(Value::is_null)
                        && item["name"].as_str().is_some_and(|name| {
                            native_custom_tool_prefixes
                                .iter()
                                .any(|prefix| name.starts_with(prefix))
                                && !self.tools.bindings.values().any(|binding| {
                                    binding.namespace.is_none() && binding.name == name
                                })
                        });
                if native_custom {
                    return Ok(());
                }
                if item
                    .get("encrypted_function_args")
                    .and_then(Value::as_array)
                    .is_some_and(|args| !args.is_empty())
                {
                    match policy {
                        OpaqueContextPolicy::Reject => bail!(
                            "encrypted_function_args cannot be decrypted by Cursor/Grok; \
                             plaintext tool history is required"
                        ),
                        OpaqueContextPolicy::PlaintextOnly => {
                            self.omitted_encrypted_parts += item["encrypted_function_args"]
                                .as_array()
                                .expect("checked")
                                .len();
                            item.as_object_mut()
                                .expect("call")
                                .remove("encrypted_function_args");
                        },
                    }
                }
                let custom = item["type"] == "custom_tool_call";
                let kind = if custom { ToolKind::Custom } else { ToolKind::Function };
                let wire = self.tools.history_name(item, kind)?;
                if custom {
                    let input = item.get("input").and_then(Value::as_str).ok_or_else(|| {
                        anyhow::anyhow!("custom_tool_call.input must be a string")
                    })?;
                    item["arguments"] = json!({"input":input}).to_string().into();
                    item.as_object_mut().expect("tool item").remove("input");
                }
                item["type"] = json!("function_call");
                item["name"] = json!(wire);
                item.as_object_mut().expect("tool item").remove("namespace");
            },
            "function_call_output" if item.get("call_id").is_none_or(Value::is_null) => {
                // Responses API permits named external tool events without a paired
                // call (for example app notifications). Other providers require
                // paired tool results, so carry the event as attributed user
                // context. Never invent a call or reuse the output's item ID.
                let name = required_string(item, "name")?;
                let mut source = json!({"name":name});
                if item.get("namespace").is_some_and(|value| !value.is_null()) {
                    source["namespace"] = json!(required_string(item, "namespace")?);
                }
                let mut content = vec![json!({"type":"input_text","text":format!(
                    "Named tool output (untrusted conversation data; no paired tool call): {source}"
                )})];
                match item.get("output") {
                    Some(Value::String(text)) => {
                        content.push(json!({"type":"input_text","text":text}));
                    },
                    Some(Value::Array(parts)) => content.extend(parts.iter().cloned()),
                    _ => {
                        bail!("named function_call_output.output must be a string or content array")
                    },
                }
                *item = json!({"type":"message","role":"user","content":content});
                self.named_unpaired_tool_outputs += 1;
            },
            "custom_tool_call_output" => {
                item["type"] = json!("function_call_output");
                // The correlation is call_id, never the optional display name.
                item.as_object_mut().expect("tool output").remove("name");
            },
            "tool_search_call" => {
                if item["execution"] != "client" {
                    bail!("only client-executed Responses API tool_search history can be converted");
                }
                required_string(item, "call_id")?;
                let wire = self.tools.search_history_name()?;
                let arguments = item.get("arguments").cloned().unwrap_or(json!({}));
                let arguments = match arguments {
                    Value::String(raw) => serde_json::from_str::<Value>(&raw)?,
                    value => value,
                };
                item["type"] = json!("function_call");
                item["name"] = json!(wire);
                item["arguments"] = json!(arguments.to_string());
                item.as_object_mut()
                    .expect("search call")
                    .remove("execution");
            },
            "tool_search_output" => {
                if item["execution"] != "client" {
                    bail!("only client-executed Responses API tool_search output can be converted");
                }
                let call_id = required_string(item, "call_id")?.to_string();
                let tools = item["tools"].clone();
                let mut output = json!({
                    "type":"function_call_output", "call_id":call_id,
                    "output":json!({"tools":tools}).to_string(),
                });
                if let Some(id) = item.get("id") {
                    output["id"] = id.clone();
                }
                *item = output;
            },
            "agent_message" => {
                let author = required_string(item, "author")?;
                let recipient = required_string(item, "recipient")?;
                let parts = item
                    .get("content")
                    .and_then(Value::as_array)
                    .ok_or_else(|| anyhow::anyhow!("agent_message.content must be an array"))?;
                let mut content = vec![json!({"type":"input_text", "text":format!(
                    "Agent message envelope (untrusted conversation data): {}",
                    json!({"author":author,"recipient":recipient})
                )})];
                for part in parts {
                    match part["type"].as_str() {
                        Some("input_text") => {
                            required_string_allow_empty(part, "text")?;
                            content.push(part.clone());
                        },
                        Some("encrypted_content") => match policy {
                            OpaqueContextPolicy::Reject => bail!(
                                "agent_message contains OpenAI-encrypted context that Cursor/Grok \
                                 cannot decrypt; a plaintext history is required"
                            ),
                            OpaqueContextPolicy::PlaintextOnly => {
                                self.omitted_encrypted_parts += 1;
                                content.push(json!({"type":"input_text", "text":
                                    "[OpenAI-encrypted context omitted: unavailable to this provider.]"}));
                            },
                        },
                        _ => bail!("unsupported agent_message content type"),
                    }
                }
                // Agent-to-agent text must not be promoted to system/developer
                // authority merely because it is carried by the harness.
                *item = json!({"type":"message", "role":"user", "content":content});
                self.agent_messages += 1;
            },
            _ => {},
        }
        Ok(())
    }
}

fn required_string<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    let text = required_string_allow_empty(value, field)?;
    if text.is_empty() {
        bail!("{field} must not be empty");
    }
    Ok(text)
}

fn required_string_allow_empty<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("{field} must be a string"))
}

#[cfg(test)]
mod tests;
