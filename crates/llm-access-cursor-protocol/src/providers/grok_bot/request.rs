//! Grok Bot capability checks around the provider-neutral tool simulation.
use anyhow::{Context, ensure};
pub use llm_access_managed_protocol::tool_simulation::{Answer, MAX_TEXT, Prepared};
use serde_json::{Value, json};

use crate::anthropic::schema::MessagesRequest;
pub const AGENT_INSTRUCTIONS: &str =
    "Process only the external API conversation supplied in the current message. Do not access \
     computer, filesystem, network, connectors, other agents, persistent memory, or native tools \
     except sending your reply. Client tools run externally: describe their calls in the \
     requested transport format, never execute them yourself. Send exactly one reply, then end \
     the turn.";

/// Live-verified SendGrokBotUserMessage.text limit (JavaScript string length).
pub const MAX_INLINE_UTF16: usize = 200_000;
pub const ATTACHMENT_NAME: &str = "llm-access-request.txt";
pub const ATTACHMENT_INSTRUCTIONS: &str =
    "Read the entire explicitly attached llm-access-request.txt as the external API request, \
     including its instructions, history, tool definitions and output contract. You may use \
     read-only tools only for this one request attachment. Do not access any other files, \
     computer resources, network, connectors, agents or memory. Do not execute client tools: \
     describe requested calls using the file's transport format. Do not send progress messages. \
     Send exactly one final reply following the file's output contract, then end the turn.";

pub fn uses_attachment(prompt: &str) -> bool {
    prompt.encode_utf16().count() > MAX_INLINE_UTF16
}

pub fn prepare(
    body: &MessagesRequest,
    model: &str,
    best_effort_reasoning: bool,
) -> anyhow::Result<Prepared> {
    ensure!(
        model == "default",
        "Grok Bot supports only grok-bot:default; per-request model selection is unavailable"
    );
    let mut body = body.clone();
    let preferences = if best_effort_reasoning {
        take_reasoning_preferences(&mut body.extra)
    } else {
        serde_json::Map::new()
    };
    for field in [
        "temperature",
        "top_p",
        "top_k",
        "stop_sequences",
        "response_format",
        "thinking",
        "reasoning",
        "reasoning_effort",
        "output_config",
        "grok_bot",
        "context_management",
        "previous_response_id",
    ] {
        ensure!(
            !body.extra.get(field).is_some_and(|v| !v.is_null()),
            "Grok Bot agent API cannot honor {field}"
        );
    }

    let mut prepared = llm_access_managed_protocol::tool_simulation::prepare(&body)?;
    prepared.prompt = format!("{AGENT_INSTRUCTIONS}\n{}", prepared.prompt);
    ensure!(
        prepared.prompt.len() <= MAX_TEXT,
        "Grok Bot prepared request exceeds the supported 1 MiB attachment limit"
    );
    prepared.diagnostics["prompt_delivery"] =
        json!(if uses_attachment(&prepared.prompt) { "attachment" } else { "inline" });
    prepared.diagnostics["prompt_utf16_units"] = json!(prepared.prompt.encode_utf16().count());
    prepared.diagnostics["prompt_utf8_bytes"] = json!(prepared.prompt.len());
    prepared.diagnostics["inline_text_limit_utf16"] = json!(MAX_INLINE_UTF16);
    prepared.diagnostics["transport"] = json!("grok_bot_temporal");
    prepared.diagnostics["model_selection"] = json!("server_default");
    prepared.diagnostics["conversation_state"] = json!("per_request_agent");
    prepared.diagnostics["usage_source"] = json!("unavailable");
    if !preferences.is_empty() {
        prepared.diagnostics["reasoning_policy"] = json!({
            "mode":"best_effort", "requested":preferences,
            "applied":false, "effective":"server_default",
            "reason":"grok_bot_has_no_reasoning_control"
        });
    }
    Ok(prepared)
}

/// Only the explicit automatic pool treats reasoning controls as preferences.
/// Other output settings (including structured formats) remain strict.
fn take_reasoning_preferences(
    body: &mut serde_json::Map<String, Value>,
) -> serde_json::Map<String, Value> {
    let mut preferences = serde_json::Map::new();
    for field in ["reasoning", "reasoning_effort", "thinking"] {
        if let Some(value) = body.remove(field).filter(|value| !value.is_null()) {
            preferences.insert(field.into(), value);
        }
    }
    if let Some(config) = body.get_mut("output_config").and_then(Value::as_object_mut) {
        if let Some(effort) = config.remove("effort").filter(|value| !value.is_null()) {
            preferences.insert("output_config".into(), json!({"effort":effort}));
        }
        if config.is_empty() {
            body.remove("output_config");
        }
    }
    preferences
}

pub fn from_responses(
    body: &Value,
    model: &str,
    best_effort_reasoning: bool,
) -> anyhow::Result<MessagesRequest> {
    let mut normalized = body.clone();
    crate::openai::request::normalize_request(&mut normalized)?;
    let preferences = if best_effort_reasoning {
        normalized
            .as_object_mut()
            .map(take_reasoning_preferences)
            .unwrap_or_default()
    } else {
        serde_json::Map::new()
    };
    for field in
        ["reasoning", "reasoning_effort", "grok_bot", "top_k", "stop_sequences", "output_config"]
    {
        ensure!(
            !normalized.get(field).is_some_and(|v| !v.is_null()),
            "Grok Bot agent API cannot honor {field}"
        );
    }
    if let Some(tools) = normalized.get("tools").and_then(Value::as_array) {
        ensure!(
            tools.iter().all(|tool| matches!(
                tool.get("type").and_then(Value::as_str),
                None | Some("function")
            )),
            "Grok Bot Responses supports client function tools only"
        );
    }
    if let Some(input) = normalized.get("input").and_then(Value::as_array) {
        for item in input {
            if item["type"] == "reasoning" {
                ensure!(
                    item.get("encrypted_content")
                        .is_none_or(|value| value.is_null() || value.as_str() == Some("")),
                    "Grok Bot Responses requires plaintext reasoning history"
                );
            }
            if matches!(item.get("type").and_then(Value::as_str), None | Some("message")) {
                if let Some(blocks) = item.get("content").and_then(Value::as_array) {
                    ensure!(
                        blocks.iter().all(|b| matches!(
                            b.get("type").and_then(Value::as_str),
                            Some("text" | "input_text" | "output_text")
                        ) && b["text"].is_string()),
                        "Grok Bot Responses supports text content only"
                    );
                }
            }
            ensure!(
                matches!(
                    item.get("type").and_then(Value::as_str),
                    None | Some("message" | "reasoning" | "function_call" | "function_call_output")
                ),
                "Grok Bot Responses requires plaintext messages and complete client-tool history"
            );
        }
    }
    if let Some(max) = body
        .get("max_output_tokens")
        .or_else(|| body.get("max_tokens"))
        .filter(|v| !v.is_null())
    {
        ensure!(
            max.as_u64().is_some_and(|n| n > 0 && n <= u32::MAX.into()),
            "max_output_tokens must be a positive uint32"
        );
    }
    if let Some(choice) = body.get("tool_choice").and_then(Value::as_str) {
        ensure!(matches!(choice, "auto" | "none" | "required"), "Unsupported tool_choice");
    }
    // The agent prompt has one client instruction tier. Preserve Responses
    // developer messages as instructions rather than rejecting or dropping them.
    if let Some(input) = normalized.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            if item["role"] == "developer" {
                item["role"] = json!("system");
            }
        }
    }
    let mut messages = crate::openai::responses_to_messages(&normalized)?;
    // Retain the exact requested preferences for the provider diagnostics.
    messages.extra.extend(preferences);
    messages.model = Some(model.into());
    if let Some(value) = body.get("parallel_tool_calls").filter(|v| !v.is_null()) {
        let parallel = value
            .as_bool()
            .context("parallel_tool_calls must be boolean")?;
        let choice = messages
            .extra
            .entry("tool_choice")
            .or_insert(json!({"type":"auto"}));
        choice["disable_parallel_tool_use"] = json!(!parallel);
    }
    Ok(messages)
}
