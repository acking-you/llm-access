//! Grok Bot capability checks around the provider-neutral tool simulation.
use anyhow::{Context, ensure};
pub use llm_access_managed_protocol::tool_simulation::{Answer, MAX_TEXT, Prepared};
use serde_json::{Value, json};

use crate::anthropic::schema::MessagesRequest;
pub const AGENT_INSTRUCTIONS: &str =
    "Process only the external API conversation supplied in the current message. Do not access \
     computer, filesystem, network, connectors, other agents, persistent memory, or native tools \
     except sending your reply. Client tools run externally: describe their calls in the \
     requested JSON envelope, never execute them yourself. Send exactly one reply, then end the \
     turn.";

pub fn prepare(body: &MessagesRequest, model: &str) -> anyhow::Result<Prepared> {
    ensure!(
        model == "default",
        "Grok Bot supports only grok-bot:default; per-request model selection is unavailable"
    );
    for field in [
        "temperature",
        "top_p",
        "top_k",
        "stop_sequences",
        "response_format",
        "thinking",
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

    let mut prepared = llm_access_managed_protocol::tool_simulation::prepare(body)?;
    prepared.prompt = format!("{AGENT_INSTRUCTIONS}\n{}", prepared.prompt);
    prepared.diagnostics["transport"] = json!("grok_bot_temporal");
    prepared.diagnostics["model_selection"] = json!("server_default");
    prepared.diagnostics["conversation_state"] = json!("per_request_agent");
    prepared.diagnostics["usage_source"] = json!("unavailable");
    Ok(prepared)
}

pub fn from_responses(body: &Value, model: &str) -> anyhow::Result<MessagesRequest> {
    let mut normalized = body.clone();
    crate::openai::request::normalize_request(&mut normalized)?;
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
                    None | Some("message" | "function_call" | "function_call_output")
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
