//! Provider-neutral normalization of client instructions and harness
//! attribution.
//!
//! Call at JSON ingress, before session/cache identity or routing. Providers
//! and fallback attempts consume the resulting request; they must not
//! reimplement these rules. Only tool declarations identify the caller.
//! Conversation content, reasoning, tool calls and schemas are never rewritten.

use llm_access_harness::{self as harness, SystemSlot};
pub use llm_access_harness::{ClientHint, HarnessReport};
#[cfg(test)]
#[path = "client_instructions/tests.rs"]
mod harness_tests;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Retain only bounded, known client labels. Duplicate or non-ASCII values
/// cannot select a label. Never copy an arbitrary header into diagnostics.
pub fn client_hint(headers: &http::HeaderMap) -> Option<ClientHint> {
    ClientHint::read(|name| {
        let mut values = headers.get_all(name).iter();
        let value = values.next()?;
        if values.next().is_some() || value.as_bytes().len() > 1024 {
            return None;
        }
        value.to_str().ok()
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
/// Safe ingress diagnostics. Excludes prompts, tools and raw headers.
pub struct Normalization {
    /// Number of recognized client billing metadata lines removed.
    pub stripped_client_billing_metadata_lines: usize,
    /// Stored once at the top of Usage diagnostics, independent of body
    /// retention.
    #[serde(skip)]
    pub harness: HarnessReport,
}

impl Normalization {
    /// Whether the request needs reserialization before routing.
    pub fn changed(&self) -> bool {
        self.stripped_client_billing_metadata_lines > 0 || self.harness.bytes_before > 0
    }
}

/// Recreate the exact model-specific template only for a detail read. Older
/// records and future template versions intentionally have no preview.
pub fn preview(diagnostics: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Record<'a> {
        #[serde(borrow)]
        harness: Attribution<'a>,
    }
    #[derive(Deserialize)]
    struct Attribution<'a> {
        #[serde(borrow)]
        rewrite: Receipt<'a>,
    }
    #[derive(Deserialize)]
    struct Receipt<'a> {
        version: u8,
        model: &'a str,
        after: usize,
    }
    let receipt = serde_json::from_str::<Record<'_>>(diagnostics)
        .ok()?
        .harness
        .rewrite;
    harness::render_template(receipt.version, receipt.model)
        .filter(|text| text.len() == receipt.after)
}

/// Accept the instruction locations in Messages, Chat Completions and
/// Responses. Also handle the explicit envelope in Responses/Realtime WebSocket
/// frames.
pub fn normalize(request: &mut Value) -> Normalization {
    normalize_with_origin(request, false)
}

/// Clean billing telemetry on a trusted internal request without reclassifying
/// or redistilling names and instructions transformed by an upstream adapter.
pub fn normalize_internal(request: &mut Value) -> Normalization {
    normalize_with_origin(request, true)
}

fn normalize_with_origin(request: &mut Value, internal: bool) -> Normalization {
    let envelope = match request.get("type").and_then(Value::as_str) {
        Some("response.create") => Some("response"),
        Some("session.update") => Some("session"),
        _ => None,
    }
    .filter(|field| request.get(*field).is_some_and(Value::is_object))
    // An extra frame-shaped field on an HTTP request cannot substitute a
    // different catalog for its top-level tools or conversation.
    .filter(|_| ["tools", "messages", "input"].iter().all(|key| request.get(*key).is_none()));
    let mut analysis = if internal {
        harness::Analysis::inspect(&Value::Null)
    } else {
        harness::Analysis::inspect(
            envelope
                .and_then(|field| request.get(field))
                .unwrap_or(request),
        )
    };
    let removed = if let Some(inner) = envelope.and_then(|field| request.get_mut(field)) {
        // The inner catalog cannot authorize changes to outer instructions.
        let count = normalize_request(inner, &mut analysis);
        count + normalize_request(request, &mut harness::Analysis::inspect(&Value::Null))
    } else {
        normalize_request(request, &mut analysis)
    };
    if !internal && analysis.report.id == "unknown" {
        let inner = envelope
            .and_then(|field| request.get(field))
            .unwrap_or(request);
        let source = system_source(inner).or_else(|| envelope.and_then(|_| system_source(request)));
        let probe = source.is_some()
            && envelope.is_none()
            && analysis.report.reason == "no_match"
            && availability_probe(inner);
        analysis
            .report
            .observe_unknown(source, inner.get("model").and_then(Value::as_str), probe);
    }
    Normalization {
        stripped_client_billing_metadata_lines: removed,
        harness: if internal { HarnessReport::internal() } else { analysis.report },
    }
}

// No-tools requests already go through normal admission. Some SDKs also
// attach a dormant tool list to a one-message model check. Never grant an
// exception based on a library header, message size, or a substring alone.
fn availability_probe(request: &Value) -> bool {
    fn plain(v: &Value) -> Option<&str> {
        if let Some(text) = v.as_str() {
            return Some(text);
        }
        let [part] = v.as_array()?.as_slice() else { return None };
        if !matches!(part.get("type")?.as_str()?, "text" | "input_text") {
            return None;
        }
        part.get("text")?.as_str()
    }
    fn exact(text: &str, options: &[&str]) -> bool {
        text.len() <= 128
            && options.iter().any(|expected| {
                text.trim()
                    .trim_end_matches(['.', '!', '。', '！'])
                    .eq_ignore_ascii_case(expected)
            })
    }
    let responses = request.get("input").is_some();
    let (field, system) =
        if responses { ("input", "instructions") } else { ("messages", "system") };
    if request
        .get(if responses { "messages" } else { "input" })
        .is_some()
        || request
            .get(if responses { "system" } else { "instructions" })
            .is_some()
        || request.get("previous_response_id").is_some()
        || request.get("conversation").is_some()
        || request.get("prompt").is_some()
        || request
            .get("tool_choice")
            .is_some_and(|v| v != "none" && v["type"] != "none")
        || request
            .get("tools")
            .and_then(Value::as_array)
            .is_none_or(|tools| tools.len() > 8)
    {
        return false;
    }
    let Some(instruction) = request.get(system).and_then(plain) else { return false };
    if !exact(instruction, &[
        "You are a helpful assistant",
        "You are an AI assistant",
        "You are a helpful AI assistant",
        "You are a helpful chatbot",
        "Respond only with OK",
        "Reply only with OK",
        "Reply with exactly: OK",
        "Respond with pong",
        "Reply with pong",
        "请只回复OK",
        "只回复OK",
        "你是一个有帮助的助手",
    ]) {
        return false;
    }
    let user = match request.get(field) {
        Some(Value::String(input)) if responses => Some(input.as_str()),
        Some(Value::Array(items)) => match items.as_slice() {
            [item]
                if item["role"] == "user"
                    && item.get("type").is_none_or(|kind| kind == "message")
                    && item.get("tool_calls").is_none() =>
            {
                plain(&item["content"])
            },
            _ => None,
        },
        _ => None,
    };
    user.is_some_and(|text| {
        exact(text, &[
            "ping",
            "hi",
            "hello",
            "test",
            "ok",
            "say ok",
            "reply with ok",
            "reply only with ok",
            "reply with exactly: ok",
            "respond with ok",
            "respond only with ok",
            "1+1",
            "你好",
            "测试",
            "请回复OK",
            "请只回复OK",
            "只回复OK",
        ])
    })
}

// Only explicit system instructions count. Never search user text, tool
// results, developer-only messages, or nested metadata for prompt markers.
// This runs after removal of transport-only billing lines and before lowering.
fn system_source(request: &Value) -> Option<&'static str> {
    fn present(content: &Value) -> bool {
        let nonblank = |v: &Value| v.as_str().is_some_and(|s| !s.trim().is_empty());
        let part = |v: &Value| nonblank(v) || v.get("text").is_some_and(nonblank);
        content
            .as_array()
            .map_or_else(|| part(content), |parts| parts.iter().any(part))
    }
    for field in ["system", "instructions"] {
        if request.get(field).is_some_and(present) {
            return Some(field);
        }
    }
    for (field, source) in [("messages", "messages.system"), ("input", "input.system")] {
        if request
            .get(field)
            .and_then(Value::as_array)
            .is_some_and(|items| {
                items.iter().any(|item| {
                    item.get("role").and_then(Value::as_str) == Some("system")
                        && item.get("type").is_none_or(|kind| kind == "message")
                        && item.get("content").is_some_and(present)
                })
            })
        {
            return Some(source);
        }
    }
    None
}

fn normalize_request(request: &mut Value, analysis: &mut harness::Analysis) -> usize {
    let Some(root) = request.as_object_mut() else { return 0 };
    let mut removed = 0;
    for (field, slot) in
        [("system", SystemSlot::System), ("instructions", SystemSlot::Instructions)]
    {
        if let Some(content) = root.get_mut(field) {
            let (count, empty) = clean_content(content, analysis, Some(slot));
            removed += count;
            if empty {
                root.remove(field);
            }
        }
    }
    for field in ["messages", "input"] {
        if let Some(Value::Array(messages)) = root.get_mut(field) {
            let mut index = 0;
            let mut leading = true;
            messages.retain_mut(|message| {
                let at = index;
                index += 1;
                let role = message.get("role").and_then(Value::as_str);
                if field == "input"
                    && at == 0
                    && role == Some("developer")
                    && message
                        .get("type")
                        .is_some_and(|kind| kind == "additional_tools")
                {
                    return true;
                }
                if !matches!(role, Some("system" | "developer"))
                    || message.get("type").is_some_and(|kind| kind != "message")
                {
                    leading = false;
                    return true;
                }
                let slot = (leading && role == Some("system")).then_some(if field == "messages" {
                    SystemSlot::Message(at)
                } else {
                    SystemSlot::Input(at)
                });
                let Some(content) = message.get_mut("content") else { return true };
                let (count, empty) = clean_content(content, analysis, slot);
                removed += count;
                !empty
            });
        }
    }
    removed
}

fn clean_content(
    content: &mut Value,
    analysis: &mut harness::Analysis,
    system: Option<SystemSlot>,
) -> (usize, bool) {
    match content {
        Value::String(text) => {
            let removed = clean_text(text);
            if analysis.remove_banner(text, system, false) {
                return (removed, true);
            }
            analysis.rewrite(text, system, None);
            (removed, removed > 0 && text.trim().is_empty())
        },
        Value::Array(parts) => {
            let mut removed = 0;
            let owner = if system.is_some() && parts.len() > 1 {
                analysis.template_part(parts.iter().enumerate().filter_map(|(index, part)| {
                    if part.get("type").is_some_and(|t| t != "text" && t != "input_text") {
                        return None;
                    }
                    Some((index, part.get("text")?.as_str()?))
                }))
            } else {
                0
            };
            let mut discarded = false;
            let mut index = 0;
            parts.retain_mut(|part| {
                let at = index;
                index += 1;
                if part
                    .get("type")
                    .is_some_and(|kind| kind != "text" && kind != "input_text")
                {
                    return true;
                }
                let Some(Value::String(text)) = part.get_mut("text") else { return true };
                let count = clean_text(text);
                removed += count;
                if analysis.remove_banner(text, system, at < owner) {
                    discarded = true;
                    return false;
                }
                analysis.rewrite(text, system, Some(at));
                count == 0 || !text.trim().is_empty()
            });
            (removed, (discarded || removed > 0) && parts.is_empty())
        },
        _ => (0, false),
    }
}

fn clean_text(text: &mut String) -> usize {
    let is_metadata = |line: &str| {
        let line = line.trim_start();
        line.starts_with("x-anthropic-billing-header:")
            && ["cc_version=", "cc_entrypoint=", "cch="]
                .iter()
                .any(|field| line.contains(field))
    };
    let removed = text.lines().filter(|line| is_metadata(line)).count();
    if removed > 0 {
        // Preserve every other instruction byte, including CRLF/final newline.
        *text = text
            .split_inclusive('\n')
            .filter(|line| !is_metadata(line))
            .collect();
    }
    removed
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const BILLING: &str = "x-anthropic-billing-header: cc_version=2.1.153; cch=test;";

    #[test]
    fn normalizes_all_instruction_shapes_without_touching_conversation_or_tools() {
        let original = json!({
            "system":[{"type":"text","text":BILLING},
                {"type":"text","text":format!("Keep.\r\n  {BILLING}\r\n保留。\r\n"),"cache_control":{"type":"ephemeral"}},
                {"type":"image","source":{"data":BILLING}}],
            "instructions":format!("{BILLING}\nFollow instructions."),
            "messages":[{"role":"system","content":BILLING},
                {"role":"developer","content":[{"type":"text","text":format!("{BILLING}\nDeveloper.")}]},
                {"role":"user","content":BILLING},
                {"role":"assistant","content":[{"type":"tool_use","input":{"text":BILLING}},{"type":"thinking","thinking":BILLING,"signature":"sig"}]},
                {"role":"user","content":[{"type":"tool_result","content":BILLING}]}],
            "input":[{"type":"message","role":"developer","content":[{"type":"input_text","text":BILLING}]},
                {"type":"message","role":"user","content":BILLING},
                {"type":"function_call_output","role":"system","content":BILLING,"output":BILLING}],
            "tools":[{"name":"inspect","description":BILLING,"input_schema":{"type":"object"}}],
            "metadata":{"instructions":BILLING},"response":{"instructions":BILLING}
        });
        let mut value = original.clone();
        assert_eq!(normalize(&mut value).stripped_client_billing_metadata_lines, 6);
        assert_eq!(value["system"][0]["text"], "Keep.\r\n保留。\r\n");
        assert_eq!(value["system"][0]["cache_control"], original["system"][1]["cache_control"]);
        assert_eq!(value["system"][1], original["system"][2]);
        assert_eq!(value["instructions"], "Follow instructions.");
        assert_eq!(value["messages"][0]["content"][0]["text"], "Developer.");
        assert_eq!(
            value["messages"].as_array().expect("fixture array")[1..],
            original["messages"].as_array().expect("fixture array")[2..]
        );
        assert_eq!(
            value["input"].as_array().expect("fixture array")[..],
            original["input"].as_array().expect("fixture array")[1..]
        );
        for field in ["tools", "metadata", "response"] {
            assert_eq!(value[field], original[field]);
        }
        assert!(!normalize(&mut value).changed());
    }

    #[test]
    fn removes_metadata_only_instructions_and_handles_websocket_envelopes() {
        for system in [json!(BILLING), json!([{"type":"text","text":BILLING}])] {
            let mut value = json!({"system":system,"messages":[{"role":"user","content":"Hello"}]});
            assert!(normalize(&mut value).changed());
            assert!(value.get("system").is_none());
            assert_eq!(value["messages"][0]["content"], "Hello");
        }
        for (kind, field) in [("response.create", "response"), ("session.update", "session")] {
            let mut value = json!({"type":kind,field:{"instructions":format!("{BILLING}\nKeep.")}});
            assert!(normalize(&mut value).changed());
            assert_eq!(value[field]["instructions"], "Keep.");
        }
    }

    #[test]
    fn unrelated_quoted_or_invalid_shapes_are_preserved() {
        for text in [
            "x-anthropic-billing-header: documentation example",
            "Explain x-anthropic-billing-header: cc_version=2.1.153;",
            "> x-anthropic-billing-header: cch=example;",
            "Keep CRLF.\r\nKeep final newline.\r\n",
            "",
        ] {
            let mut value = json!({"system":text});
            assert!(!normalize(&mut value).changed());
            assert_eq!(value["system"], text);
        }
        for mut value in [Value::Null, json!([]), json!({"system":42,"messages":true})] {
            let original = value.clone();
            assert!(!normalize(&mut value).changed());
            assert_eq!(value, original);
        }
    }
}
