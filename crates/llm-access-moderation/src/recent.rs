//! Shared live keyword/reviewer window. Forensic readback continues to use
//! the complete stored request. This module never mutates that request.

use serde_json::Value;

use super::{collect_content_text, collect_request_items, is_trusted_message_role};

/// Number of recent text-bearing, untrusted envelopes. Tool-only chains keep
/// the latest user instruction in one of these slots.
pub const LIMIT: usize = 4;

fn from_tool(value: &Value) -> bool {
    value
        .get("role")
        .and_then(Value::as_str)
        .is_some_and(|role| role.trim().eq_ignore_ascii_case("tool"))
        || value
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| {
                matches!(kind, "tool_result" | "tool_output") || kind.ends_with("_call_output")
            })
}

fn intent(content: &Value) -> bool {
    match content {
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(parts) => parts.iter().any(intent),
        Value::Object(_) => {
            matches!(content["type"].as_str(), Some("text" | "input_text" | "output_text"))
                && content["text"]
                    .as_str()
                    .is_some_and(|t| !t.trim().is_empty())
        },
        _ => false,
    }
}

fn select<T>(
    newest: impl Iterator<Item = T>,
    inspect: impl Fn(&T, bool) -> Option<(String, bool)>,
) -> Vec<(T, String)> {
    let mut window = Vec::with_capacity(LIMIT);
    let mut has_intent = false;
    for item in newest {
        let full = window.len() == LIMIT;
        if full && has_intent {
            break;
        }
        let Some((text, user)) = inspect(&item, full) else { continue };
        if text.is_empty() {
            continue;
        }
        if full {
            // Only an actual instruction can displace the oldest result.
            if !user {
                continue;
            }
            window.pop();
        }
        has_intent |= user;
        window.push((item, text));
    }
    window.reverse();
    window
}

fn join<T>(window: Vec<(T, String)>) -> String {
    let mut text = String::new();
    for (_, entry) in window {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&entry);
    }
    text
}

/// Already decoded Messages requests. This avoids reserializing images and
/// old results just to select the last few text messages.
pub fn messages<'a>(messages: impl DoubleEndedIterator<Item = (&'a str, &'a Value)>) -> String {
    join(select(messages.rev(), |(role, content), only_user| {
        if is_trusted_message_role(role) {
            return None;
        }
        let user = !role.trim().eq_ignore_ascii_case("tool") && intent(content);
        if only_user && !user {
            return None;
        }
        let mut text = String::new();
        collect_content_text(content, &mut text);
        Some((text, user))
    }))
}

fn items(body: &Value) -> Vec<(&Value, String)> {
    fn source(value: &Value) -> &[Value] {
        match value {
            Value::Array(items) => items.as_slice(),
            _ => std::slice::from_ref(value),
        }
    }
    let items = ["messages", "input"]
        .into_iter()
        .filter_map(|name| body.get(name))
        .flat_map(source)
        .rev();
    select(items, |item, only_user| {
        let role = item.get("role").and_then(Value::as_str).unwrap_or_default();
        if is_trusted_message_role(role) {
            return None;
        }
        let user = !from_tool(item) && intent(item.get("content").unwrap_or(item));
        if only_user && !user {
            return None;
        }
        let mut text = String::new();
        collect_request_items(item, &mut text);
        Some((text, user))
    })
}

/// Apply the same window to Messages and Responses before live matching.
pub fn request(body: &Value) -> String {
    if body.get("messages").is_none() && body.get("input").is_none() {
        return super::extract_moderation_text(body);
    }
    join(items(body))
}

/// Text from the matched envelopes, tagged for the second-stage reviewer.
pub enum Evidence {
    /// Text supplied as user content or by an unknown role.
    User(String),
    /// Execution output, kept distinct from user instructions.
    Tool(String),
}

/// Reuse the live matcher's field allowlist and opaque data filter. A mixed
/// Messages envelope may contain both tool results and a new user instruction.
pub fn evidence(body: &Value) -> Vec<Evidence> {
    let mut result = Vec::new();
    for (item, text) in items(body) {
        if from_tool(item) {
            result.push(Evidence::Tool(text));
            continue;
        }
        let content = item.get("content");
        let parts = content.and_then(Value::as_array);
        if let Some(parts) = parts.filter(|parts| parts.iter().any(from_tool)) {
            let mut instruction = String::new();
            for part in parts {
                if from_tool(part) {
                    let mut output = String::new();
                    collect_content_text(part, &mut output);
                    if !output.is_empty() {
                        result.push(Evidence::Tool(output));
                    }
                } else {
                    collect_content_text(part, &mut instruction);
                }
            }
            if !instruction.is_empty() {
                result.push(Evidence::User(instruction));
            }
        } else if content.is_some_and(from_tool) {
            result.push(Evidence::Tool(text));
        } else {
            result.push(Evidence::User(text));
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn recent_text_only_across_messages_and_responses() {
        let data = json!({"messages":[
            {"role":"user","content":"obsolete"},
            {"role":"user","content":"one"},
            {"role":"assistant","content":"generated"},
            {"role":"system","content":"trusted"},
            {"role":"user","content":"two"},
            {"role":"user","content":[{"type":"tool_result","content":"three"}]},
            {"role":"user","content":[{"type":"text","text":"four"}]},
            {"role":"user","content":[{"type":"image","source":{"data":"opaque"}}]},
            {"role":"user","content":"  "},
            {"role":"developer","content":"trusted"}
        ]});
        let expected = "one\ntwo\nthree\nfour";
        assert_eq!(request(&data), expected);
        assert_eq!(
            messages(
                data["messages"]
                    .as_array()
                    .expect("fixture messages")
                    .iter()
                    .map(|m| (m["role"].as_str().expect("role"), &m["content"]))
            ),
            expected
        );
        assert_eq!(items(&data).len(), LIMIT);
        assert!(super::super::extract_moderation_text(&data).contains("obsolete"));
        assert_eq!(request(&json!({"input":"one"})), "one");
        assert_eq!(request(&json!({"input":data["messages"]})), expected);
    }

    #[test]
    fn bare_results_and_tool_roles_never_displace_user_evidence() {
        let data = json!({"input":[
            {"content":"intent"},
            {"role":"tool","content":"obsolete"},
            {"type":"tool_result","content":"r1"},
            {"type":"function_call_output","output":"r2"},
            {"role":"tool","content":"r3"}
        ]});
        assert_eq!(request(&data), "intent\nr1\nr2\nr3");
        assert!(matches!(&evidence(&data)[..],
            [Evidence::User(u), Evidence::Tool(a), Evidence::Tool(b), Evidence::Tool(c)]
            if (u.as_str(),a.as_str(),b.as_str(),c.as_str())==("intent","r1","r2","r3")));
    }

    #[test]
    fn long_tool_chain_cannot_evict_latest_user_or_current_batch() {
        let mut list = vec![
            json!({"role":"user","content":"prior"}),
            json!({"role":"user","content":"current intent"}),
        ];
        list.extend(
            (0..20).map(|n| json!({"type":"function_call_output","output":format!("tool{n}")})),
        );
        list.push(json!({"role":"user","content":[{"type":"tool_result","content":"a"},{"type":"tool_result","content":"b"}]}));
        let body = json!({"input":list});
        assert_eq!(request(&body), "current intent\ntool18\ntool19\na\nb");
        assert_eq!(items(&body).len(), LIMIT);
    }
}
