//! Remove provider-specific client telemetry from instruction fields.
use llm_access_managed_protocol::anthropic::schema::MessagesRequest;
use serde_json::Value;

/// Claude Code's billing line is transport metadata for Anthropic. Forwarding
/// it as a Cloud Code instruction produces a generic RESOURCE_EXHAUSTED even
/// for a five-token prompt. Match the existing Kiro boundary: remove only a
/// recognized standalone metadata line, never user/tool/assistant content.
pub(super) fn normalize(body: &mut MessagesRequest) -> usize {
    let mut removed = 0;
    if let Some(system) = body.extra.get_mut("system") {
        let (count, empty) = clean_content(system);
        removed += count;
        if empty {
            body.extra.remove("system");
        }
    }
    body.messages.retain_mut(|message| {
        if !matches!(message.role.as_str(), "system" | "developer") {
            return true;
        }
        let (count, empty) = clean_content(&mut message.content);
        removed += count;
        !empty
    });
    removed
}

fn clean_content(content: &mut Value) -> (usize, bool) {
    match content {
        Value::String(text) => {
            let removed = clean_text(text);
            (removed, removed > 0 && text.trim().is_empty())
        },
        Value::Array(parts) => {
            let mut removed = 0;
            parts.retain_mut(|part| {
                if part["type"] != "text" {
                    return true;
                }
                let Some(Value::String(text)) = part.get_mut("text") else { return true };
                let count = clean_text(text);
                removed += count;
                count == 0 || !text.trim().is_empty()
            });
            (removed, removed > 0 && parts.is_empty())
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
        // Preserve all other bytes, including CRLF and the final newline.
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
    fn removes_only_client_metadata_from_instruction_fields() {
        let original = json!({
            "model":"gemini-3.8-flash-tiered",
            "system":[
                {"type":"text","text":BILLING,"cache_control":{"type":"ephemeral"}},
                {"type":"text","text":format!("Keep this.\r\n  {BILLING}\r\n保留这行。\r\n"),"cache_control":{"type":"ephemeral"}},
                {"type":"image","source":{"data":BILLING}}
            ],
            "messages":[
                {"role":"system","content":BILLING},
                {"role":"developer","content":[{"type":"text","text":format!("{BILLING}\nKeep developer instructions.")}]},
                {"role":"user","content":BILLING},
                {"role":"assistant","content":[{"type":"tool_use","id":"c","name":"inspect","input":{"text":BILLING}},{"type":"thinking","thinking":BILLING,"signature":"sig"}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":BILLING}]}
            ],
            "tools":[{"name":"inspect","description":BILLING,"input_schema":{"type":"object"}}]
        });
        let mut body: MessagesRequest = serde_json::from_value(original.clone()).unwrap();
        assert_eq!(normalize(&mut body), 4);
        assert_eq!(body.extra["system"][0]["text"], "Keep this.\r\n保留这行。\r\n");
        assert_eq!(body.extra["system"][0]["cache_control"], json!({"type":"ephemeral"}));
        assert_eq!(body.extra["system"][1], original["system"][2]);
        assert_eq!(body.messages[0].content[0]["text"], "Keep developer instructions.");
        for (index, message) in body.messages[1..].iter().enumerate() {
            assert_eq!(serde_json::to_value(message).unwrap(), original["messages"][index + 2]);
        }
        assert_eq!(body.extra["tools"], original["tools"]);
        assert_eq!(normalize(&mut body), 0);
    }

    #[test]
    fn handles_string_and_array_metadata_only_systems_without_empty_parts() {
        for system in [json!(BILLING), json!([{"type":"text","text":BILLING}])] {
            let mut body: MessagesRequest = serde_json::from_value(json!({
                "model":"gemini-3.8-flash-tiered","system":system,
                "messages":[{"role":"user","content":"Hello"}]
            }))
            .unwrap();
            assert_eq!(normalize(&mut body), 1);
            assert!(!body.extra.contains_key("system"));
            assert_eq!(body.messages[0].content, "Hello");
        }
    }

    #[test]
    fn unrelated_or_quoted_header_text_is_unchanged() {
        for text in [
            "x-anthropic-billing-header: documentation example",
            "Explain x-anthropic-billing-header: cc_version=2.1.153;",
            "```x-anthropic-billing-header: cc_version=2.1.153;```",
            "Keep CRLF.\r\nKeep final newline.\r\n",
            "",
        ] {
            let mut body: MessagesRequest = serde_json::from_value(json!({"system":text})).unwrap();
            assert_eq!(normalize(&mut body), 0);
            assert_eq!(body.extra["system"], text);
        }
    }
}
