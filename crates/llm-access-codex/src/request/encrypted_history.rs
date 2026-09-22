//! Opt-in removal of opaque replay state at the request boundary.
use serde_json::{json, Map, Value};

/// Touch protocol items only: tool arguments/results and user text may contain
/// identically named application fields and must remain byte-for-byte values.
/// Reasoning/checkpoints cannot be replayed after losing their ciphertext, so
/// retain any readable summary as an assistant message instead of an invalid
/// item.
pub fn strip_encrypted_history(root: &mut Map<String, Value>) {
    let Some(Value::Array(items)) = root.get_mut("input") else {
        return;
    };
    items.retain_mut(|item| {
        let Some(object) = item.as_object_mut() else {
            return true;
        };
        let encrypted = object.remove("encrypted_content").is_some();
        // Current Codex also replays encrypted blocks inside tool results and
        // agent messages. Inspect only these protocol content arrays; never
        // recurse into tool arguments, JSON result text, or application data.
        let content_field = match object.get("type").and_then(Value::as_str) {
            Some("function_call_output" | "custom_tool_call_output") => Some("output"),
            Some("agent_message" | "message") => Some("content"),
            None if object.contains_key("role") => Some("content"),
            _ => None,
        };
        if let Some(field) = content_field {
            if let Some(Value::Array(parts)) = object.get_mut(field) {
                let original_len = parts.len();
                parts.retain(|part| {
                    part.get("type").and_then(Value::as_str) != Some("encrypted_content")
                });
                if parts.is_empty() && original_len > 0 {
                    if field == "output" {
                        // Keep the output and call_id paired with the call even
                        // when the operator removes its entire opaque payload.
                        object.insert(field.to_string(), Value::String(String::new()));
                    } else {
                        return false;
                    }
                }
            }
        }
        let checkpoint = matches!(
            object.get("type").and_then(Value::as_str),
            Some("compaction" | "compaction_summary" | "context_compaction")
        );
        if checkpoint
            || (encrypted && object.get("type").and_then(Value::as_str) == Some("reasoning"))
        {
            let content: Vec<_> = ["summary", "content"]
                .into_iter()
                .flat_map(|field| {
                    object
                        .get(field)
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                })
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .filter(|text| !text.is_empty())
                .map(|text| json!({"type":"output_text", "text":text}))
                .collect();
            if content.is_empty() {
                return false;
            }
            *item = json!({"type":"message", "role":"assistant", "content":content});
        }
        true
    });
}
