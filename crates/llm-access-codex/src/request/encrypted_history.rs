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
        let checkpoint = matches!(
            object.get("type").and_then(Value::as_str),
            Some("compaction" | "context_compaction")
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
