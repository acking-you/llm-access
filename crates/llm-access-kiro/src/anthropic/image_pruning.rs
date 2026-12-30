//! Opt-in removal of older image blocks before provider selection.
//!
//! Text, documents, message order, tool calls and tool-result identities remain
//! intact. Only image blocks in user content and tool-result content are
//! visited.

use serde::Serialize;
use serde_json::{json, Value};

pub const MAX_RETAINED_IMAGES: usize = 10;
const MAX_CONTENT_DEPTH: usize = 32;
const OMITTED_IMAGE: &str = "[Older image omitted by key policy.]";

#[derive(Debug, Clone, Serialize)]
pub struct ImagePruningReport {
    pub version: u8,
    pub image_limit: usize,
    pub byte_limit: usize,
    pub input_images: usize,
    pub retained_images: usize,
    pub removed_images: usize,
    pub before_bytes: usize,
    pub after_bytes: usize,
    pub within_budget: bool,
}

impl ImagePruningReport {
    pub fn changed(&self) -> bool {
        self.removed_images > 0
    }
}

/// Keep the most recent images across the entire request, then remove more
/// older images if necessary to fit the serialized forwarding budget. If text
/// and protected non-image content alone exceed the budget, leave them intact;
/// the existing request-size validator still rejects that request.
pub fn prune_request(
    body: &mut Value,
    before_bytes: usize,
    byte_limit: usize,
) -> ImagePruningReport {
    prune_with_original(body, before_bytes, byte_limit, |_| {})
}

/// Inspect the original image-bearing prefix once, without cloning the body
/// or serializing text-only requests for the handoff.
pub fn prune_with_original(
    body: &mut Value,
    before_bytes: usize,
    byte_limit: usize,
    inspect: impl FnOnce(&Value),
) -> ImagePruningReport {
    let input_images = body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "user")
        .map(|message| count_content(&message["content"], false, 0))
        .sum::<usize>();
    if input_images > 0 {
        inspect(body);
    }
    let mut retained_images = input_images.min(MAX_RETAINED_IMAGES);
    remove_oldest(body, input_images.saturating_sub(retained_images));
    let mut after_bytes =
        if retained_images < input_images { encoded_len(body) } else { before_bytes };
    while after_bytes > byte_limit && retained_images > 0 {
        remove_oldest(body, 1);
        retained_images -= 1;
        after_bytes = encoded_len(body);
    }
    ImagePruningReport {
        version: 1,
        image_limit: MAX_RETAINED_IMAGES,
        byte_limit,
        input_images,
        retained_images,
        removed_images: input_images - retained_images,
        before_bytes,
        after_bytes,
        within_budget: after_bytes <= byte_limit,
    }
}

fn encoded_len(value: &Value) -> usize {
    serde_json::to_vec(value).expect("JSON request").len()
}

fn parsed_content(value: &Value) -> Option<Value> {
    super::converter::parse_stringified_tool_result_content(Some(value))
}

fn count_content(value: &Value, stringified: bool, depth: usize) -> usize {
    if depth > MAX_CONTENT_DEPTH {
        return 0;
    }
    match value {
        Value::Array(items) => items
            .iter()
            .map(|item| count_content(item, false, depth + 1))
            .sum(),
        Value::Object(block) => match block.get("type").and_then(Value::as_str) {
            Some("image") => 1,
            Some("tool_result") => block
                .get("content")
                .map_or(0, |content| count_content(content, true, depth + 1)),
            _ => 0,
        },
        Value::String(_) if stringified => {
            parsed_content(value).map_or(0, |parsed| count_content(&parsed, false, depth + 1))
        },
        _ => 0,
    }
}

fn remove_oldest(body: &mut Value, mut remaining: usize) {
    if remaining == 0 {
        return;
    }
    if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
        for message in messages {
            if message["role"] != "user" {
                continue;
            }
            if let Some(content) = message.get_mut("content") {
                remove_content(content, false, 0, &mut remaining);
            }
            if remaining == 0 {
                break;
            }
        }
    }
    debug_assert_eq!(remaining, 0, "the counted image blocks must be removable");
}

fn placeholder() -> Value {
    json!({"type": "text", "text": OMITTED_IMAGE})
}

fn remove_content(value: &mut Value, stringified: bool, depth: usize, remaining: &mut usize) {
    if *remaining == 0 || depth > MAX_CONTENT_DEPTH {
        return;
    }
    if stringified && value.is_string() {
        if let Some(mut parsed) = parsed_content(value) {
            let before = *remaining;
            remove_content(&mut parsed, false, depth + 1, remaining);
            if *remaining < before {
                *value = Value::String(serde_json::to_string(&parsed).expect("JSON tool result"));
            }
        }
        return;
    }
    match value {
        Value::Array(items) => {
            let before = *remaining;
            items.retain_mut(|item| {
                if *remaining > 0 && depth < MAX_CONTENT_DEPTH && item["type"] == "image" {
                    *remaining -= 1;
                    false
                } else {
                    remove_content(item, false, depth + 1, remaining);
                    true
                }
            });
            if items.is_empty() && *remaining < before {
                items.push(placeholder());
            }
        },
        Value::Object(block) => match block.get("type").and_then(Value::as_str) {
            Some("image") => {
                *remaining -= 1;
                *value = placeholder();
            },
            Some("tool_result") => {
                if let Some(content) = block.get_mut("content") {
                    remove_content(content, true, depth + 1, remaining);
                }
            },
            _ => {},
        },
        _ => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image(id: usize) -> Value {
        json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":format!("image-{id}")}})
    }

    #[test]
    fn keeps_latest_ten_across_history_and_stringified_tool_results() {
        let mut messages = Vec::new();
        for id in 0..12 {
            messages.push(json!({"role":"user","content":[image(id)]}));
            messages.push(json!({"role":"assistant","content":"answer"}));
        }
        messages.push(json!({"role":"assistant","content":[{"type":"tool_use","id":"tool-1","name":"read","input":{"example":image(999)}}]}));
        messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-1","content":serde_json::to_string(&vec![image(12),json!({"type":"text","text":"tool text"})]).expect("image pruning fixture")},{"type":"text","text":"Keep user text"}]}));
        let mut body = json!({"system":"Keep instructions","tools":[{"example":image(999)}],"messages":messages});
        let report = prune_request(&mut body, 10000, usize::MAX);
        assert_eq!(report.input_images, 13);
        assert_eq!(report.removed_images, 3);
        assert_eq!(report.retained_images, 10);
        assert_eq!(
            body["messages"]
                .as_array()
                .expect("image pruning fixture")
                .len(),
            26
        );
        for index in [0, 2, 4] {
            assert_eq!(body["messages"][index]["content"][0]["text"], OMITTED_IMAGE);
        }
        assert_eq!(body["messages"][6]["content"][0], image(3));
        assert_eq!(body["messages"][24]["content"][0]["id"], "tool-1");
        assert_eq!(body["messages"][25]["content"][0]["tool_use_id"], "tool-1");
        assert_eq!(body["messages"][25]["content"][1]["text"], "Keep user text");
        let content: Value = serde_json::from_str(
            body["messages"][25]["content"][0]["content"]
                .as_str()
                .expect("image pruning fixture"),
        )
        .expect("image pruning fixture");
        assert_eq!(content[0], image(12));
        assert_eq!(content[1]["text"], "tool text");
        assert_eq!(body["tools"][0]["example"], image(999));
    }

    #[test]
    fn snapshot_only_sees_original_image_requests() {
        let mut plain = serde_json::json!({"messages":[{"role":"user","content":"text"}]});
        prune_with_original(&mut plain, 1, 1, |_| panic!("no images to capture"));
        let mut data =
            serde_json::json!({"messages":[{"role":"user","content":[image(1),image(2)]}]});
        let mut seen = 0;
        let report = prune_with_original(&mut data, 1024, 1, |v| {
            seen = v["messages"][0]["content"]
                .as_array()
                .expect("image blocks")
                .len();
            assert_eq!(v["messages"][0]["content"][0]["type"], "image");
        });
        assert_eq!(seen, 2);
        assert_eq!(report.removed_images, 2);
    }

    #[test]
    fn drops_additional_old_images_for_bytes_but_never_discards_text() {
        let mut body = json!({"messages":[{"role":"user","content":[image(1),image(2),{"type":"text","text":"Keep text"}]}]});
        let mut expected = body.clone();
        expected["messages"][0]["content"]
            .as_array_mut()
            .expect("image pruning fixture")
            .remove(0);
        let budget = encoded_len(&expected);
        let before = encoded_len(&body);
        let report = prune_request(&mut body, before, budget);
        assert_eq!(report.removed_images, 1);
        assert!(report.within_budget);
        assert_eq!(body, expected);
        let report = prune_request(&mut body, budget, 1);
        assert_eq!(report.retained_images, 0);
        assert!(!report.within_budget);
        assert_eq!(body["messages"][0]["content"][0]["text"], "Keep text");
    }

    #[test]
    fn ordinary_text_and_unchanged_stringified_content_are_untouched() {
        let mut body = json!({"messages":[{"role":"user","content":"{\"type\":\"image\",\"source\":{}}"},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"[ {\"type\": \"text\", \"text\": \"result\"} ]"}]}]});
        body["messages"][1]["content"]
            .as_array_mut()
            .expect("content")
            .push(json!({"type":"tool_result","tool_use_id":"opaque","content":"[{\"type\":\"image\"},{\"type\":\"metadata\",\"info\":\"opaque text\"}]"}));
        let original = body.clone();
        let report = prune_request(&mut body, 500, 1);
        assert!(!report.changed());
        assert!(!report.within_budget);
        assert_eq!(body, original);
    }
}
