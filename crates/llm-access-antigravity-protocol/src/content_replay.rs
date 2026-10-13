//! Preserve signed native parts, including signatures attached to ordinary
//! text. Messages has no signature field on text blocks; its opaque reasoning
//! block carries the original model turn while visible blocks remain ordinary
//! content.
use std::collections::HashMap;

use base64::Engine;
use serde_json::{Value, json};

pub(super) const PREFIX: &str = "ag_content_v1:";
const MAX_ENCODED_BYTES: usize = 24 * 1024 * 1024;

#[derive(Default)]
pub(super) struct Replay {
    pub parts: Vec<Value>,
    pub call_ids: Vec<String>,
    pub visible_parts: usize,
}

impl Replay {
    pub fn block(&self) -> Option<Value> {
        // Tool-only signatures already have the smaller ag_call_v1 envelope.
        self.parts
            .iter()
            .any(|part| part.get("functionCall").is_none() && part["thoughtSignature"].is_string())
            .then(|| {
                let encoded = base64::engine::general_purpose::STANDARD
                    .encode(json!({"parts":self.parts,"call_ids":self.call_ids,"visible_parts":self.visible_parts}).to_string());
                json!({"type":"redacted_thinking","data":format!("{PREFIX}{encoded}")})
            })
    }
}

pub(super) fn decode(content: &Value) -> anyhow::Result<Option<Replay>> {
    let mut found = None;
    for block in content.as_array().into_iter().flatten() {
        if !matches!(block["type"].as_str(), Some("thinking" | "redacted_thinking")) {
            continue;
        }
        let Some(raw) = block
            .get("data")
            .or_else(|| block.get("signature"))
            .and_then(Value::as_str)
            .and_then(|value| value.strip_prefix(PREFIX))
        else {
            continue;
        };
        anyhow::ensure!(found.is_none(), "multiple Antigravity content replay blocks");
        anyhow::ensure!(raw.len() <= MAX_ENCODED_BYTES, "Antigravity content replay is too large");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(raw)
            .map_err(|_| anyhow::anyhow!("invalid Antigravity content replay encoding"))?;
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("invalid Antigravity content replay payload"))?;
        let parts = value["parts"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("invalid Antigravity content replay parts"))?
            .clone();
        let call_ids = value["call_ids"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("invalid Antigravity content replay call IDs"))?
            .iter()
            .map(|id| id.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| anyhow::anyhow!("invalid Antigravity content replay call ID"))?;
        let visible_parts = value["visible_parts"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| anyhow::anyhow!("invalid Antigravity visible part count"))?;
        let replay = Replay {
            parts,
            call_ids,
            visible_parts,
        };
        anyhow::ensure!(
            !replay.parts.is_empty()
                && replay.parts.iter().all(|part| {
                    part.is_object() && part.get("functionCall").is_none_or(Value::is_object)
                })
                && replay
                    .parts
                    .iter()
                    .filter(|p| p.get("functionCall").is_some())
                    .count()
                    == replay.call_ids.len(),
            "invalid Antigravity content replay parts"
        );
        found = Some(replay);
    }
    Ok(found)
}

pub(super) fn parts(
    content: &Value,
    names: &HashMap<String, String>,
) -> Option<(Vec<Value>, usize)> {
    let mut replay = decode(content).ok()??;
    let mut ids = replay.call_ids.iter();
    for part in &mut replay.parts {
        if let Some(call) = part.get_mut("functionCall") {
            // Responses may qualify a function name. The stable client call ID
            // is authoritative even when Google did not assign an upstream ID.
            if let Some(name) = ids.next().and_then(|id| names.get(id)) {
                call["name"] = json!(name);
            }
        }
    }
    Some((replay.parts, replay.visible_parts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_owned_replay_is_rejected_without_exposing_payload() {
        for data in [
            "!".to_owned(),
            base64::engine::general_purpose::STANDARD.encode("{}"),
            base64::engine::general_purpose::STANDARD
                .encode(r#"{"parts":[{"functionCall":{}}],"call_ids":[]}"#),
            base64::engine::general_purpose::STANDARD.encode(
                r#"{"parts":[{"functionCall":"invalid"}],"call_ids":["call_1"],"visible_parts":1}"#,
            ),
        ] {
            assert!(
                decode(&json!([{"type":"redacted_thinking","data":format!("{PREFIX}{data}")}]))
                    .is_err()
            );
        }
        assert!(
            decode(&json!([{"type":"text","text":"hello","data":format!("{PREFIX}!")}]))
                .unwrap()
                .is_none()
        );
    }
}
