//! Observe only the final, client-facing tool batch. Never persist raw
//! requests, prompts, IDs, outputs or credentials. Handle split Anthropic input
//! JSON and Responses object/done pairs with a bounded accumulator.
mod reply;
use std::collections::BTreeMap;

pub use reply::ToolReply;
use serde_json::Value;

use super::{digest, safe_name};

pub(super) const BATCH: usize = 128;
const ARGUMENTS: usize = 1024 * 1024;

pub(super) fn tool(id: &str) -> String {
    let stem = id
        .strip_prefix("toolu_")
        .or_else(|| id.strip_prefix("call_"))
        .unwrap_or(id);
    digest(&["tool", stem])
}
pub(super) fn response(id: &str) -> String {
    digest(&["response", id])
}
fn arguments(value: &Value) -> String {
    let mut v = value.clone();
    v.sort_all_objects();
    v.to_string()
}
pub(super) fn signature(part: &Value) -> Option<String> {
    let name = part.get("name")?.as_str()?;
    let args = match part["type"].as_str()? {
        "function_call" => arguments(&serde_json::from_str(part["arguments"].as_str()?).ok()?),
        "custom_tool_call" => part["input"].as_str()?.to_owned(),
        "tool_use" => arguments(part.get("input")?),
        _ => return None,
    };
    Some(digest(&["call", name, &args]))
}

pub(super) fn call_id(part: &Value) -> Option<&str> {
    let field = match part["type"].as_str()? {
        "tool_use" => "id",
        "tool_result" => "tool_use_id",
        "function_call"
        | "function_call_output"
        | "custom_tool_call"
        | "custom_tool_call_output" => "call_id",
        _ => return None,
    };
    identifier(part.get(field)?)
}
pub(super) fn identifier(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 512 && !v.chars().any(char::is_control))
}

struct Block {
    id: String,
    name: String,
    args: String,
    initial: Option<String>,
}

/// A single completed downstream response. The caller decides success after
/// assessing the terminal event, transport status and any cancellations.
#[derive(Default)]
pub struct Observations {
    reply: reply::Blocks,
    blocks: BTreeMap<u64, Block>,
    pub(super) issued: BTreeMap<String, Option<String>>,
    used: usize,
    invalid: bool,
}
impl Observations {
    fn insert(&mut self, key: String, proof: Option<String>) {
        if self.issued.len() > BATCH && !self.issued.contains_key(&key) {
            self.invalid = true;
            return;
        }
        if let Some(previous) = self.issued.get(&key) {
            if previous != &proof {
                self.invalid = true;
            }
            return;
        }
        self.issued.insert(key, proof);
    }
    fn item(&mut self, v: &Value) {
        if !matches!(v["type"].as_str(), Some("tool_use" | "function_call" | "custom_tool_call")) {
            return;
        }
        if let (Some(id), Some(proof)) = (call_id(v), signature(v)) {
            self.insert(tool(id), Some(proof));
        } else {
            self.invalid = true;
        }
    }
    fn root(&mut self, v: &Value) {
        if let Some(id) = identifier(&v["id"]) {
            self.insert(response(id), None);
        }
        if let Some(items) = v["output"].as_array().or_else(|| v["content"].as_array()) {
            for item in items {
                self.item(item);
            }
        }
    }

    /// Feed a complete SSE JSON event or one buffered client reply.
    pub fn observe(&mut self, v: &Value) {
        if self.invalid {
            return;
        }
        self.reply.observe(v);
        match v["type"].as_str() {
            Some("message_start") => self.root(&v["message"]),
            Some("response.completed") => self.root(&v["response"]),
            Some("response.output_item.done") => self.item(&v["item"]),
            Some("content_block_start") => {
                let b = &v["content_block"];
                if b["type"] != "tool_use" {
                    return;
                }
                let (Some(i), Some(id), Some(name)) =
                    (v["index"].as_u64(), call_id(b), b["name"].as_str())
                else {
                    self.invalid = true;
                    return;
                };
                if !safe_name(name) || self.blocks.len() >= BATCH || self.blocks.contains_key(&i) {
                    self.invalid = true;
                    return;
                }
                self.blocks.insert(i, Block {
                    id: tool(id),
                    name: name.to_owned(),
                    args: String::new(),
                    initial: signature(b),
                });
            },
            Some("content_block_delta") if v["delta"]["type"] == "input_json_delta" => {
                let Some(b) = v["index"].as_u64().and_then(|i| self.blocks.get_mut(&i)) else {
                    return;
                };
                if let Some(delta) = v["delta"]["partial_json"].as_str() {
                    self.used = self.used.saturating_add(delta.len());
                    if self.used > ARGUMENTS {
                        self.blocks.clear();
                        self.invalid = true;
                        return;
                    }
                    b.args.push_str(delta);
                }
            },
            Some("content_block_stop") => {
                let Some(b) = v["index"].as_u64().and_then(|i| self.blocks.remove(&i)) else {
                    return;
                };
                let proof = if b.args.trim().is_empty() {
                    b.initial
                } else {
                    serde_json::from_str::<Value>(&b.args)
                        .ok()
                        .map(|v| digest(&["call", &b.name, &arguments(&v)]))
                };
                if proof.is_none() {
                    self.invalid = true;
                    return;
                }
                self.insert(b.id, proof);
            },
            Some("error" | "response.failed" | "response.incomplete") => self.invalid = true,
            _ if v["content"].is_array() || v["output"].is_array() => self.root(v),
            _ => {},
        }
    }
    /// A complete tool batch expects a matching client response.
    pub fn expects_result(&self) -> bool {
        self.tool_count() > 0
    }

    /// Number of distinct calls expected in the next complete results batch.
    fn tool_count(&self) -> usize {
        if !self.is_valid() {
            return 0;
        }
        self.issued.values().filter(|entry| entry.is_some()).count()
    }
    pub(super) fn is_valid(&self) -> bool {
        !self.invalid && self.blocks.is_empty() && !self.issued.is_empty()
    }
}
