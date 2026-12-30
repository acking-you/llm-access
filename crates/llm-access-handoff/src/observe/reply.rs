//! Digest of the exact visible assistant blocks accompanying tool calls.
//! The origin ledger covers tool names, arguments and scope independently.
//! Unsupported formats remain eligible for the normal, full content review.
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Default)]
pub(super) struct Blocks {
    order: Sha256,
    active: Option<Part>,
    invalid: bool,
}

struct Part {
    index: u64,
    kind: &'static str,
    text: Sha256,
    signature: Sha256,
}

impl Part {
    fn start(index: u64, v: &Value) -> Option<Self> {
        let (kind, value) = match v["type"].as_str()? {
            "tool_use" => ("tool_use", super::identifier(&v["id"])?),
            "text" => ("text", v["text"].as_str()?),
            "thinking" => ("thinking", v["thinking"].as_str()?),
            _ => return None,
        };
        Some(Self {
            index,
            kind,
            text: Sha256::new_with_prefix(value),
            signature: Sha256::new_with_prefix(v["signature"].as_str().unwrap_or_default()),
        })
    }

    fn finish(self, order: &mut Sha256) {
        order.update(self.kind);
        order.update(self.text.finalize());
        order.update(self.signature.finalize());
    }
}

impl Blocks {
    pub(super) fn observe(&mut self, event: &Value) {
        if !self.invalid && self.add(event).is_none() {
            self.invalid = true;
        }
    }

    fn add(&mut self, event: &Value) -> Option<()> {
        match event["type"].as_str() {
            Some("message_start") => {
                if let Some(content) = event["message"].get("content") {
                    self.complete(content)?;
                }
            },
            Some("content_block_start") if self.active.is_none() => {
                self.active = Some(Part::start(event["index"].as_u64()?, &event["content_block"])?);
            },
            Some("content_block_delta") => {
                let part = self.active.as_mut().filter(|p| event["index"] == p.index)?;
                let delta = &event["delta"];
                match (part.kind, delta["type"].as_str()?) {
                    ("text", "text_delta") => part.text.update(delta["text"].as_str()?),
                    ("thinking", "thinking_delta") => part.text.update(delta["thinking"].as_str()?),
                    ("thinking", "signature_delta") => {
                        part.signature.update(delta["signature"].as_str()?)
                    },
                    ("tool_use", "input_json_delta") => {},
                    _ => return None,
                }
            },
            Some("content_block_stop") => {
                self.active
                    .take()
                    .filter(|p| event["index"] == p.index)?
                    .finish(&mut self.order);
            },
            Some("message_delta" | "message_stop" | "ping") => {},
            _ if event["content"].is_array() => self.complete(&event["content"])?,
            _ => return None,
        }
        Some(())
    }

    fn complete(&mut self, content: &Value) -> Option<()> {
        for part in content.as_array()? {
            Part::start(0, part)?.finish(&mut self.order);
        }
        Some(())
    }
}

/// Non-serializable, fixed-size binding to the assistant's Messages reply.
#[derive(Clone)]
pub struct ToolReply {
    order: [u8; 32],
    calls: usize,
}

impl super::Observations {
    /// Only a successfully terminated, validated batch can be sealed by the
    /// caller. No response text, arguments or tool IDs survive this step.
    pub fn tool_reply(&self) -> Option<ToolReply> {
        let calls = self.tool_count();
        if calls == 0 || self.reply.invalid || self.reply.active.is_some() {
            return None;
        }
        Some(ToolReply {
            order: self.reply.order.clone().finalize().into(),
            calls,
        })
    }
}

impl ToolReply {
    /// The ledger must separately authenticate all IDs and arguments. Here
    /// check the exact block order, text, summaries and batch cardinality.
    pub fn matches(&self, content: &[Value], results: usize) -> bool {
        if results != self.calls {
            return false;
        }
        let mut order = Sha256::new();
        let mut calls = 0;
        for v in content {
            let Some(part) = Part::start(0, v) else { return false };
            let fields: &[&str] = match part.kind {
                "tool_use" => {
                    calls += 1;
                    &["type", "name", "id", "input"]
                },
                "thinking" => &["type", "thinking", "signature"],
                _ => &["type", "text"],
            };
            if !v
                .as_object()
                .is_some_and(|m| m.keys().all(|k| fields.contains(&k.as_str())))
            {
                return false;
            }
            part.finish(&mut order);
        }
        calls == self.calls && <[u8; 32]>::from(order.finalize()) == self.order
    }
}
