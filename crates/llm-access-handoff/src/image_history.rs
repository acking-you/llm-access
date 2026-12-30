//! Transient evidence for the private handoff only. Hash the normalized
//! Messages input before a key drops old images. Never retain a second body.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// No Debug or Serialize. Only the approved loopback header may carry these.
pub struct ImageHistory {
    messages: usize,
    full: String,
    parent: Option<String>,
}

impl ImageHistory {
    /// The immediately preceding request excludes the assistant's tool
    /// batch and its user reply. The issuer independently checks every
    /// call ID and argument before it can attest that batch.
    pub fn capture(input: &Value) -> Option<Self> {
        let messages = input["messages"].as_array()?;
        let parent_len = match messages.as_slice() {
            [prefix @ .., calls, reply]
                if calls["role"] == "assistant"
                    && reply["role"] == "user"
                    && calls["content"]
                        .as_array()
                        .is_some_and(|parts| parts.iter().any(|b| b["type"] == "tool_use"))
                    && reply["content"]
                        .as_array()
                        .is_some_and(|parts| parts.iter().any(|b| b["type"] == "tool_result")) =>
            {
                Some(prefix.len())
            },
            _ => None,
        };
        let mut h = Sha256::new();
        h.update(b"llm-access/original-image-history/v1\0");
        let mut parent = None;
        for (index, message) in messages.iter().enumerate() {
            if parent_len == Some(index) {
                parent = Some(format!("{:x}", h.clone().finalize()));
            }
            // JSON strings cannot contain an unescaped zero byte.
            serde_json::to_writer(&mut h, message).ok()?;
            h.update([0]);
        }
        Some(Self {
            messages: messages.len(),
            full: format!("{:x}", h.finalize()),
            parent,
        })
    }

    pub(super) fn wire(&self, input: usize, retained: usize) -> Option<Value> {
        if retained == 0 || retained > input || self.messages == 0 {
            return None;
        }
        Some(json!({"messages":self.messages,"full":self.full,"parent":self.parent,
             "input":input,"retained":retained}))
    }
}
