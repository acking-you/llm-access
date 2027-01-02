//! Transient evidence for the private handoff only. Hash the normalized
//! Messages input before a key drops old images. Never retain a second body.
use serde::{
    ser::{SerializeMap, SerializeSeq},
    Serialize, Serializer,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// Only a protocol cache breakpoint may disappear. Never walk into tool
/// input, result content, image sources or application-owned JSON.
pub fn ephemeral_marker(value: &Value) -> bool {
    value.as_object().is_some_and(|control| {
        value["type"] == "ephemeral"
            && control.keys().all(|k| k == "type" || k == "ttl")
            && control.get("ttl").is_none_or(|v| v == "5m" || v == "1h")
    })
}

struct Message<'a>(&'a Value);
/// A borrowed, cache-marker-independent view for internal comparison only.
pub struct Content<'a>(pub &'a Value);
struct Block<'a>(&'a Value);

impl Serialize for Message<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(message) = self.0.as_object() else {
            return self.0.serialize(serializer);
        };
        let mut out = serializer.serialize_map(None)?;
        for (field, value) in message {
            if field == "content" {
                out.serialize_entry(field, &Content(value))?;
            } else if field != "cache_control" || !ephemeral_marker(value) {
                out.serialize_entry(field, value)?;
            }
        }
        out.end()
    }
}

/// A plain string and a single protocol text block carry the same
/// message. Additional fields (including citations) remain significant.
pub fn plain_text(content: &Value) -> Option<&str> {
    if let Some(text) = content.as_str() {
        return Some(text);
    }
    let [block] = content.as_array()?.as_slice() else { return None };
    let fields = block.as_object()?;
    if block["type"] != "text"
        || !fields.iter().all(|(key, value)| {
            matches!(key.as_str(), "type" | "text")
                || (key == "cache_control" && ephemeral_marker(value))
        })
    {
        return None;
    }
    block["text"].as_str()
}

impl Serialize for Content<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if let Some(text) = plain_text(self.0) {
            return serializer.serialize_str(text);
        }
        let Some(blocks) = self.0.as_array() else {
            return self.0.serialize(serializer);
        };
        let mut out = serializer.serialize_seq(Some(blocks.len()))?;
        for block in blocks {
            out.serialize_element(&Block(block))?;
        }
        out.end()
    }
}

impl Serialize for Block<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(block) = self.0.as_object().filter(|b| {
            b.get("type").is_some_and(Value::is_string)
                && b.get("cache_control").is_some_and(ephemeral_marker)
        }) else {
            return self.0.serialize(serializer);
        };
        let mut out = serializer.serialize_map(Some(block.len() - 1))?;
        for (field, value) in block {
            if field != "cache_control" {
                out.serialize_entry(field, value)?;
            }
        }
        out.end()
    }
}

// Keep a bounded index of pre-pruning prefixes for the local refusal
// guard. The full input and immediate parent are always available.
const MAX_PREFIXES: usize = 8192;
fn fingerprint(messages: &[Value], mut remember: impl FnMut(usize, &Sha256)) -> Option<[u8; 32]> {
    let mut hash = Sha256::new();
    hash.update(b"llm-access/original-image-history/v1\0");
    for (index, message) in messages.iter().enumerate() {
        remember(index, &hash);
        serde_json::to_writer(&mut hash, &Message(message)).ok()?;
        hash.update([0]);
    }
    Some(hash.finalize().into())
}

/// Digest message semantics without retaining the body or nested arguments.
pub fn message_fingerprint(messages: &[Value]) -> Option<[u8; 32]> {
    fingerprint(messages, |_, _| {})
}

/// Identify an ordered result batch with optional Claude Code notes. A
/// note is not a tool result or evidence of ownership. Both the issuer
/// ledger and the receiving session must independently verify the calls.
pub fn tool_return(tail: &[Value]) -> Option<usize> {
    let mut results = 0;
    let mut notes = 0usize;
    for msg in tail {
        match msg["role"].as_str()? {
            "user" => {
                let content = msg["content"].as_array()?;
                if content.is_empty() {
                    return None;
                }
                for block in content {
                    if notes == 0
                        && block["type"] == "tool_result"
                        && block["tool_use_id"].is_string()
                    {
                        results += 1;
                    } else if results > 0 && block["type"] == "text" {
                        let s = block["text"].as_str()?.trim();
                        if !s.starts_with("<system-reminder>") || !s.ends_with("</system-reminder>")
                        {
                            return None;
                        }
                        notes = notes.saturating_add(s.len());
                    } else {
                        return None;
                    }
                }
            },
            "system" | "developer" if results > 0 => {
                let note = plain_text(&msg["content"])?;
                notes = notes.saturating_add(note.len().max(1));
            },
            _ => return None,
        }
    }
    (results > 0 && notes <= 1024 * 1024).then_some(results)
}

/// No Debug or Serialize. Only the approved loopback header may carry these.
pub struct ImageHistory {
    messages: usize,
    full: [u8; 32],
    parent: Option<(usize, [u8; 32])>,
    prefixes: Vec<[u8; 32]>,
}

impl ImageHistory {
    /// The immediately preceding request excludes the assistant's tool
    /// batch and its user reply. The issuer independently checks every
    /// call ID and argument before it can attest that batch.
    pub fn capture(input: &Value) -> Option<Self> {
        let messages = input["messages"].as_array()?;
        // A trailing system/developer notice must not displace the
        // assistant boundary. The full digest still includes every note.
        let parent_len = messages
            .iter()
            .rposition(|m| m["role"] == "assistant")
            .filter(|&at| {
                messages[at]["content"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|b| b["type"] == "tool_use"))
                    && tool_return(&messages[at + 1..]).is_some()
            });
        let mut parent = None;
        let mut prefixes = Vec::with_capacity(messages.len().min(MAX_PREFIXES));
        let full = fingerprint(messages, |index, state| {
            if index < MAX_PREFIXES || parent_len == Some(index) {
                let snapshot = state.clone().finalize().into();
                if parent_len == Some(index) {
                    parent = Some((index, snapshot));
                }
                if index < MAX_PREFIXES {
                    prefixes.push(snapshot);
                }
            }
        })?;
        Some(Self {
            messages: messages.len(),
            full,
            parent,
            prefixes,
        })
    }

    /// Never apply an ingress digest to a request with a different shape.
    pub fn prefix(&self, total: usize, len: usize) -> Option<[u8; 32]> {
        if self.messages != total {
            None
        } else if len == total {
            Some(self.full)
        } else if let Some((_, hash)) = self.parent.filter(|(at, _)| *at == len) {
            Some(hash)
        } else {
            self.prefixes.get(len).copied()
        }
    }

    pub(super) fn wire(&self, input: usize, retained: usize) -> Option<Value> {
        if retained == 0 || retained > input || self.messages == 0 {
            return None;
        }
        let hex = |v: [u8; 32]| format!("{:x}", sha2::digest::Output::<Sha256>::from(v));
        Some(
            json!({"messages":self.messages,"full":hex(self.full),"parent":self.parent.map(|(_,hash)| hex(hash)),
             "input":input,"retained":retained}),
        )
    }
}
