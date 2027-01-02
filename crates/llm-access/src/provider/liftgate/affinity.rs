//! A route hint, never an approval. A verified peer receipt, exact downstream
//! batch, original prefix and independent issuer ledger must all agree.
use std::{collections::VecDeque, sync::Arc, time::Duration};

use axum::http::HeaderMap;
use llm_access_handoff::ToolReply;
use parking_lot::Mutex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use super::{catalog, history, service, FamilyMapping};

#[cfg(test)]
mod tests;

const MAX: usize = 512;
const TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Default, Clone)]
pub(super) struct Bindings(Arc<Mutex<VecDeque<Entry>>>);

struct Entry {
    link: Continuation,
    reply: ToolReply,
    prefix: [u8; 32],
    shape: ([u8; 32], usize),
}

#[derive(Clone)]
pub(in crate::provider) struct Continuation {
    usage: String,
    session: String,
    target: String,
    issued: Instant,
    compacted: bool,
}

pub(super) struct Pending {
    cache: Bindings,
    prefix: [u8; 32],
    target: String,
    shape: ([u8; 32], usize),
}

// Keeps the immutable envelope even when CC replaces the entire prefix by
// a summary. It grants no review reuse. LG independently checks the original
// waiter and pending call digest before accepting a shortened conversation.
fn envelope(body: &Value) -> Option<[u8; 32]> {
    use llm_access_handoff::Content;
    let mut hash = Sha256::new();
    serde_json::to_writer(
        &mut hash,
        &(
            &body["model"],
            Content(&body["system"]),
            &body["thinking"],
            Content(&body["tools"]),
            &body["tool_choice"],
        ),
    )
    .ok()?;
    Some(hash.finalize().into())
}

fn compacted_history(before: &[Value]) -> bool {
    let summary = |text: &str| {
        text.starts_with(
            "This session is being continued from a previous conversation that ran out of context",
        ) && text
            .as_bytes()
            .windows(8)
            .take(1024)
            .any(|s| s == b"Summary:")
    };
    before.iter().take(3).any(|m| {
        m["role"] == "user"
            && (m["content"].as_str().is_some_and(summary)
                || m["content"].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|p| p["type"] == "text" && p["text"].as_str().is_some_and(summary))
                }))
    })
}

// Transport cache breakpoints can move between requests. Nested arguments,
// tool results, images and all user/assistant text remain significant.
fn prefix(body: &Value, messages: &[Value]) -> Option<[u8; 32]> {
    let total = body["messages"].as_array()?.len();
    let original = super::super::request_usage::original_prefix(total, messages.len())
        .or_else(|| llm_access_handoff::message_fingerprint(messages))?;
    let mut hash = Sha256::new();
    serde_json::to_writer(
        &mut hash,
        &(&body["model"], llm_access_handoff::Content(&body["system"]), &body["thinking"], messages.len()),
    )
    .ok()?;
    hash.update(original);
    Some(hash.finalize().into())
}

impl Bindings {
    fn has_live_entries(&self) -> bool {
        let mut entries = self.0.lock();
        while entries
            .front()
            .is_some_and(|entry| entry.link.issued.elapsed() >= TTL)
        {
            entries.pop_front();
        }
        !entries.is_empty()
    }

    pub(super) fn prepare(&self, raw: &[u8], endpoint: &str, target: &str) -> Option<Pending> {
        if !endpoint.ends_with("/messages") {
            return None;
        }
        let body: Value = serde_json::from_slice(raw).ok()?;
        if body.get("input").is_some() || body.get("previous_response_id").is_some() {
            return None;
        }
        Some(Pending {
            cache: self.clone(),
            prefix: prefix(&body, body["messages"].as_array()?)?,
            target: target.to_owned(),
            shape: (envelope(&body)?, body["messages"].as_array()?.len()),
        })
    }
}

impl Pending {
    pub(super) fn seal(self, usage: &str, session: &str, reply: ToolReply) {
        let mut entries = self.cache.0.lock();
        entries.retain(|e| e.link.issued.elapsed() < TTL && e.link.usage != usage);
        if entries.len() >= MAX {
            entries.pop_front();
        }
        entries.push_back(Entry {
            link: Continuation {
                usage: usage.to_owned(),
                session: session.to_owned(),
                target: self.target,
                issued: Instant::now(),
                compacted: false,
            },
            reply,
            prefix: self.prefix,
            shape: self.shape,
        });
    }
}

impl Continuation {
    pub(in crate::provider) fn target(&self) -> &str {
        &self.target
    }
    pub(in crate::provider) fn report(&self) -> Value {
        json!({"priority":true, "reason":if self.compacted {"verified_compacted_batch"} else {"verified_tool_batch"}, "source_usage_id":self.usage,
            "session_ref":self.session,"target_model":self.target,"age_ms":self.issued.elapsed().as_millis()})
    }

    pub(in crate::provider) fn eligible(&self) -> bool {
        self.issued.elapsed() < TTL && service().is_some_and(|s| s.window.remaining().is_none())
    }

    pub(in crate::provider) async fn claim(
        key: &str,
        headers: &HeaderMap,
        body: &Value,
        rules: &[FamilyMapping],
    ) -> Option<Self> {
        let service = service()?;
        if service.window.remaining().is_some()
            || body.get("input").is_some()
            || body.get("previous_response_id").is_some()
        {
            return None;
        }
        let all = body["messages"].as_array()?;
        if !service.affinity.has_live_entries() {
            return None;
        }
        let index = all.iter().rposition(|m| m["role"] == "assistant")?;
        let (before, rest) = all.split_at(index);
        let (assistant, tail) = rest.split_first()?;
        let results = llm_access_handoff::tool_return(tail)?;
        let parent = service
            .ledger
            .verified_liftgate_parent(key, &super::super::request_usage::handoff_headers(headers), body)
            .await?;
        let (model, _) = service
            .catalog
            .select(catalog::Choice::new(rules, body["model"].as_str()?));
        let mut msg = assistant.clone();
        history::normalize_markers(std::slice::from_mut(&mut msg));
        let (reply, expected, shape) = {
            let entries = service.affinity.0.lock();
            let candidate = entries.iter().find(|e| {
                e.link.usage == parent && e.link.target == model && e.link.issued.elapsed() < TTL
            })?;
            (candidate.reply.clone(), candidate.prefix, candidate.shape)
        };
        if !reply.matches(msg["content"].as_array()?, results) {
            return None;
        }
        let compacted = prefix(body, before)? != expected;
        if compacted
            && !(all.len() < shape.1 + 1 && compacted_history(before) && envelope(body)? == shape.0)
        {
            return None;
        }
        // No request data or hashing under the mutex. Concurrent forks may
        // race to validate, but only a single one gets the fast path.
        let mut entries = service.affinity.0.lock();
        let index = entries.iter().position(|e| {
            e.link.usage == parent
                && e.prefix == expected
                && e.link.target == model
                && e.link.issued.elapsed() < TTL
        })?;
        let mut link = entries.remove(index)?.link;
        link.compacted = compacted;
        Some(link)
    }
}
