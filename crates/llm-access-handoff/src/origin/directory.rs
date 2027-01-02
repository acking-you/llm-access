//! CC can omit the exact redundant "cd <primary> && " from a Bash history
//! item. Never edit a live call. Restore only an already-issued argument
//! whose full digest is independently known to this gateway.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    time::{Duration, Instant},
};

use serde_json::Value;

use super::{call_id, digest, signature, tool, Proof};

const LIFETIME: Duration = Duration::from_secs(30 * 60);
const CAPACITY: usize = 512;
const MAX_DIRECTORY: usize = 1024;

fn directory(body: &Value) -> Option<&str> {
    let mut found = None;
    let mut left: usize = 1024 * 1024;
    let inline = body["messages"]
        .as_array()?
        .iter()
        .filter(|message| message["role"] == "system")
        .map(|message| &message["content"]);
    for content in body.get("system").into_iter().chain(inline) {
        let chunks = content
            .as_array()
            .map_or_else(|| std::slice::from_ref(content), Vec::as_slice);
        for part in chunks {
            let text = if part["type"] == "text" { part["text"].as_str()? } else { part.as_str()? };
            left = left.checked_sub(text.len())?;
            for line in text.lines() {
                let Some(path) = line
                    .trim_start()
                    .strip_prefix("- Primary working directory: ")
                else {
                    continue;
                };
                if path.len() > MAX_DIRECTORY
                    || !path.starts_with('/')
                    || !path
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"/_.-".contains(&b))
                    || path[1..].split('/').any(|v| matches!(v, "" | "." | ".."))
                    || found.is_some_and(|previous| previous != path)
                {
                    return None;
                }
                found = Some(path);
            }
        }
    }
    found
}

pub(super) fn stamp(body: &Value) -> Option<String> {
    Some(digest(&["cc-primary", directory(body)?]))
}

#[derive(Clone)]
pub(super) struct Echo {
    scope: String,
    directory: String,
    id: String,
    original: String,
    received: String,
}

// Only fingerprints go into the history cache. An entry never grants a
// handoff and cannot change a later turn's ownership or permissions.
#[derive(Default)]
pub(super) struct Book(VecDeque<(Instant, Echo)>);

#[derive(Default)]
pub(crate) struct Plan {
    known: HashMap<String, Echo>,
    required: HashSet<String>,
}

impl Book {
    pub(super) fn remember(&mut self, scope: &str, current: Vec<Echo>) -> Plan {
        let now = Instant::now();
        while self
            .0
            .front()
            .is_some_and(|(t, _)| now.duration_since(*t) >= LIFETIME)
        {
            self.0.pop_front();
        }
        let mut plan = Plan::default();
        for item in current {
            self.0
                .retain(|(_, old)| old.scope != scope || old.id != item.id);
            if self.0.len() >= CAPACITY {
                self.0.pop_front();
            }
            plan.required.insert(item.id.clone());
            self.0.push_back((now, item));
        }
        for (_, item) in &self.0 {
            if item.scope == scope {
                plan.known.insert(item.id.clone(), item.clone());
            }
        }
        plan
    }
}

fn restore(part: &mut Value, path: &str) -> Option<()> {
    if part["type"] != "tool_use" || part["name"] != "Bash" {
        return None;
    }
    let cmd = part["input"]["command"].as_str()?;
    if cmd.trim().is_empty() || cmd.len() > 1024 * 1024 {
        return None;
    }
    part["input"]["command"] = Value::String(format!("cd {path} && {cmd}"));
    Some(())
}


// Resolve the batch once even if many parallel commands were shortened.
// Require a one-to-one match of the *raw* Messages IDs before consulting
// the cross-protocol ledger. A call_ alias is not a toolu_ acknowledgement.
pub(super) struct Batch<'a> {
    path: &'a str,
    stamp: String,
    calls: HashMap<String, &'a Value>,
}

impl<'a> Batch<'a> {
    pub(super) fn extract(body: &'a Value) -> Option<Self> {
        let path = directory(body)?;
        let all = body["messages"].as_array()?;
        let index = all.iter().rposition(|m| m["role"] == "assistant")?;
        let content = all[index]["content"].as_array()?;
        let tail = &all[index + 1..];
        let results = crate::tool_return(tail)?;
        if results > super::BATCH {
            return None;
        }
        let mut calls = HashMap::new();
        let mut pending = HashSet::new();
        for part in content.iter().filter(|c| c["type"] == "tool_use") {
            let id = call_id(part)?;
            if calls.len() >= results
                || !pending.insert(id)
                || calls.insert(tool(id), part).is_some()
            {
                return None;
            }
        }
        if calls.len() != results {
            return None;
        }
        for message in tail.iter().filter(|m| m["role"] == "user") {
            for part in message["content"]
                .as_array()?
                .iter()
                .filter(|p| p["type"] == "tool_result")
            {
                if !pending.remove(call_id(part)?) {
                    return None;
                }
            }
        }
        pending.is_empty().then(|| Self {
            path,
            stamp: digest(&["cc-primary", path]),
            calls,
        })
    }

    pub(super) fn verify(&self, id: &str, received: &str, proof: &Proof) -> Option<Echo> {
        if proof.source != "liftgate" || proof.directory.as_ref()? != &self.stamp {
            return None;
        }
        let original = proof.args.as_ref()?;
        let part = *self.calls.get(id)?;
        if !call_id(part)?.starts_with("toolu_")
            || part["name"] != "Bash"
            || signature(part)?.as_str() != received
        {
            return None;
        }
        let mut issued = part.clone();
        restore(&mut issued, self.path)?;
        if signature(&issued)?.as_str() != original {
            return None;
        }
        Some(Echo {
            scope: proof.scope.clone(),
            id: id.to_owned(),
            directory: self.stamp.clone(),
            original: original.clone(),
            received: received.to_owned(),
        })
    }
}

impl Plan {
    pub(crate) fn requires_projection(&self) -> bool {
        !self.required.is_empty()
    }
    pub(crate) fn apply(
        &self,
        client: &Value,
        wire: &[u8],
    ) -> Result<Option<(Vec<u8>, usize)>, ()> {
        if self.known.is_empty() {
            return Ok(None);
        }
        let Some(dir) = directory(client) else {
            return if self.required.is_empty() { Ok(None) } else { Err(()) };
        };
        let digest = digest(&["cc-primary", dir]);
        if self.required.is_empty() && !self.known.values().any(|item| item.directory == digest) {
            return Ok(None);
        }
        let mut body: Value = serde_json::from_slice(wire).map_err(|_| ())?;
        let Some(messages) = body["messages"].as_array_mut() else {
            return if self.required.is_empty() { Ok(None) } else { Err(()) };
        };
        let mut seen = HashSet::new();
        let mut applied = HashSet::new();
        let mut paired = HashSet::new();
        for msg in messages {
            if msg["role"] == "user" {
                for block in msg["content"].as_array().into_iter().flatten() {
                    if block["type"] != "tool_result" {
                        continue;
                    }
                    let Some(id) = call_id(block).filter(|id| id.starts_with("toolu_")) else {
                        continue;
                    };
                    let key = tool(id);
                    if applied.contains(&key) && !paired.insert(key) {
                        return Err(());
                    }
                }
            }
            if msg["role"] != "assistant" {
                continue;
            }
            let Some(parts) = msg["content"].as_array_mut() else { continue };
            for part in parts {
                if part["name"] != "Bash" || part["type"] != "tool_use" {
                    continue;
                }
                let Some(id) = call_id(part).filter(|id| id.starts_with("toolu_")) else {
                    continue;
                };
                let Some(e) = self.known.get(&tool(id)) else { continue };
                if !seen.insert(&e.id) {
                    return Err(());
                }
                if e.directory != digest || signature(part).as_ref() != Some(&e.received) {
                    continue;
                }
                applied.insert(e.id.clone());
                restore(part, dir).ok_or(())?;
                if signature(part).as_ref() != Some(&e.original) {
                    return Err(());
                }
            }
        }
        if applied != paired || !self.required.is_subset(&applied) {
            return Err(());
        }
        if applied.is_empty() {
            Ok(None)
        } else {
            Ok(Some((serde_json::to_vec(&body).map_err(|_| ())?, applied.len())))
        }
    }
}
