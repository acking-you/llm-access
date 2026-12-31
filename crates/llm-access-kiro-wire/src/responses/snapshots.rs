//! A stream can include deltas, item snapshots and a final response snapshot.
//! Treat these as different views of the same outputs, never as new turns.
use std::collections::BTreeMap;

use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{AssistantResponseEvent, Event};

const MAX_ITEMS: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Message,
    Function,
}

struct Item {
    kind: Kind,
    position: Option<u64>,
    named: bool,
}

/// Each index and each item ID can belong to exactly one output. Associate
/// partial identifiers only on an unambiguous match. An unindexed stream may
/// have a single active output; never guess the last parallel function.
#[derive(Default)]
pub(super) struct Ledger {
    items: Vec<Item>,
    indices: BTreeMap<u64, usize>,
    names: BTreeMap<String, usize>,
    text: BTreeMap<(usize, u64), Prefix>,
    tail: Option<(usize, u64)>,
}

pub(super) fn index(event: &Value, field: &str) -> Result<Option<u64>> {
    event
        .get(field)
        .map(|v| v.as_u64().context("invalid CreateResponse output index"))
        .transpose()
}

pub(super) fn identifier<'a>(item: &'a Value, field: &str) -> Result<Option<&'a str>> {
    item.get(field)
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty() && s.len() <= 1024)
                .context("invalid CreateResponse output identifier")
        })
        .transpose()
}

impl Ledger {
    pub(super) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub(super) fn can_use_call_id(&self, id: &str, key: usize) -> bool {
        !self.names.contains_key(id) && self.items.get(key).is_some_and(|item| !item.named)
    }

    pub(super) fn position(&self, key: usize) -> Option<u64> {
        self.items.get(key).and_then(|item| item.position)
    }

    pub(super) fn slot(
        &mut self,
        kind: Kind,
        index: Option<u64>,
        id: Option<&str>,
    ) -> Result<usize> {
        self.bind(kind, index, id, None, false)
    }

    pub(super) fn bind(
        &mut self,
        kind: Kind,
        index: Option<u64>,
        id: Option<&str>,
        by_call: Option<usize>,
        new_call: bool,
    ) -> Result<usize> {
        let named = id.and_then(|id| self.names.get(id)).copied();
        let indexed = index.and_then(|i| self.indices.get(&i)).copied();
        if let (Some(a), Some(b)) = (named, indexed) {
            ensure!(a == b, "conflicting CreateResponse output identities");
        }
        if let (Some(a), Some(b)) = (named.or(indexed), by_call) {
            ensure!(a == b, "conflicting CreateResponse public call identity");
        }
        let mut key = named.or(indexed).or(by_call);
        if key.is_none() && !new_call && !self.items.is_empty() {
            // Only an anonymous output can gain both identities at once.
            // Never infer an association between a name-only call and an
            // unrelated index-only event just because it arrived next.
            let anonymous = index.is_none() && id.is_none();
            let mut candidates = self.items.iter().enumerate().filter(|(_, slot)| {
                slot.kind == kind
                    && (anonymous
                        || (kind == Kind::Message && !slot.named && slot.position.is_none()))
            });
            key = candidates.next().map(|(n, _)| n);
            ensure!(candidates.next().is_none(), "ambiguous CreateResponse output identity");
            if kind == Kind::Message && key.is_none() && (index.is_none() || id.is_none()) {
                ensure!(
                    !self.items.iter().any(|slot| slot.kind == kind
                        && (index.is_some() && slot.position.is_none()
                            || id.is_some() && !slot.named)),
                    "unrelated partial CreateResponse message identities"
                );
            }
        }
        let key = if let Some(key) = key {
            key
        } else {
            ensure!(self.items.len() < MAX_ITEMS, "too many CreateResponse output items");
            self.items.push(Item {
                kind,
                position: None,
                named: false,
            });
            self.items.len() - 1
        };
        let slot = self
            .items
            .get_mut(key)
            .context("missing CreateResponse output")?;
        ensure!(slot.kind == kind, "conflicting CreateResponse output types");
        if let Some(id) = id.filter(|_| named.is_none()) {
            ensure!(!slot.named, "conflicting CreateResponse item IDs");
            self.names.insert(id.to_owned(), key);
            slot.named = true;
        }
        if let Some(index) = index.filter(|_| indexed.is_none()) {
            ensure!(slot.position.is_none(), "conflicting CreateResponse output indices");
            self.indices.insert(index, key);
            slot.position = Some(index);
        }
        Ok(key)
    }

    pub(super) fn text_event(&mut self, event: &Value, out: &mut Vec<Event>) -> Result<()> {
        let slot =
            self.slot(Kind::Message, index(event, "output_index")?, identifier(event, "item_id")?)?;
        let part = index(event, "content_index")?.unwrap_or_default();
        let delta = event["type"] == "response.output_text.delta";
        let text = if delta {
            &event["delta"]
        } else if event["type"] == "response.content_part.done" {
            &event["part"]["text"]
        } else {
            &event["text"]
        };
        self.emit(slot, part, text.as_str().context("invalid CreateResponse text")?, delta, out)
    }

    pub(super) fn message(
        &mut self,
        item: &Value,
        position: Option<u64>,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        if item.get("role").is_some_and(|v| v != "assistant") {
            return Ok(());
        }
        let slot = self.slot(Kind::Message, position, identifier(item, "id")?)?;
        for (n, part) in item["content"].as_array().into_iter().flatten().enumerate() {
            if part["type"] == "output_text" {
                let text = part["text"]
                    .as_str()
                    .context("invalid CreateResponse output text")?;
                self.emit(slot, n as u64, text, false, out)?;
            }
        }
        Ok(())
    }

    fn emit(
        &mut self,
        slot: usize,
        part: u64,
        text: &str,
        delta: bool,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        if self.text.len() >= MAX_ITEMS && !self.text.contains_key(&(slot, part)) {
            bail!("too many CreateResponse text parts");
        }
        let sent = self.text.entry((slot, part)).or_default();
        let new = if delta {
            ensure!(!sent.closed, "CreateResponse text after final snapshot");
            text
        } else {
            let prefix = text
                .get(..sent.bytes)
                .context("truncated CreateResponse text snapshot")?;
            ensure!(
                sent.hash.clone().finalize() == Sha256::digest(prefix.as_bytes()),
                "CreateResponse text snapshot disagrees with the stream"
            );
            sent.closed = true;
            text.get(sent.bytes..)
                .context("invalid CreateResponse text boundary")?
        };
        if !new.is_empty() {
            if let Some((last, previous)) = self.tail {
                if last == slot {
                    ensure!(previous <= part, "out-of-order CreateResponse text part");
                } else {
                    let index = |key| self.items.get(key).and_then(|item: &Item| item.position);
                    let ordered = index(last)
                        .zip(index(slot))
                        .map_or(last < slot, |(a, b)| a < b);
                    ensure!(ordered && sent.bytes == 0, "out-of-order CreateResponse message");
                }
            }
            self.tail = Some((slot, part));
            sent.bytes = sent
                .bytes
                .checked_add(new.len())
                .context("CreateResponse text overflow")?;
            sent.hash.update(new.as_bytes());
            out.push(Event::AssistantResponse(AssistantResponseEvent {
                content: new.to_owned(),
                ..Default::default()
            }));
        }
        Ok(())
    }
}

// Stream the text immediately. Retain only a digest and byte count, even
// when a long completion never includes a final text snapshot.
#[derive(Default)]
struct Prefix {
    bytes: usize,
    hash: Sha256,
    closed: bool,
}
