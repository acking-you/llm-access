//! Bind a function's wire item, output position and public call ID once.
//! Do not signal a complete tool until the response confirms the operation.
use std::collections::btree_map::Entry;

use anyhow::{ensure, Context, Result};
use serde_json::Value;

use super::{
    snapshots::{identifier, index, Kind},
    unfinished_call, Decoder, Event, ToolUseEvent,
};

const MAX_ARGUMENT_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct Call {
    id: String,
    name: String,
    input: String,
    closed: bool,
    public_id: bool,
    confirmed: bool,
    pub(super) incomplete: bool,
}

impl Call {
    // Either the streamed item or its final snapshot may supply these
    // fields. Finishing an argument string alone cannot authorize a handoff.
    pub(super) fn confirmed_action(&self) -> bool {
        self.public_id && self.confirmed
    }

    fn arguments(
        &mut self,
        value: &str,
        snapshot: bool,
        total: &mut usize,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        let suffix = if snapshot {
            value
                .strip_prefix(&self.input)
                .context("CreateResponse function arguments disagree with the stream")?
        } else {
            ensure!(!self.closed, "CreateResponse function delta after final arguments");
            value
        };
        if !suffix.is_empty() {
            ensure!(
                suffix.len() <= MAX_ARGUMENT_BYTES.saturating_sub(*total),
                "CreateResponse function arguments exceeded the buffer budget"
            );
            *total += suffix.len();
            self.input.push_str(suffix);
            out.push(Event::PendingTool {
                arguments: true,
            });
        }
        Ok(())
    }
}

impl Decoder {
    pub(super) fn function_item(
        &mut self,
        item: &Value,
        position: Option<u64>,
        added: bool,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        let item_id = identifier(item, "id")?;
        let call_id = identifier(item, "call_id")?;
        let identity = item_id
            .or(call_id)
            .context("missing CreateResponse function identity")?;
        let name = identifier(item, "name")?;
        let known = call_id.and_then(|id| self.call_ids.get(id)).copied();
        let key = self
            .ledger
            .bind(Kind::Function, position, item_id, known, true)?;
        let call = match self.calls.entry(key) {
            Entry::Occupied(existing) => {
                ensure!(!added, "duplicate CreateResponse function declaration");
                let call = existing.into_mut();
                ensure!(
                    call_id.is_none_or(|id| call.id == id) && name.is_none_or(|n| call.name == n),
                    "conflicting CreateResponse function identity"
                );
                call
            },
            Entry::Vacant(vacant) => {
                let id = call_id.unwrap_or(identity);
                let name = name.context("missing CreateResponse function name")?;
                ensure!(
                    self.call_ids.insert(id.to_owned(), key).is_none(),
                    "duplicate CreateResponse function call ID"
                );
                let call = vacant.insert(Call {
                    id: id.to_owned(),
                    name: name.to_owned(),
                    input: String::new(),
                    closed: false,
                    public_id: false,
                    confirmed: false,
                    incomplete: false,
                });
                out.push(Event::PendingTool {
                    arguments: false,
                });
                call
            },
        };
        call.public_id |= call_id.is_some();
        if !added {
            call.incomplete |= unfinished_call(item);
            call.confirmed |= item["status"] == "completed";
        }
        if let Some(args) = item.get("arguments") {
            let value = args
                .as_str()
                .context("invalid CreateResponse function arguments")?;
            call.arguments(value, true, &mut self.argument_bytes, out)?;
        }
        call.closed |= !added;
        Ok(())
    }

    pub(super) fn function_arguments(&mut self, event: &Value, out: &mut Vec<Event>) -> Result<()> {
        let mut item_id = identifier(event, "item_id")?;
        let public = identifier(event, "call_id")?;
        let mut known = public
            .map(|id| {
                self.call_ids
                    .get(id)
                    .copied()
                    .context("unknown CreateResponse function call ID")
            })
            .transpose()?;
        // Some streams declare only call_id, then echo it as item_id in
        // argument fragments. Match exactly, leaving the actual item ID
        // open for the final snapshot. Never override either explicit ID.
        if let (None, Some(id)) = (known, item_id) {
            if let Some(&slot) = self
                .call_ids
                .get(id)
                .filter(|&&slot| self.ledger.can_use_call_id(id, slot))
            {
                known = Some(slot);
                item_id = None;
            }
        }
        let key = self.ledger.bind(
            Kind::Function,
            index(event, "output_index")?,
            item_id,
            known,
            false,
        )?;
        let call = self
            .calls
            .get_mut(&key)
            .context("unknown CreateResponse function call")?;
        ensure!(
            identifier(event, "name")?.is_none_or(|name| name == call.name),
            "conflicting CreateResponse argument function name"
        );
        let done = event["type"] == "response.function_call_arguments.done";
        if !done || event.get("arguments").is_some() {
            let fragment = event[if done { "arguments" } else { "delta" }]
                .as_str()
                .context("invalid CreateResponse arguments fragment")?;
            call.arguments(fragment, done, &mut self.argument_bytes, out)?;
        }
        call.closed |= done;
        Ok(())
    }

    pub(super) fn close_functions(&mut self, output: &Value, out: &mut Vec<Event>) -> Result<()> {
        // An explicitly supplied final output must not silently retract a
        // streamed function. A peer may omit the entire output snapshot.
        if let Some(items) = output.as_array() {
            ensure!(
                items
                    .iter()
                    .filter(|item| item["type"] == "function_call")
                    .count()
                    == self.calls.len(),
                "CreateResponse final function inventory disagrees with the stream"
            );
        }
        // Validate the entire group before publishing a single tool. Clients
        // can act on a complete argument object before a stop marker arrives.
        for call in self.calls.values() {
            ensure!(call.closed, "CreateResponse function has no completion evidence");
            ensure!(
                super::arguments::valid(&call.input),
                "CreateResponse function arguments are not an unambiguous JSON object"
            );
        }
        let mut calls: Vec<_> = std::mem::take(&mut self.calls).into_iter().collect();
        // Parallel calls can be announced out of order. Where every call
        // has a position, replay the wire order. Otherwise preserve the
        // original declaration order without guessing missing positions.
        if calls.len() > 1
            && calls
                .iter()
                .all(|(key, _)| self.ledger.position(*key).is_some())
        {
            calls.sort_unstable_by_key(|(key, _)| self.ledger.position(*key));
        }
        for (_, call) in calls {
            out.push(Event::ToolUse(ToolUseEvent {
                tool_use_id: call.id.clone(),
                name: call.name.clone(),
                input: call.input,
                stop: false,
            }));
            out.push(Event::ToolUse(ToolUseEvent {
                tool_use_id: call.id,
                name: call.name,
                input: String::new(),
                stop: true,
            }));
        }
        Ok(())
    }
}
