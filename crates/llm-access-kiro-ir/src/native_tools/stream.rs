//! Bounded argument assembly for translated calls. Do not expose a tool
//! start before the complete object has been validated and reversed.
use std::{
    collections::{HashSet, VecDeque},
    fmt,
    sync::atomic::Ordering,
};

use llm_access_kiro_wire::wire::ToolUseEvent;
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::{Map, Value};

use super::ToolBridge;

const MAX_PENDING: usize = 64;
const MAX_CALLS: usize = 1024;
const MAX_CALL_BYTES: usize = 4 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 8 * 1024 * 1024;

struct UniqueArgs;
impl<'de> Visitor<'de> for UniqueArgs {
    type Value = Map<String, Value>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("one object with unique parameter names")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Self::Value, A::Error> {
        let mut args = Map::new();
        while let Some(key) = entries.next_key::<String>()? {
            if args.len() >= 64 || key.len() > 128 || args.contains_key(&key) {
                return Err(serde::de::Error::custom("invalid parameter set"));
            }
            args.insert(key, entries.next_value()?);
        }
        Ok(args)
    }
}

fn object(input: &str) -> Result<Map<String, Value>, &'static str> {
    let mut de = serde_json::Deserializer::from_str(input);
    let map = (&mut de)
        .deserialize_map(UniqueArgs)
        .map_err(|_| "argument_json")?;
    de.end().map_err(|_| "argument_json")?;
    Ok(map)
}

/// Per-response state. No fragment may cross a model turn or a session.
#[derive(Default)]
pub struct ToolStream {
    bridge: ToolBridge,
    seen: HashSet<String>,
    pending: VecDeque<ToolUseEvent>,
    // The Responses decoder emits a complete group in a single batch.
    // Hold its earlier calls until the last one can be restored too.
    deferred_stops: usize,
    // An unmodified function at the front of the queue retains streaming
    // delivery. Keep just its identity until the last fragment.
    passthrough: Option<(String, String)>,
    bytes: usize,
    failed: bool,
}

impl ToolStream {
    /// Cloning the plan shares only rules and aggregate counters.
    pub fn new(bridge: &ToolBridge) -> Self {
        Self {
            bridge: bridge.clone(),
            ..Self::default()
        }
    }

    /// Without an active mapping, use the original zero-copy stream path.
    pub fn active(&self) -> bool {
        self.bridge
            .0
            .as_ref()
            .is_some_and(|plan| plan.claude.is_some() || !plan.bindings.is_empty() || !plan.client.is_empty())
    }

    /// Number of waiting calls, including calls held behind an earlier one.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// Begin a decoder-confirmed group. Generate deltas use the ordinary
    /// streaming path, since a Generate frame is not a terminal snapshot.
    pub fn group_response_calls(&mut self, count: usize) {
        self.deferred_stops = count.saturating_sub(1);
    }

    /// Whether an emitted ID is already being assembled or has finished.
    pub fn seen(&self, id: &str) -> bool {
        self.seen.contains(id)
    }

    fn reject(&mut self, reason: &'static str) {
        if let Some(plan) = &self.bridge.0 {
            let _ = plan.rejected.set(reason);
        }
        self.failed = true;
        self.deferred_stops = 0;
        self.passthrough = None;
        self.pending.clear();
        self.bytes = 0;
    }

    /// Reject truncated calls rather than forwarding empty arguments.
    pub fn finish(&mut self) -> Result<(), &'static str> {
        if self.pending.is_empty() && self.passthrough.is_none() && self.deferred_stops == 0 {
            return Ok(());
        }
        self.reject("incomplete");
        Err("incomplete")
    }

    /// Accept interleaved deltas. Completed calls are released in first-seen
    /// order, and only mapped arguments are parsed and re-serialized.
    pub fn push(&mut self, event: &ToolUseEvent) -> Result<Vec<ToolUseEvent>, &'static str> {
        if self.failed {
            return Err("invalid_sequence");
        }
        let result = self.accept(event);
        if let Err(reason) = &result {
            self.reject(reason);
        }
        result
    }

    fn accept(&mut self, event: &ToolUseEvent) -> Result<Vec<ToolUseEvent>, &'static str> {
        let Some(plan) = &self.bridge.0 else { return Ok(vec![event.clone()]) };
        let id = &event.tool_use_id;
        if let Some((_, name)) = self.passthrough.as_ref().filter(|(open, _)| open == id) {
            if !event.name.is_empty() && name != &event.name {
                return Err("invalid_sequence");
            }
            let mut item = event.clone();
            item.name.clone_from(name);
            let mut ready = vec![item];
            if event.stop {
                self.passthrough = None;
                ready.extend(self.release()?);
            }
            return Ok(ready);
        }
        if id.is_empty()
            || id.len() > 512
            || self.bytes.saturating_add(event.input.len()) > MAX_TOTAL_BYTES
        {
            return Err("budget");
        }
        let call = if let Some(pos) = self.pending.iter().position(|c| c.tool_use_id == *id) {
            let item = self.pending.get_mut(pos).ok_or("invalid_sequence")?;
            if item.stop || (!event.name.is_empty() && item.name != event.name) {
                return Err("invalid_sequence");
            }
            item
        } else {
            if self.pending.len() + usize::from(self.passthrough.is_some()) >= MAX_PENDING
                || self.seen.len() >= MAX_CALLS
            {
                return Err("budget");
            }
            if !plan.names.contains(&event.name) {
                return Err("undeclared");
            }
            if !self.seen.insert(id.to_owned()) {
                return Err("invalid_sequence");
            }
            if self.deferred_stops == 0
                && self.pending.is_empty()
                && self.passthrough.is_none()
                && !plan
                    .bindings
                    .iter()
                    .any(|binding| binding.target == event.name)
                && !plan.client.iter().any(|tool| tool.target() == event.name)
            {
                if !event.stop {
                    self.passthrough = Some((id.clone(), event.name.clone()));
                }
                return Ok(vec![event.clone()]);
            }
            self.pending.push_back(ToolUseEvent {
                name: event.name.clone(),
                tool_use_id: id.clone(),
                input: String::new(),
                stop: false,
            });
            self.pending.back_mut().ok_or("invalid_sequence")?
        };
        if call.input.len().saturating_add(event.input.len()) > MAX_CALL_BYTES {
            return Err("budget");
        }
        call.input.push_str(&event.input);
        self.bytes += event.input.len();
        call.stop = event.stop;
        if self.passthrough.is_some() || !event.stop {
            return Ok(Vec::new());
        }
        if self.deferred_stops > 0 {
            self.deferred_stops -= 1;
            return Ok(Vec::new());
        }
        self.release()
    }

    fn release(&mut self) -> Result<Vec<ToolUseEvent>, &'static str> {
        let plan = self.bridge.0.as_ref().ok_or("invalid_sequence")?;
        let mut ready = Vec::new();
        let mut restored = Vec::new();
        let mut custom = 0;
        while self.pending.front().is_some_and(|c| c.stop) {
            let mut next = self.pending.pop_front().ok_or("invalid_sequence")?;
            self.bytes = self.bytes.saturating_sub(next.input.len());
            if let Some(binding) = plan.bindings.iter().find(|b| b.target == next.name) {
                let mut obj = object(&next.input)?;
                binding.reverse(&mut obj)?;
                next.input = serde_json::to_string(&obj).map_err(|_| "argument_json")?;
                next.name.clone_from(&binding.wire);
                restored.push(binding);
            } else if let Some(tool) = plan.client.iter().find(|client| client.target() == next.name) {
                let args = Value::Object(object(&next.input)?);
                if !tool.accepts(&args) {
                    return Err("argument_shape");
                }
                next.name.clone_from(&tool.wire);
                custom += 1;
            }
            ready.push(next);
        }
        if custom > 0 {
            plan.client_restored.fetch_add(custom, Ordering::Relaxed);
        }
        if !restored.is_empty() {
            plan.restored.fetch_add(restored.len(), Ordering::Relaxed);
            for binding in restored {
                binding.restored.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(ready)
    }
}
