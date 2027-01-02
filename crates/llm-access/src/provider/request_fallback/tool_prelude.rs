//! A single, bounded window between the native Messages relay and the
//! downstream client. The shared relay still commits on public reasoning.
//! Only a local argument failure may replace a still-private summary.
use std::{sync::atomic::Ordering, time::Duration};

use llm_access_support::sse::SseEvent;
use serde_json::{json, Value};
use tokio::time::Instant;

use super::{PendingFallback, Segment};

const WINDOW_MS: u64 = 150;
const MAX_BYTES: usize = 64 * 1024;
const MAX_EVENTS: usize = 128;

pub(super) struct Window {
    enabled: bool,
    started: Option<Instant>,
    frames: Vec<SseEvent>,
    bytes: usize,
}

fn eligible(pending: &PendingFallback) -> bool {
    matches!(pending.segment, Segment::Native(_))
        && !pending.segments.is_empty()
        && !pending.automatic.stopped.load(Ordering::Acquire)
        && pending
            .key
            .fallback
            .graph
            .as_ref()
            .is_none_or(|g| g.continue_after_stream_failure)
}

fn invalid_arguments(message: &str) -> bool {
    const PREFIX: &str = "AWS Bedrock Runtime stream failed (InconsistentResponseStream): \
                          CreateResponse function arguments are not an unambiguous JSON object (";
    if let Some(reason) = message
        .strip_prefix(PREFIX)
        .and_then(|s| s.strip_suffix(')'))
    {
        return matches!(
            reason,
            "missing"
                | "not_object"
                | "incomplete"
                | "invalid_json"
                | "invalid_string"
                | "duplicate_or_budget"
        );
    }
    let restore = message
        .strip_prefix("AWS Bedrock Runtime stream failed (InvalidClientToolArguments): ")
        .unwrap_or(message);
    restore.starts_with("Could not restore the client's tool call (") && restore.ends_with(')')
}

// Return Some(true) only for visible summary text. Any unknown kind,
// nonempty text, tool, redaction, or terminal frame closes the window.
fn summary_frame(frame: &SseEvent) -> Option<bool> {
    let body = serde_json::from_str::<Value>(&frame.data).ok()?;
    let kind = body["type"].as_str()?;
    if frame.event.as_deref().is_some_and(|event| event != kind) {
        return None;
    }
    match kind {
        "message_start" if body["message"]["content"].as_array()?.is_empty() => Some(false),
        "ping" | "content_block_stop" => Some(false),
        "content_block_start" => {
            let b = &body["content_block"];
            match b["type"].as_str()? {
                "thinking" => Some(!b["thinking"].as_str()?.is_empty()),
                "text" if b["text"] == "" => Some(false),
                _ => None,
            }
        },
        "content_block_delta" => {
            let delta = &body["delta"];
            match delta["type"].as_str()? {
                "thinking_delta" => Some(!delta["thinking"].as_str()?.is_empty()),
                "signature_delta" => Some(false),
                "text_delta" if delta["text"] == "" => Some(false),
                _ => None,
            }
        },
        _ => None,
    }
}

impl Window {
    pub(super) fn new(pending: &PendingFallback) -> Self {
        Self {
            enabled: eligible(pending)
                && pending
                    .deps
                    .native_tools
                    .as_ref()
                    .is_some_and(|tools| tools.claude_tools_active()),
            started: None,
            frames: Vec::new(),
            bytes: 0,
        }
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.started
            .map(|start| start + Duration::from_millis(WINDOW_MS))
    }

    pub(super) fn stage(
        &mut self,
        pending: &PendingFallback,
        events: Vec<SseEvent>,
    ) -> Vec<SseEvent> {
        if !self.enabled || events.is_empty() {
            return events;
        }
        let now = Instant::now();
        let mut visible = self.started.is_some();
        let mut bytes = self.bytes;
        let mut reason = None;
        if self.deadline().is_some_and(|end| now >= end) {
            reason = Some("deadline");
        } else if self.frames.len() + events.len() > MAX_EVENTS {
            reason = Some("capacity");
        } else {
            for frame in &events {
                bytes += frame.data.len() + frame.event.as_ref().map_or(0, String::len);
                if bytes > MAX_BYTES {
                    reason = Some("capacity");
                    break;
                }
                let Some(summary) = summary_frame(frame) else {
                    reason = Some("forward");
                    break;
                };
                visible |= summary;
            }
        }
        if reason.is_some() || !visible {
            let mut queued = self.flush(pending, reason.unwrap_or("forward"));
            if queued.is_empty() {
                return events;
            }
            queued.extend(events);
            return queued;
        }
        self.started.get_or_insert(now);
        self.frames.extend(events);
        self.bytes = bytes;
        Vec::new()
    }

    pub(super) fn discard_failure(
        &mut self,
        pending: &PendingFallback,
        failure: &(u16, String),
    ) -> bool {
        if failure.0 != 502
            || !self.deadline().is_some_and(|end| Instant::now() < end)
            || !invalid_arguments(&failure.1)
            || !eligible(pending)
            || !pending.allows_failure(failure.0, &failure.1)
        {
            return false;
        }
        drop(self.flush(pending, "invalid_arguments"));
        true
    }

    pub(super) fn flush(
        &mut self,
        pending: &PendingFallback,
        reason: &'static str,
    ) -> Vec<SseEvent> {
        self.enabled = false;
        if let Some(start) = self.started.take() {
            let meta = json!({
                "reason":reason, "limit_ms":WINDOW_MS, "elapsed_ms":start.elapsed().as_millis(),
                "events":self.frames.len(), "bytes":self.bytes
            });
            let id = pending.current_id();
            pending.journal.summary_windows.lock().insert(id, meta);
        }
        std::mem::take(&mut self.frames)
    }
}
