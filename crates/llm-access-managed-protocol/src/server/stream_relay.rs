//! Observe the entire SSE attempt and keep one downstream lifecycle while
//! replacing failed providers. Already delivered text cannot be retracted.
use std::collections::{BTreeMap, BTreeSet};

use axum::body::Bytes;
use llm_access_support::sse::{SseDecoder, SseEvent, encode_sse};
use serde_json::{Value, json};

use crate::{
    error_policy::ErrorPolicy,
    server::{SsePreludeDecision, classify_sse_attempt},
};

type Failure = (u16, String);
const MAX_PRELUDE_BYTES: usize = 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

pub struct Attempt {
    decoder: SseDecoder,
    prelude: Vec<SseEvent>,
    prelude_bytes: usize,
    committed: bool,
    completed: bool,
    received_bytes: usize,
    policy: ErrorPolicy,
    failure_event: Option<SseEvent>,
}

impl Default for Attempt {
    fn default() -> Self {
        Self {
            decoder: SseDecoder::new(16 * 1024 * 1024),
            prelude: Vec::new(),
            prelude_bytes: 0,
            committed: false,
            completed: false,
            received_bytes: 0,
            policy: ErrorPolicy::default(),
            failure_event: None,
        }
    }
}

impl Attempt {
    pub fn new(policy: ErrorPolicy) -> Self {
        Self {
            policy,
            ..Self::default()
        }
    }

    pub fn completed(&self) -> bool {
        self.completed && self.decoder.finish().is_ok()
    }

    /// Preserve structured protocol failures for provider-specific retry
    /// policy.
    pub fn take_failure_event(&mut self) -> Option<SseEvent> {
        self.failure_event.take()
    }

    pub fn push(&mut self, chunk: &[u8]) -> (Vec<SseEvent>, Option<Failure>) {
        self.received_bytes = self.received_bytes.saturating_add(chunk.len());
        if self.received_bytes > MAX_RESPONSE_BYTES {
            return (
                Vec::new(),
                Some((502, "Upstream response exceeds the bounded relay limit".into())),
            );
        }
        let events = match self.decoder.push(chunk) {
            Ok(events) => events,
            Err(error) => return (Vec::new(), Some((502, error.to_string()))),
        };
        let mut output = Vec::new();
        for event in events {
            // Never let an intermediate error reach the client, even if text
            // and the error arrived together in one TCP chunk.
            if let SsePreludeDecision::Failure(status, message) =
                classify_sse_attempt(&event, self.policy, false)
            {
                self.failure_event = Some(event);
                return (output, Some((status, message)));
            }
            let value = serde_json::from_str::<Value>(&event.data).unwrap_or_default();
            let kind = value["type"]
                .as_str()
                .or(event.event.as_deref())
                .unwrap_or("");
            let interrupted = kind == "response.incomplete"
                && value
                    .pointer("/response/incomplete_details/reason")
                    .and_then(Value::as_str)
                    == Some("interrupted");
            if kind == "response.incomplete" && !interrupted {
                return (output, Some((502, "Upstream response was incomplete".into())));
            }
            self.completed |= interrupted
                || matches!(kind, "response.completed" | "message_stop")
                || event.data.trim() == "[DONE]";
            if !self.committed {
                self.prelude_bytes += event.data.len();
                if self.prelude_bytes > MAX_PRELUDE_BYTES {
                    return (
                        output,
                        Some((502, "Upstream pre-output buffer limit exceeded".into())),
                    );
                }
                self.committed = interrupted
                    || matches!(
                        classify_sse_attempt(&event, self.policy, false),
                        SsePreludeDecision::Commit
                    );
                self.prelude.push(event);
                if self.committed {
                    output.append(&mut self.prelude);
                }
            } else {
                output.push(event);
            }
        }
        (output, None)
    }
}

#[derive(Default)]
pub struct Continuation {
    response_id: Option<String>,
    started: bool,
    sequence: u64,
    attempt: u64,
    partial_messages: BTreeMap<u64, Value>,
    indices: BTreeMap<u64, u64>,
    // Reasoning/checkpoint ciphertext authenticates the upstream item ID. Pin
    // it from output_item.added, before ciphertext may arrive in the done frame.
    bound_item_ids: BTreeSet<String>,
    next_offset: u64,
    tool_offset: u64,
    next_tool_offset: u64,
    open_blocks: BTreeSet<u64>,
    pending_tools: BTreeMap<u64, Vec<SseEvent>>,
    pending_tail: Vec<SseEvent>,
    // Completed output from previous attempts remains present in the final
    // Responses snapshot, consistent with the events already sent.
    output: BTreeMap<u64, Value>,
    prior_output: Vec<Value>,
}

impl Continuation {
    pub fn next_attempt(&mut self) -> Vec<Bytes> {
        let mut chunks: Vec<Bytes> = std::mem::take(&mut self.open_blocks)
            .into_iter()
            .map(|index| {
                encode_sse(
                    Some("content_block_stop"),
                    &json!({"type":"content_block_stop","index":index}).to_string(),
                )
            })
            .collect();
        for (index, mut item) in std::mem::take(&mut self.partial_messages) {
            item["status"] = json!("incomplete");
            let event = SseEvent { event: Some("response.output_item.done".into()), data: json!({"type":"response.output_item.done", "output_index":index, "item":item, "sequence_number":0}).to_string() };
            chunks.push(self.encode(event));
            self.output.insert(index, item);
        }
        self.attempt += 1;
        self.pending_tools.clear();
        self.pending_tail.clear();
        self.prior_output
            .extend(std::mem::take(&mut self.output).into_values());
        self.indices.clear();
        self.bound_item_ids.clear();
        self.tool_offset = self.next_tool_offset;
        chunks
    }

    pub fn forward(&mut self, event: SseEvent) -> Vec<Bytes> {
        let value = serde_json::from_str::<Value>(&event.data).unwrap_or_default();
        let kind = value["type"]
            .as_str()
            .or(event.event.as_deref())
            .unwrap_or("");
        let terminal =
            matches!(kind, "response.completed" | "message_stop") || event.data.trim() == "[DONE]";
        if terminal {
            let mut chunks = Vec::new();
            for events in std::mem::take(&mut self.pending_tools).into_values() {
                for event in events {
                    chunks.extend(self.render(event));
                }
            }
            for event in std::mem::take(&mut self.pending_tail) {
                chunks.extend(self.render(event));
            }
            chunks.extend(self.render(event));
            return chunks;
        }
        // Tools may already be executed by the client as soon as their done
        // frame arrives. Keep all tool frames until this attempt succeeds, so
        // a failed attempt cannot execute a tool and then replay it on fallback.
        let index = if kind.starts_with("content_block_") {
            value["index"].as_u64()
        } else {
            value["output_index"].as_u64()
        };
        if let Some(index) = index {
            let is_tool = (kind == "content_block_start"
                && value["content_block"]["type"] == "tool_use")
                || (kind == "response.output_item.added"
                    && value["item"]["type"] == "function_call");
            if is_tool {
                self.pending_tools.entry(index).or_default();
            }
            if let Some(events) = self.pending_tools.get_mut(&index) {
                events.push(event);
                return Vec::new();
            }
        }
        if kind == "message_delta" && !self.pending_tools.is_empty() {
            self.pending_tail.push(event);
            return Vec::new();
        }
        if value["object"] == "chat.completion.chunk" {
            let tools = value["choices"]
                .as_array()
                .is_some_and(|choices| choices.iter().any(|c| c["delta"]["tool_calls"].is_array()));
            let finish = !self.pending_tail.is_empty()
                && value["choices"].as_array().is_some_and(|choices| {
                    choices
                        .iter()
                        .any(|c| c["finish_reason"].as_str().is_some())
                });
            if tools || finish {
                self.pending_tail.push(event);
                return Vec::new();
            }
        }
        self.render(event)
    }

    fn render(&mut self, mut event: SseEvent) -> Vec<Bytes> {
        let Ok(mut value) = serde_json::from_str::<Value>(&event.data) else {
            return vec![encode_sse(event.event.as_deref(), &event.data)];
        };
        let kind = value["type"]
            .as_str()
            .or(event.event.as_deref())
            .unwrap_or("")
            .to_string();
        if matches!(kind.as_str(), "response.created" | "message_start") {
            if self.started {
                return Vec::new();
            }
            self.started = true;
        }
        if kind == "response.in_progress" && self.attempt > 0 {
            return Vec::new();
        }
        for pointer in ["/response/id", "/message/id", "/response_id"] {
            if let Some(id) = value.pointer_mut(pointer) {
                if let Some(original) = &self.response_id {
                    *id = json!(original);
                } else if let Some(id) = id.as_str() {
                    self.response_id = Some(id.into());
                }
            }
        }
        if self.attempt > 0 {
            if replay_bound_item(&value["item"])
                && let Some(id) = value["item"]["id"].as_str()
            {
                self.bound_item_ids.insert(id.to_owned());
            }
            if kind.starts_with("response.reasoning_")
                && let Some(id) = value["item_id"].as_str()
            {
                self.bound_item_ids.insert(id.to_owned());
            }
            for pointer in ["/item_id", "/item/id", "/item/call_id"] {
                if let Some(id) = value.pointer_mut(pointer) {
                    if let Some(original) = id.as_str() {
                        if pointer != "/item/call_id" && self.bound_item_ids.contains(original) {
                            continue;
                        }
                        *id = json!(format!("{original}-fallback-{}", self.attempt));
                    }
                }
            }
            if let Some(output) = value
                .pointer_mut("/response/output")
                .and_then(Value::as_array_mut)
            {
                for item in output {
                    let bound = replay_bound_item(item);
                    for field in ["id", "call_id"] {
                        if field == "id" && bound {
                            continue;
                        }
                        if let Some(id) = item.get_mut(field) {
                            if let Some(original) = id.as_str() {
                                *id = json!(format!("{original}-fallback-{}", self.attempt));
                            }
                        }
                    }
                }
            }
        }
        if value["object"] == "chat.completion.chunk" {
            if let Some(original) = &self.response_id {
                value["id"] = json!(original);
            } else {
                self.response_id = value["id"].as_str().map(str::to_owned);
            }
            if let Some(choices) = value["choices"].as_array_mut() {
                for choice in choices {
                    if self.attempt > 0 {
                        if let Some(delta) = choice["delta"].as_object_mut() {
                            delta.remove("role");
                        }
                    }
                    if let Some(calls) = choice["delta"]["tool_calls"].as_array_mut() {
                        for call in calls {
                            let index = call["index"].as_u64().unwrap_or(0) + self.tool_offset;
                            call["index"] = json!(index);
                            self.next_tool_offset = self.next_tool_offset.max(index + 1);
                        }
                    }
                }
            }
        }
        if let Some(index) = value["output_index"].as_u64() {
            let index = self.index(index);
            value["output_index"] = json!(index);
            if kind == "response.output_item.added" && value["item"]["type"] == "message" {
                self.partial_messages.insert(index, value["item"].clone());
            }
            if let Some(item) = self.partial_messages.get_mut(&index) {
                if kind == "response.content_part.added" {
                    if let Some(content) = item["content"].as_array_mut() {
                        content.push(value["part"].clone());
                    }
                }
                if kind == "response.output_text.delta" {
                    if let Some(Value::String(current)) = item.pointer_mut(&format!(
                        "/content/{}/text",
                        value["content_index"].as_u64().unwrap_or(0)
                    )) {
                        current.push_str(value["delta"].as_str().unwrap_or(""));
                    }
                }
            }
            if kind == "response.output_item.done" {
                self.partial_messages.remove(&index);
                self.output.insert(index, value["item"].clone());
            }
        }
        if let Some(index) = value["index"]
            .as_u64()
            .filter(|_| kind.starts_with("content_block_"))
        {
            let index = self.index(index);
            value["index"] = json!(index);
            if kind == "content_block_start" {
                self.open_blocks.insert(index);
            }
            if kind == "content_block_stop" {
                self.open_blocks.remove(&index);
            }
        }
        if kind == "response.completed" {
            if let Some(output) = value["response"]["output"].as_array_mut() {
                let ordered: BTreeMap<_, _> = std::mem::take(output)
                    .into_iter()
                    .enumerate()
                    .map(|(index, item)| (self.index(index as u64), item))
                    .collect();
                let mut combined = self.prior_output.clone();
                combined.extend(ordered.into_values());
                *output = combined;
            }
        }
        event.data = value.to_string();
        vec![self.encode(event)]
    }

    fn index(&mut self, original: u64) -> u64 {
        *self.indices.entry(original).or_insert_with(|| {
            let index = self.next_offset;
            self.next_offset += 1;
            index
        })
    }

    fn encode(&mut self, mut event: SseEvent) -> Bytes {
        if let Ok(mut value) = serde_json::from_str::<Value>(&event.data) {
            if value.get("sequence_number").is_some() {
                value["sequence_number"] = json!(self.sequence);
                self.sequence += 1;
                event.data = value.to_string();
            }
        }
        encode_sse(event.event.as_deref(), &event.data)
    }
}

fn replay_bound_item(item: &Value) -> bool {
    matches!(item["type"].as_str(), Some("reasoning" | "compaction" | "context_compaction"))
        || item["encrypted_content"]
            .as_str()
            .is_some_and(|content| !content.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn event(kind: &str, value: Value) -> SseEvent {
        SseEvent {
            event: Some(kind.into()),
            data: value.to_string(),
        }
    }

    fn decode(chunks: Vec<Bytes>) -> Vec<SseEvent> {
        let mut decoder = SseDecoder::new(1024 * 1024);
        let events = chunks
            .into_iter()
            .flat_map(|chunk| decoder.push(&chunk).expect("valid relayed SSE"))
            .collect();
        assert!(decoder.finish().is_ok());
        events
    }

    #[test]
    fn encrypted_item_ids_survive_nested_fallbacks_and_late_ciphertext() {
        for kind in ["reasoning", "compaction", "context_compaction"] {
            let mut inner = Continuation::default();
            let mut outer = Continuation::default();
            inner.next_attempt();
            inner.next_attempt();
            outer.next_attempt();
            let id = if kind == "reasoning" { "rs_native" } else { "cmp_native" };
            let added = json!({"id":id,"type":kind,"summary":[]});
            let mut done = added.clone();
            done["encrypted_content"] = json!("ciphertext-authenticating-the-native-id");
            let frames = [
                json!({"type":"response.output_item.added","output_index":0,"item":added}),
                json!({"type":"response.reasoning_summary_text.delta","output_index":0,"item_id":id,"delta":"summary"}),
                json!({"type":"response.output_item.done","output_index":0,"item":done}),
                json!({"type":"response.completed","response":{"output":[done]}}),
            ];
            for frame in frames {
                let kind = frame["type"].as_str().expect("event type").to_owned();
                let inner_frames = decode(inner.forward(event(&kind, frame)));
                let forwarded: Vec<_> = inner_frames
                    .into_iter()
                    .flat_map(|frame| decode(outer.forward(frame)))
                    .collect();
                assert_eq!(forwarded.len(), 1);
                let frame: Value = serde_json::from_str(&forwarded[0].data).expect("JSON");
                for pointer in ["/item/id", "/item_id", "/response/output/0/id"] {
                    if let Some(value) = frame.pointer(pointer) {
                        assert_eq!(value, id);
                    }
                }
                for pointer in ["/item/encrypted_content", "/response/output/0/encrypted_content"] {
                    if let Some(value) = frame.pointer(pointer) {
                        assert_eq!(value, &done["encrypted_content"]);
                    }
                }
            }
        }
    }

    #[test]
    fn final_snapshot_keeps_bound_ids_while_tools_keep_their_attempt_namespace() {
        let mut relay = Continuation::default();
        relay.next_attempt();
        let reasoning = json!({"type":"reasoning","id":"rs_native","summary":[],"encrypted_content":"native-ciphertext"});
        let tool = json!({"type":"function_call","id":"fc_tool","call_id":"call_tool","name":"lookup","arguments":"{}"});
        for kind in ["response.output_item.added", "response.output_item.done"] {
            assert!(
                relay
                    .forward(event(kind, json!({"type":kind,"output_index":1,"item":tool})))
                    .is_empty()
            );
        }
        let frames = decode(relay.forward(event(
            "response.completed",
            json!({
                "type":"response.completed","response":{"output":[reasoning,tool]}
            }),
        )));
        assert_eq!(frames.len(), 3);
        for frame in &frames[..2] {
            let frame: Value = serde_json::from_str(&frame.data).expect("JSON");
            assert_eq!(frame["item"]["id"], "fc_tool-fallback-1");
            assert_eq!(frame["item"]["call_id"], "call_tool-fallback-1");
        }
        let frame: Value = serde_json::from_str(&frames[2].data).expect("JSON");
        let output = frame["response"]["output"].as_array().expect("output");
        assert!(output.contains(&reasoning));
        let tool = output
            .iter()
            .find(|item| item["type"] == "function_call")
            .expect("tool");
        assert_eq!(tool["id"], "fc_tool-fallback-1");
        assert_eq!(tool["call_id"], "call_tool-fallback-1");
    }

    #[test]
    fn kiro_stream_timeout_preserves_account_retry_status() {
        let mut attempt = Attempt::default();
        let (_, failure) = attempt.push(b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"code\":\"stream_token_idle_timeout\",\"message\":\"idle\",\"retry_target\":\"different_account\"}}\n\n");
        assert_eq!(failure, Some((504, "idle".into())));
        assert!(!attempt.completed());
    }

    #[test]
    fn detects_failure_after_text_in_same_chunk_and_at_every_byte_boundary() {
        let bytes = b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\nevent: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"overloaded_error\",\"message\":\"overloaded\"}}}\n\n";
        for split in 0..=bytes.len() {
            let mut attempt = Attempt::default();
            let (mut seen, first_error) = attempt.push(&bytes[..split]);
            let (rest, second_error) = attempt.push(&bytes[split..]);
            seen.extend(rest);
            assert_eq!(first_error.or(second_error).expect("failure").0, 503);
            assert_eq!(seen.len(), 1);
            assert!(!attempt.completed());
        }
    }

    #[test]
    fn continuation_keeps_response_identity_and_partial_text_and_discards_partial_tool() {
        let mut relay = Continuation::default();
        for (kind, value) in [
            (
                "response.created",
                json!({"type":"response.created", "response":{"id":"original","output":[]}}),
            ),
            (
                "response.output_item.added",
                json!({"type":"response.output_item.added","output_index":0,"item":{"id":"msg","type":"message","content":[]}}),
            ),
            (
                "response.content_part.added",
                json!({"type":"response.content_part.added","output_index":0,"content_index":0,"part":{"type":"output_text","text":""}}),
            ),
            (
                "response.output_text.delta",
                json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"partial"}),
            ),
        ] {
            relay.forward(event(kind, value));
        }
        assert!(relay.forward(event("response.output_item.added", json!({"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"tool","name":"delete","arguments":""}}))).is_empty());
        let closed = relay.next_attempt();
        assert_eq!(closed.len(), 1);
        assert!(String::from_utf8_lossy(&closed[0]).contains("partial"));
        assert!(
            relay
                .forward(event(
                    "response.created",
                    json!({"type":"response.created","response":{"id":"replacement","output":[]}})
                ))
                .is_empty()
        );
        let chunk = relay.forward(event("response.output_text.delta", json!({"type":"response.output_text.delta","response_id":"replacement","output_index":0,"delta":"answer"})));
        let wire = String::from_utf8_lossy(&chunk[0]);
        assert!(wire.contains("\"output_index\":1"));
        assert!(wire.contains("\"response_id\":\"original\""));
        let chunk = relay.forward(event("response.completed", json!({"type":"response.completed","response":{"id":"replacement","output":[{"id":"msg","type":"message","content":[]}]}})));
        let wire = String::from_utf8_lossy(&chunk[0]);
        assert!(wire.contains("partial"));
        assert!(wire.contains("msg-fallback-1"));
        assert!(!wire.contains("delete"));
    }
    #[test]
    fn completed_tools_wait_for_success_and_anthropic_tail_follows_tool_blocks() {
        let mut relay = Continuation::default();
        for (kind, value) in [
            (
                "content_block_start",
                json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call","name":"write","input":{}}}),
            ),
            (
                "content_block_delta",
                json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{}"}}),
            ),
            ("content_block_stop", json!({"type":"content_block_stop","index":0})),
            ("message_delta", json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}})),
        ] {
            assert!(relay.forward(event(kind, value)).is_empty());
        }
        let wire: Vec<_> = relay
            .forward(event("message_stop", json!({"type":"message_stop"})))
            .into_iter()
            .map(|b| String::from_utf8(b.to_vec()).expect("utf8"))
            .collect();
        assert_eq!(wire.len(), 5);
        assert!(wire[0].contains("content_block_start"));
        assert!(wire[2].contains("content_block_stop"));
        assert!(wire[3].contains("message_delta"));
        assert!(wire[4].contains("message_stop"));

        let mut relay = Continuation::default();
        assert!(relay.forward(event("response.output_item.added", json!({"type":"response.output_item.added","output_index":0,"item":{"id":"tool","type":"function_call","call_id":"call","name":"write","arguments":"{}"}}))).is_empty());
        assert!(relay.forward(event("response.output_item.done", json!({"type":"response.output_item.done","output_index":0,"item":{"id":"tool","type":"function_call","call_id":"call","name":"write","arguments":"{}"}}))).is_empty());
        assert!(
            relay.next_attempt().is_empty(),
            "even a completed tool from a failed attempt must not execute"
        );
        let wire = relay.forward(event(
            "response.completed",
            json!({"type":"response.completed","response":{"output":[]}}),
        ));
        assert!(!String::from_utf8_lossy(&wire[0]).contains("write"));
    }
}
