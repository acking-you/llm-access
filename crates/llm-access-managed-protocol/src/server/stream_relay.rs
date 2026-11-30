//! Bound empty SSE preludes and forward output without retaining or rewriting
//! it. Once output is forwarded, callers must never replace the selected node.

use axum::body::Bytes;
use llm_access_support::sse::{SseDecoder, SseEvent, encode_sse};
use serde_json::Value;

use crate::{
    error_policy::ErrorPolicy,
    server::{SsePreludeDecision, classify_sse_attempt},
};

type Failure = (u16, String);
const MAX_PRELUDE_BYTES: usize = 1024 * 1024;
const MAX_PRELUDE_EVENTS: usize = 1024;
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

    /// Output has been returned to the caller; replacing this node is
    /// forbidden.
    pub fn committed(&self) -> bool {
        self.committed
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
        self.push_inner(chunk, || None)
    }

    /// Consult the native Messages retry policy only on a pre-output refusal.
    pub fn push_with_native_refusal<'a>(
        &mut self,
        chunk: &[u8],
        refusal_failure: impl Fn() -> Option<&'a str>,
    ) -> (Vec<SseEvent>, Option<Failure>) {
        self.push_inner(chunk, refusal_failure)
    }

    fn push_inner<'a>(
        &mut self,
        chunk: &[u8],
        refusal_failure: impl Fn() -> Option<&'a str>,
    ) -> (Vec<SseEvent>, Option<Failure>) {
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
            if event.data.trim().is_empty() {
                continue;
            }
            // Let callers retry a pre-output failure or forward a terminal
            // failure once output has been committed, including in this chunk.
            let commits = match classify_sse_attempt(&event, self.policy, false) {
                SsePreludeDecision::Failure(status, message) => {
                    self.failure_event = Some(event);
                    return (output, Some((status, message)));
                },
                SsePreludeDecision::Commit => true,
                SsePreludeDecision::Prelude => false,
            };
            let value = serde_json::from_str::<Value>(&event.data).unwrap_or_default();
            let kind = value["type"]
                .as_str()
                .or(event.event.as_deref())
                .unwrap_or("");
            if !self.committed
                && kind == "message_delta"
                && value["delta"]["stop_reason"] == "refusal"
                && let Some(message) = refusal_failure()
            {
                return (output, Some((403, message.into())));
            }
            let interrupted = kind == "response.incomplete"
                && value
                    .pointer("/response/incomplete_details/reason")
                    .and_then(Value::as_str)
                    == Some("interrupted");
            if kind == "response.incomplete" && !interrupted {
                self.failure_event = Some(event);
                return (output, Some((502, "Upstream response was incomplete".into())));
            }
            self.completed |= interrupted
                || matches!(kind, "response.completed" | "message_stop")
                || event.data.trim() == "[DONE]";
            if !self.committed && (commits || interrupted) {
                self.committed = true;
                output = std::mem::take(&mut self.prelude);
                output.push(event);
                self.prelude_bytes = 0;
            } else if !self.committed {
                self.prelude_bytes +=
                    event.data.len() + event.event.as_ref().map_or(0, String::len);
                if self.prelude_bytes > MAX_PRELUDE_BYTES
                    || self.prelude.len() >= MAX_PRELUDE_EVENTS
                {
                    return (
                        output,
                        Some((502, "Upstream pre-output buffer limit exceeded".into())),
                    );
                }
                self.prelude.push(event);
            } else {
                output.push(event);
            }
        }
        (output, None)
    }
}

/// Preserve upstream IDs, signatures, indices and payloads verbatim.
pub fn encode_event(event: SseEvent) -> Bytes {
    encode_sse(event.event.as_deref(), &event.data)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn frame(value: Value) -> Bytes {
        encode_sse(value["type"].as_str(), &value.to_string())
    }

    #[test]
    fn thinking_text_and_tools_commit_at_every_network_boundary() {
        for output in [
            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"working"}}),
            json!({"type":"response.reasoning_summary_text.delta","item_id":"rs_native","delta":"working"}),
            json!({"choices":[{"delta":{"reasoning_content":"working"}}]}),
            json!({"type":"response.output_text.delta","delta":"answer"}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"native-tool","name":"write","input":{}}}),
            json!({"type":"response.output_item.added","item":{"type":"function_call","id":"fc_native","call_id":"call_native","name":"write","arguments":""}}),
        ] {
            let bytes = frame(output.clone());
            for split in 0..=bytes.len() {
                let mut attempt = Attempt::default();
                let (mut events, failure) = attempt.push(&bytes[..split]);
                assert!(failure.is_none());
                let (rest, failure) = attempt.push(&bytes[split..]);
                events.extend(rest);
                assert!(failure.is_none());
                assert!(attempt.committed());
                assert_eq!(events.len(), 1);
                assert_eq!(serde_json::from_str::<Value>(&events[0].data).expect("JSON"), output);
                assert!(attempt.prelude.is_empty());
                assert_eq!(attempt.prelude.capacity(), 0);
            }
        }
    }

    #[test]
    fn thinking_does_not_accumulate_until_completion() {
        let mut attempt = Attempt::default();
        let bytes = frame(
            json!({"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"x".repeat(4096)}}),
        );
        // More than the former 1 MiB speculative limit, with no terminal event.
        for _ in 0..512 {
            let (events, failure) = attempt.push(&bytes);
            assert!(failure.is_none());
            assert_eq!(events.len(), 1);
            assert!(attempt.prelude.is_empty());
            assert_eq!(attempt.prelude.capacity(), 0);
        }
        assert!(!attempt.completed());
    }

    #[test]
    fn lifecycle_only_failures_remain_retryable_and_bounded() {
        let start =
            frame(json!({"type":"message_start","message":{"id":"discarded","content":[]}}));
        let mut attempt = Attempt::default();
        assert!(attempt.push(&start).0.is_empty());
        let (events, failure) = attempt.push(&frame(
            json!({"type":"error","error":{"type":"overloaded_error","message":"busy"}}),
        ));
        assert!(events.is_empty());
        assert_eq!(failure, Some((503, "busy".into())));
        assert!(!attempt.committed());
        let mut attempt = Attempt::default();
        for _ in 0..MAX_PRELUDE_EVENTS {
            assert!(attempt.push(&start).1.is_none());
        }
        assert!(attempt.push(&start).1.is_some());
        assert!(!attempt.committed());
        let mut attempt = Attempt::default();
        let oversized_name = encode_sse(
            Some(&"x".repeat(MAX_PRELUDE_BYTES)),
            r#"{"type":"message_start","message":{"content":[]}}"#,
        );
        assert!(attempt.push(&oversized_name).1.is_some());
        assert!(!attempt.committed());
    }

    #[test]
    fn failure_after_output_preserves_the_original_event_in_the_same_chunk() {
        let failure = json!({"type":"response.failed","response":{"id":"native","error":{"code":"overloaded_error","message":"busy","extra":"preserved"}}});
        let mut bytes =
            frame(json!({"type":"response.reasoning_summary_text.delta","delta":"working"}))
                .to_vec();
        bytes.extend_from_slice(&frame(failure.clone()));
        for split in 0..=bytes.len() {
            let mut attempt = Attempt::default();
            let (mut events, first_error) = attempt.push(&bytes[..split]);
            let (rest, last_error) = attempt.push(&bytes[split..]);
            events.extend(rest);
            assert_eq!(events.len(), 1);
            assert_eq!(first_error.or(last_error), Some((503, "busy".into())));
            assert!(attempt.committed());
            assert!(!attempt.completed());
            let event = attempt.take_failure_event().expect("failure");
            assert_eq!(serde_json::from_str::<Value>(&event.data).expect("JSON"), failure);
        }
    }

    #[test]
    fn encrypted_items_and_tool_ids_are_forwarded_without_rewriting() {
        let mut attempt = Attempt::default();
        for item in [
            json!({"type":"reasoning","id":"rs_native","summary":[],"encrypted_content":"ciphertext-bound-to-id"}),
            json!({"type":"function_call","id":"fc_native","call_id":"call_native","name":"write","arguments":"{}"}),
        ] {
            let bytes =
                frame(json!({"type":"response.output_item.done","output_index":0,"item":item}));
            let (events, failure) = attempt.push(&bytes);
            assert!(failure.is_none());
            assert_eq!(events.len(), 1);
            assert_eq!(encode_event(events.into_iter().next().expect("event")), bytes);
        }
    }
}
