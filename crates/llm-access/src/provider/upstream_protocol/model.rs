//! Keep protocol model evidence on the exact send, even if another retry
//! starts before the previous response stream finishes.
use llm_access_kiro::{
    inference::{same_reported_model, Decoder},
    wire::Event,
};
use serde::Serialize;

use super::{InFlight, Trace};

#[derive(Clone, Debug, Serialize)]
pub(super) struct Receipt {
    status: &'static str,
    // Do not duplicate the requested ID on the common exact-match path.
    #[serde(skip_serializing_if = "Option::is_none")]
    reported: Option<String>,
}

#[derive(Clone)]
pub(in crate::provider) struct ModelObserver {
    trace: Trace,
    attempt: usize,
    first: Option<String>,
    closed: bool,
}

impl InFlight {
    pub(in crate::provider) fn track_kiro_model(&self, response: &mut reqwest::Response) {
        response.extensions_mut().insert(ModelObserver {
            trace: self.trace.clone(),
            attempt: self.attempt,
            first: None,
            closed: false,
        });
    }
}

impl ModelObserver {
    pub(in crate::provider) fn observe(&mut self, decoder: &Decoder, events: &[Event]) {
        match decoder {
            Decoder::Responses(stream) => {
                for model in stream.reported_models().into_iter().flatten() {
                    self.record(model);
                }
                // A conflicting model ID closes model matching, but we still
                // need the terminal evidence on this exact send, not a retry.
                if let Some(receipt) = stream.terminal_receipt() {
                    let mut layers = self.trace.layers.lock();
                    if let Some(send) = layers.get_mut(&self.trace.index).and_then(|layer| {
                        self.attempt.checked_sub(layer.omitted + 1)
                            .and_then(|slot| layer.sends.get_mut(slot))
                    }) {
                        send.response_terminal.get_or_insert_with(|| Box::new(receipt));
                    }
                }
            },
            Decoder::Generate(_) if self.closed => {},
            Decoder::Generate(_) => {
                for event in events {
                    if let Event::AssistantResponse(message) = event {
                        if let Some(model) = &message.model_id {
                            self.record(model);
                        }
                    }
                }
            },
        }
    }

    fn record(&mut self, id: &str) {
        let id = id.trim();
        if self.closed || id.is_empty() || self.first.as_deref() == Some(id) {
            return;
        }
        let mut layers = self.trace.layers.lock();
        let Some(send) = layers.get_mut(&self.trace.index).and_then(|layer| {
            self.attempt
                .checked_sub(layer.omitted + 1)
                .and_then(|slot| layer.sends.get_mut(slot))
        }) else {
            // The bounded trace already evicted this attempt.
            self.closed = true;
            return;
        };
        let Some(expected) = send.model.as_deref() else { return };
        let mut receipt = Receipt {
            status: "matched",
            reported: None,
        };
        if !safe_id(id) {
            receipt.status = "unrecognized";
            self.closed = true;
        } else if let Some(first) = &self.first {
            if same_reported_model(first, id) {
                return;
            }
            receipt.status = "conflict";
            self.closed = true;
        } else {
            self.first = Some(id.to_owned());
            if !expected.eq_ignore_ascii_case(id) {
                receipt.status = if same_reported_model(expected, id) {
                    "alias"
                } else if expected.eq_ignore_ascii_case("auto")
                    || expected == crate::provider::kiro_decision::MODEL
                {
                    "resolved"
                } else {
                    "different"
                };
                receipt.reported = Some(id.to_owned());
            }
        }
        send.model_receipt = Some(receipt);
    }
}

// A model field is untrusted upstream data. Never retain URLs, resource
// ARNs, arbitrary text, tokens or opaque request identifiers from a peer.
fn safe_id(value: &str) -> bool {
    value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        && (value.eq_ignore_ascii_case("auto")
            || value == crate::provider::kiro_decision::MODEL
            || [
                "claude-",
                "gpt-",
                "kiro-",
                "deepseek-",
                "glm-",
                "qwen-",
                "minimax-",
                "nova-",
                "gemini-",
                "grok-",
            ]
            .iter()
            .any(|prefix| {
                value
                    .get(..prefix.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
            }))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::provider::upstream_protocol::{SendInfo, Wire, MAX_SENDS_PER_LAYER};

    fn sender(trace: &Trace) -> ModelObserver {
        observer(trace, Wire::KiroGenerate)
    }

    fn observer(trace: &Trace, protocol: Wire) -> ModelObserver {
        let send = trace.start(SendInfo {
            protocol,
            account: "fixture",
            model: Some("claude-opus-5.6"),
            scope: "inference",
        });
        ModelObserver {
            trace: send.trace.clone(),
            attempt: send.attempt,
            first: None,
            closed: false,
        }
    }

    #[test]
    fn delayed_models_cannot_label_another_attempt_or_copy_an_opaque_value() {
        let trace = Trace::default();
        let mut previous = sender(&trace);
        let mut latest = sender(&trace);
        let mut other = sender(&trace.at(1));
        latest.record("claude-opus-5.6");
        previous.record("claude-sonnet-5.6");
        other.record("https://example.invalid/private?secret");
        let sends = json!(trace);
        assert_eq!(sends[0]["model_receipt"]["status"], "different");
        assert_eq!(sends[1]["model_receipt"], json!({"status":"matched"}));
        assert_eq!(json!(trace.at(1))[0]["model_receipt"], json!({"status":"unrecognized"}));
        latest.record("claude-opus-5-6");
        assert_eq!(json!(trace)[1]["model_receipt"]["status"], "matched");
        latest.record("gpt-5.6-sol");
        assert_eq!(json!(trace)[1]["model_receipt"], json!({"status":"conflict"}));
    }

    #[test]
    fn terminal_receipt_is_attached_to_the_stream_that_returned_it() {
        use llm_access_kiro::canonical::Protocol;
        let trace = Trace::default();
        let mut previous = observer(&trace, Wire::KiroResponses);
        previous.record("claude-opus-5.6");
        previous.record("gpt-5.6-sol");
        let _retry = observer(&trace, Wire::KiroResponses);
        let mut stream = Decoder::new(Protocol::Responses);
        let end = json!({"type":"response.failed","response":{
            "status":"failed","error":{"message":"private-detail"},
            "output":[{"type":"function_call","name":"private-name","status":"incomplete"}]
        }});
        let batch = stream
            .push(format!("data: {end}\n\n").as_bytes())
            .expect("fixture");
        previous.observe(&stream, &batch);
        let sends = json!(trace);
        assert_eq!(sends[0]["model_receipt"]["status"], "conflict");
        assert_eq!(sends[0]["response_terminal"]["event"], "failed");
        assert_eq!(sends[0]["response_terminal"]["calls"], 1);
        assert_eq!(sends[0]["response_terminal"]["item_status"], "incomplete");
        assert!(sends[1].get("response_terminal").is_none());
        assert!(!sends.to_string().contains("private"));
    }

    #[test]
    fn an_evicted_attempt_cannot_relabel_the_first_retained_send() {
        let trace = Trace::default();
        let mut evicted = sender(&trace);
        let mut retained = sender(&trace);
        for _ in 1..MAX_SENDS_PER_LAYER {
            sender(&trace);
        }
        evicted.record("gpt-5.6-sol");
        assert!(json!(trace)[0].get("model_receipt").is_none());
        retained.record("claude-opus-5.6");
        assert_eq!(json!(trace)[0]["model_receipt"]["status"], "matched");
    }
}
