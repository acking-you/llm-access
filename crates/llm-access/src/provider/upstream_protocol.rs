//! Physical sends are independent of client format and policy selections.
//! A chain can cancel a provider before its normal Usage finalizer runs, so
//! both retain a handle to the same attempt-indexed record. No headers, URLs,
//! request text, tool arguments or provider error bodies enter this trace.

use std::{collections::BTreeMap, sync::Arc, time::Instant};

use llm_access_core::store::FallbackServiceProtocol;
use llm_access_kiro::canonical::Protocol;
use parking_lot::Mutex;
use serde::{Serialize, Serializer};
use serde_json::{json, Value};

use super::ProviderUsageMetadata;

mod activity;
pub(super) use activity::{latest, Recent};
mod model;
pub(super) use model::ModelObserver;

/// Describes the actual encoder paired with the outgoing HTTP request.
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Wire {
    KiroGenerate,
    KiroResponses,
    KiroMcp,
    OpencodeDecisions,
    AnthropicMessages,
    OpenaiResponses,
    OpenaiResponsesCompact,
    OpenaiChatCompletions,
    ManagedOther,
}

impl Wire {
    pub(super) fn client(endpoint: &str) -> Self {
        match endpoint {
            "/v1/messages" | "/cc/v1/messages" => Self::AnthropicMessages,
            "/v1/responses" => Self::OpenaiResponses,
            "/v1/responses/compact" => Self::OpenaiResponsesCompact,
            "/v1/chat/completions" => Self::OpenaiChatCompletions,
            _ => Self::ManagedOther,
        }
    }

    pub(super) fn fallback(protocol: Option<FallbackServiceProtocol>, target: &str) -> Self {
        match protocol {
            Some(FallbackServiceProtocol::AnthropicMessages) => Self::AnthropicMessages,
            Some(FallbackServiceProtocol::ChatCompletions) => Self::OpenaiChatCompletions,
            Some(FallbackServiceProtocol::Responses) if target == "/v1/responses/compact" => {
                Self::OpenaiResponsesCompact
            },
            Some(FallbackServiceProtocol::Responses) => Self::OpenaiResponses,
            // Managed forwards preserve the effective request endpoint.
            None => Self::client(target),
        }
    }

    fn endpoint(self) -> Option<&'static str> {
        Some(match self {
            Self::KiroGenerate => Protocol::Generate.path(),
            Self::KiroResponses => Protocol::Responses.path(),
            Self::OpencodeDecisions => "/v1/decisions",
            Self::KiroMcp => llm_access_kiro::mcp::MCP_INVOKE_PATH,
            Self::AnthropicMessages => "/v1/messages",
            Self::OpenaiResponses => "/v1/responses",
            Self::OpenaiResponsesCompact => "/v1/responses/compact",
            Self::OpenaiChatCompletions => "/v1/chat/completions",
            Self::ManagedOther => return None,
        })
    }
}

impl From<Protocol> for Wire {
    fn from(value: Protocol) -> Self {
        match value {
            Protocol::Generate => Self::KiroGenerate,
            Protocol::Responses => Self::KiroResponses,
        }
    }
}

pub(super) struct SendInfo<'a> {
    pub protocol: Wire,
    pub account: &'a str,
    pub model: Option<&'a str>,
    pub scope: &'static str,
}

#[derive(Clone, Debug, Serialize)]
struct Attempt {
    #[serde(skip)]
    activity_id: Option<u64>,
    attempt: usize,
    protocol: Wire,
    endpoint: Option<&'static str>,
    scope: &'static str,
    account_name: String,
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_receipt: Option<model::Receipt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_terminal: Option<Box<llm_access_kiro::responses::TerminalReceipt>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_bytes: Option<usize>,
    started_at_ms: i64,
    elapsed_ms: Option<u64>,
    status_code: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    upstream_error_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cooldown_ms: Option<u64>,
    outcome: &'static str,
}

#[derive(Default, Debug)]
struct Layer {
    sends: Vec<Attempt>,
    omitted: usize,
}

/// Well beyond the per-layer transport, hosted tool and fallback budgets.
/// Do not allow a future unbounded retry loop to exhaust the journal.
const MAX_SENDS_PER_LAYER: usize = 512;

#[derive(Clone, Debug, Default)]
pub(super) struct Trace {
    index: usize,
    layers: Arc<Mutex<BTreeMap<usize, Layer>>>,
}

impl Serialize for Trace {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.layers
            .lock()
            .get(&self.index)
            .map_or(&[][..], |layer| layer.sends.as_slice())
            .serialize(serializer)
    }
}

impl Trace {
    /// A decision attempt owns its trace. Annotate only a physical send with
    /// bounded classifications before the receipt is merged into its owner.
    pub(super) fn annotate_review_failure(
        &self,
        class: Option<&'static str>,
        cooldown_ms: Option<u64>,
    ) {
        if let Some(send) = self
            .layers
            .lock()
            .get_mut(&self.index)
            .and_then(|layer| layer.sends.last_mut())
        {
            send.upstream_error_class = class;
            send.cooldown_ms = cooldown_ms;
        }
    }

    pub(super) fn at(&self, index: usize) -> Self {
        Self {
            index,
            layers: self.layers.clone(),
        }
    }

    /// Number of physical send starts for this route, including entries
    /// already evicted from the bounded receipt.
    pub(super) fn started_count(&self) -> usize {
        self.layers
            .lock()
            .get(&self.index)
            .map_or(0, |layer| layer.omitted.saturating_add(layer.sends.len()))
    }

    /// A timeout before response headers may still have sent a request.
    pub(super) fn last_account(&self) -> Option<String> {
        self.layers
            .lock()
            .get(&self.index)?
            .sends
            .last()
            .map(|send| send.account_name.clone())
    }

    pub(super) fn append_to(&self, diagnostics: &mut Value) {
        let layers = self.layers.lock();
        let Some(layer) = layers.get(&self.index) else { return };
        if !diagnostics.is_object() {
            *diagnostics = json!({});
        }
        diagnostics["protocol_attempts"] = json!(layer.sends);
        diagnostics["upstream_protocol"] = json!(layer.sends.last().map(|send| send.protocol));
        if layer.omitted > 0 {
            diagnostics["protocol_attempts_omitted"] = json!(layer.omitted);
        }
    }

    pub(super) fn combine<'a>(traces: impl Iterator<Item = &'a Self>) -> Self {
        let combined = Self::default();
        let mut layer = Layer::default();
        for trace in traces {
            if let Some(source) = trace.layers.lock().get(&trace.index) {
                for mut send in source.sends.iter().cloned() {
                    send.attempt = layer.sends.len() + 1;
                    layer.sends.push(send);
                }
            }
        }
        combined.layers.lock().insert(0, layer);
        combined
    }

    pub(super) fn timed_out(&self) {
        if let Some(send) = self
            .layers
            .lock()
            .get_mut(&self.index)
            .and_then(|layer| layer.sends.last_mut())
        {
            if send.outcome == "cancelled" {
                send.outcome = "timeout";
                activity::finish(send);
            }
        }
    }

    pub(super) fn start(&self, info: SendInfo<'_>) -> InFlight {
        let mut layers = self.layers.lock();
        let layer = layers.entry(self.index).or_default();
        if layer.sends.len() == MAX_SENDS_PER_LAYER {
            layer.sends.remove(0);
            layer.omitted = layer.omitted.saturating_add(1);
        }
        let attempt = layer.omitted + layer.sends.len() + 1;
        let mut send = Attempt {
            activity_id: None,
            attempt,
            protocol: info.protocol,
            endpoint: info.protocol.endpoint(),
            account_name: info.account.to_owned(),
            model: info.model.map(str::to_owned),
            model_receipt: None,
            response_terminal: None,
            scope: info.scope,
            request_bytes: None,
            started_at_ms: chrono::Utc::now().timestamp_millis(),
            elapsed_ms: None,
            status_code: None,
            upstream_error_class: None,
            cooldown_ms: None,
            outcome: "in_flight",
        };
        send.activity_id = activity::start(&send);
        layer.sends.push(send);
        InFlight {
            trace: self.clone(),
            attempt,
            started: Instant::now(),
            request_bytes: None,
            outcome: "cancelled",
            status: None,
        }
    }
}

pub(super) struct InFlight {
    pub(super) request_bytes: Option<usize>,
    trace: Trace,
    attempt: usize,
    started: Instant,
    outcome: &'static str,
    status: Option<u16>,
}

impl InFlight {
    pub(super) fn finish(mut self, result: &Result<reqwest::Response, reqwest::Error>) {
        self.outcome = match result {
            Ok(response) => {
                self.status = Some(response.status().as_u16());
                "headers_received"
            },
            Err(error) if error.is_timeout() => "timeout",
            Err(_) => "transport_error",
        };
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let mut layers = self.trace.layers.lock();
        if let Some(send) = layers.get_mut(&self.trace.index).and_then(|layer| {
            layer
                .sends
                .iter_mut()
                .rev()
                .find(|entry| entry.attempt == self.attempt)
        }) {
            send.request_bytes = self.request_bytes;
            send.status_code = self.status;
            send.elapsed_ms =
                Some(self.started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64);
            send.outcome = self.outcome;
            activity::finish(send);
        }
    }
}

impl ProviderUsageMetadata {
    pub(super) fn begin_send(&mut self, info: SendInfo<'_>) -> InFlight {
        let protocol = info.protocol;
        let account = info.account;
        let send = self.protocol_trace.start(info);
        if matches!(protocol, Wire::KiroGenerate | Wire::KiroResponses | Wire::KiroMcp) {
            super::kiro_cache_routing::annotate_send(self, account, protocol, send.attempt);
        }
        send
    }

    pub(super) fn protocol_diagnostics(&self) -> Option<String> {
        if !self
            .protocol_trace
            .layers
            .lock()
            .contains_key(&self.protocol_trace.index)
        {
            return self.routing_diagnostics_json.clone();
        }
        let mut value = self
            .routing_diagnostics_json
            .as_deref()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .unwrap_or_else(|| json!({}));
        self.protocol_trace.append_to(&mut value);
        Some(value.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn build_failures_do_not_create_phantom_sends_or_copy_private_urls() {
        let client = reqwest::Client::new();
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
        let info = SendInfo {
            protocol: Wire::KiroResponses,
            account: "a",
            model: Some("m"),
            scope: "inference",
        };
        let result = super::super::usage_meta::send_upstream_request(
            &client,
            client.post("invalid URL?private=never"),
            &mut meta,
            None,
            info,
        )
        .await;
        assert!(result.is_err());
        assert!(meta.protocol_diagnostics().is_none());
        assert!(meta.upstream_request.method.is_none());
    }

    #[test]
    fn cancelled_and_timed_out_attempts_are_isolated_by_graph_index() {
        let trace = Trace::default();
        let next = trace.at(1);
        let sent = trace.start(SendInfo {
            protocol: Wire::KiroGenerate,
            account: "a",
            model: Some("m"),
            scope: "inference",
        });
        let retry = trace.start(SendInfo {
            protocol: Wire::KiroResponses,
            account: "b",
            model: Some("m"),
            scope: "inference",
        });
        drop(retry);
        trace.timed_out();
        drop(sent);
        let mut diagnostics = json!({"existing": true});
        trace.append_to(&mut diagnostics);
        assert_eq!(diagnostics["existing"], true);
        assert_eq!(diagnostics["protocol_attempts"][0]["outcome"], "cancelled");
        assert_eq!(diagnostics["protocol_attempts"][1]["outcome"], "timeout");
        assert_eq!(diagnostics["upstream_protocol"], "kiro_responses");
        assert_eq!(json!(next), json!([]));
    }
}
