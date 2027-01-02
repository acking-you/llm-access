//! Insert one protected handoff only after ordinary graph selection. Keeping
//! the selected route pending preserves weighted/round-robin order, managed
//! peers, node retry budgets, and all terminal decisions.
use llm_access_core::store::{
    FallbackNodePolicy, FallbackRoutingStrategy, FallbackServiceProtocol,
};

use super::*;

#[derive(Clone, Copy)]
pub(super) struct NoRetry;

/// Streaming receipts precede the model output. Observe the first public
/// deltas at this relay without storing text or issuing a second LG request.
#[derive(Default, Clone, Copy)]
pub(in crate::provider) struct PublicOutput {
    summary: Option<i64>,
    text: Option<i64>,
    tool: Option<i64>,
    summary_chars: u64,
}

impl PublicOutput {
    pub(in crate::provider) fn observe(&mut self, event: Option<&str>, data: &Value) {
        let kind = data.get("type").and_then(Value::as_str).or(event);
        let delta = &data["delta"];
        match kind {
            Some("response.reasoning_summary_text.delta") => self.observe_summary(delta),
            Some("response.output_text.delta") => self.observe_text(delta),
            Some("content_block_delta") if delta["type"] == "thinking_delta" => {
                self.observe_summary(&delta["thinking"])
            },
            Some("content_block_delta") if delta["type"] == "text_delta" => {
                self.observe_text(&delta["text"])
            },
            Some("content_block_start") => {
                let block = &data["content_block"];
                match block["type"].as_str() {
                    Some("tool_use") => {
                        self.tool.get_or_insert_with(now_millis);
                    },
                    Some("thinking") => self.observe_summary(&block["thinking"]),
                    Some("text") => self.observe_text(&block["text"]),
                    _ => {},
                }
            },
            Some("response.output_item.added")
                if matches!(
                    data["item"]["type"].as_str(),
                    Some("function_call" | "custom_tool_call")
                ) =>
            {
                self.tool.get_or_insert_with(now_millis);
            },
            _ => {},
        }
    }

    fn observe_summary(&mut self, value: &Value) {
        if let Some(text) = value.as_str().filter(|text| !text.is_empty()) {
            if self.summary.is_none() && !text.trim().is_empty() {
                self.summary = Some(now_millis());
            }
            self.summary_chars = self
                .summary_chars
                .saturating_add(text.chars().count() as u64);
        }
    }

    fn observe_text(&mut self, value: &Value) {
        if self.text.is_none() && value.as_str().is_some_and(|s| !s.trim().is_empty()) {
            self.text = Some(now_millis());
        }
    }

    // Both observers use the same clock origin. A local SSE hand-off does
    // not assert that a remote app rendered the event.
    pub(in crate::provider) fn stamp(self, row: &mut Value, downstream: bool) {
        if row["receipt_verified"] != true {
            return;
        }
        let Some(started) = row["created_ms"].as_i64().filter(|ms| *ms > 0) else { return };
        let Some(transfer) = row.get_mut("transfer").filter(|v| v.is_object()) else { return };
        let [summary, text, tool, chars] = if downstream {
            ["sse_summary_ms", "sse_text_ms", "sse_tool_ms", "sse_summary_chars"]
        } else {
            ["relay_summary_ms", "relay_text_ms", "relay_tool_ms", "relay_summary_chars"]
        };
        for (field, at) in [(summary, self.summary), (text, self.text), (tool, self.tool)] {
            if let Some(ms) = at
                .and_then(|v| v.checked_sub(started))
                .filter(|ms| (0..=86_400_000).contains(ms))
            {
                transfer[field] = json!(ms);
            }
        }
        transfer[chars] = json!(if self.summary.is_some() { self.summary_chars } else { 0 });
    }

    pub(super) fn save(self, meta: &mut ProviderUsageMetadata) {
        let Some(mut root) = meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        else {
            return;
        };
        let Some(row) = root.get_mut("liftgate_recovery") else { return };
        self.stamp(row, false);
        meta.routing_diagnostics_json = Some(root.to_string());
    }
}

pub(super) fn final_diagnostics(raw: Option<String>, status: StatusCode) -> Option<String> {
    let raw = raw?;
    if !raw.contains("\"liftgate_recovery\"") {
        return Some(raw);
    }
    let Ok(mut data) = serde_json::from_str::<Value>(&raw) else {
        return Some(raw);
    };
    let reason = data.pointer("/liftgate_failure/reason").cloned();
    if let Some(receipt) = data.get_mut("liftgate_recovery") {
        let valid = receipt["receipt_verified"] == true;
        receipt["attempt_status"] = json!(status.as_u16());
        if !status.is_success() || valid && receipt["stage"] == "P3" {
            let fallback = reason
                .or_else(|| receipt.get("failure").filter(|v| v.is_string()).cloned())
                .unwrap_or_else(|| json!("upstream_failed"));
            receipt["fallback_reason"] = fallback;
            if receipt["stage"] != "P3" {
                receipt["failed_stage"] = receipt["stage"].clone();
                receipt["stage"] = json!("P3");
            }
            if receipt["status"] != "cancelled" {
                receipt["status"] = json!("failed");
            }
        } else if valid && receipt["status"] == "running" {
            // The header is issued before SSE completion. A successful API
            // turn may now be waiting for a new native tool response.
            receipt["stream_finished"] = json!(true);
        } else if !valid {
            receipt["status"] = json!("unknown");
            receipt["stage"] = Value::Null;
        }
    }
    Some(data.to_string())
}

pub(super) struct Handoff {
    pub target: graph::ResolvedTarget,
    pub approved: liftgate::Approved,
}

// These are explicit failures from the fixed instance. A new start cannot
// release a worker or create a missing parent tool turn. Keep generic
// transport errors and all other providers on their normal retry policy.
const BUSY: &str = "upstream failed the turn (upstream_unavailable): Claude Code is busy. Finish \
                    an active turn before starting another session.";
const OCCUPIED: &str = "upstream failed the turn (upstream_unavailable): Claude Code is busy. \
                        Running turns and pending tool results occupy the available sessions.";
const NO_TOOL_TURN: &str = "upstream failed the turn (invalid_request): Claude Code tool result \
                            has no matching live turn. Check the instance, conversation, model \
                            and call IDs";

pub(super) fn session_reason(message: &str) -> Option<&'static str> {
    match message.trim() {
        BUSY | OCCUPIED => Some("instance_busy"),
        NO_TOOL_TURN => Some("tool_turn_missing"),
        m if m.contains("Claude Code already received this tool result batch") => Some("already_received"),
        m if m.ends_with("Claude Code did not confirm delivery of the exact input") => Some("input_unconfirmed"),
        m if m.ends_with("Claude Code input preparation timed out before Enter. The prompt was not submitted") => Some("prepare_timeout"),
        m if m.ends_with("Claude Code input confirmation timed out after Enter. Delivery is unknown") => Some("ack_timeout"),
        m if m.contains("Claude Code session exceeded a buffer limit") => {
            Some("legacy_buffer_limit")
        },
        m if m.contains("Claude Code did not confirm all history fragments") => {
            Some("incomplete_read")
        },
        m if m.contains("Claude Code transcript exceeds the model context budget") => {
            Some("context_limit")
        },
        m if m.contains("Claude Code prompt exceeds the normalized") => Some("input_limit"),
        m if m.contains("Claude Code reached the ") => {
            let (_, field) = m.split_once("Claude Code reached the ")?;
            let (field, limit) = field.split_once(" limit (")?;
            limit.strip_suffix(')')?.parse::<usize>().ok()?;
            match field {
                "pending driver events" => Some("event_queue_limit"),
                "unread terminal bytes or frames" => Some("terminal_limit"),
                "display bytes" | "display batches" | "out-of-order display batches" => {
                    Some("output_buffer_limit")
                },
                "tool call identifiers" => Some("tool_id_limit"),
                "probe bytes" => Some("probe_limit"),
                _ => None,
            }
        },
        _ => None,
    }
}

pub(super) fn session_failure(status: StatusCode, body: &[u8]) -> Option<&'static str> {
    if body.len() > 8192 || !matches!(status, StatusCode::BAD_GATEWAY | StatusCode::BAD_REQUEST) {
        return None;
    }
    let envelope = serde_json::from_slice::<Value>(body).ok()?;
    let message = envelope.pointer("/error/message")?.as_str()?.trim();
    match (status, message) {
        (StatusCode::BAD_GATEWAY, BUSY | OCCUPIED) | (StatusCode::BAD_REQUEST, NO_TOOL_TURN) => {
            session_reason(message)
        },
        (_, BUSY | OCCUPIED | NO_TOOL_TURN) => None,
        _ => session_reason(message),
    }
}

pub(super) fn record_failure(meta: &mut ProviderUsageMetadata, reason: &str) {
    merge_routing_diagnostics_json(
        meta,
        &json!({"liftgate_failure":{"reason":reason,"retryable":false}}).to_string(),
    );
}

pub(in crate::provider) fn is_grok(model: &str) -> bool {
    let name = model
        .rsplit([':', '/'])
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    name == "grok" || name.starts_with("grok-") || name.starts_with("grok.")
}

pub(super) async fn before_grok(input: &mut ModerationFallbackInput) -> Option<Handoff> {
    if input.provider_type != ProviderType::Kiro || !input.review_id.is_empty() {
        return None;
    }
    let protocol = match input.endpoint.as_str() {
        "/v1/messages" | "/cc/v1/messages" => FallbackServiceProtocol::AnthropicMessages,
        "/v1/responses" => FallbackServiceProtocol::Responses,
        _ => return None,
    };
    let route = input.liftgate.take()?;
    let original = input.original_model.as_deref().unwrap_or_default();
    let (approved, report) = route
        .evaluate(&input.key, &input.client_body, original,&input.request_headers,&input.endpoint)
        .await?;
    merge_routing_diagnostics_json(&mut input.usage_meta, &json!({"liftgate":report}).to_string());
    let approved = approved?;
    let target = graph::ResolvedTarget {
        target: ModerationFallbackTarget {
            provider_type: liftgate::PROVIDER.into(),
            model: approved.model.clone(),
            base_url: approved.base().to_owned(),
            api_key: String::new(),
        },
        managed_routes: Vec::new(),
        managed_strategy: FallbackRoutingStrategy::Ordered,
        node: Some(graph::NodeContext {
            stage_id: "before-grok".into(),
            node_id: liftgate::PROVIDER.into(),
            name: "Liftgate Claude Code".into(),
            service_id: None,
            requested_model: input.original_model.clone().unwrap_or_default(),
            mapped_family: None,
            priority: 0,
            strategy: FallbackRoutingStrategy::Ordered,
            weight: 1,
            policy: FallbackNodePolicy {
                retries: liftgate::RETRIES,
                retry_statuses: vec![502, 503, 504],
                headers_timeout_seconds: Some(
                    input
                        .key
                        .fallback
                        .first_output_timeout_seconds
                        .unwrap_or(60),
                ),
                ..Default::default()
            },
            protocol: Some(protocol),
            deadline: None,
        }),
    };
    Some(Handoff {
        target,
        approved,
    })
}

#[cfg(test)]
mod tests;
