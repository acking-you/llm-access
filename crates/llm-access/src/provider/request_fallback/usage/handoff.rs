//! Observe only what the client receives after protocol adaptation. No
//! abandoned attempts or intermediate provider IDs may own a tool result.
use llm_access_handoff::{Issuer, Observations};

use super::*;
use crate::provider::{liftgate, moderation_fallback};

impl Completion {
    pub(super) fn observe_output(&self, value: &Value) {
        if let Some((_, seen)) = self.store.observed_tools.lock().as_mut() {
            seen.observe(value);
        }
    }

    /// Preserve streaming backpressure, status, and response bytes. Hyper can
    /// drop a fixed-length body immediately after its last data frame, so
    /// finalize the observer before yielding that frame.
    pub(super) fn observe_buffered(self, response: Response) -> Response {
        use axum::body::HttpBody;
        const MAX: usize = 2 * 1024 * 1024;
        let (parts, body) = response.into_parts();
        let status = parts.status.as_u16();
        let length = body.size_hint().exact().or_else(|| {
            parts
                .headers
                .get("content-length")?
                .to_str()
                .ok()?
                .parse()
                .ok()
        });
        if length.is_some_and(|n| n == 0 || n > MAX as u64) {
            self.finish(status, None);
            return Response::from_parts(parts, body);
        }
        let output = async_stream::stream! {
            let mut total = 0u64;
            let mut bytes = Some(Vec::new());
            let mut chunks = body.into_data_stream();
            while let Some(chunk) = chunks.next().await {
                let chunk = match chunk {
                    Ok(value) => value,
                    Err(err) => {
                        self.store.observed_tools.lock().take();
                        self.finish(502, Some("Downstream body relay failed".into()));
                        yield Err(err);
                        return;
                    }
                };
                total = total.saturating_add(chunk.len() as u64);
                if total > MAX as u64 {
                    bytes = None;
                } else if let Some(buf) = bytes.as_mut() {
                    buf.extend_from_slice(&chunk);
                }
                if length == Some(total) {
                    if let Some(value) = bytes.take().and_then(|buf| serde_json::from_slice(&buf).ok()) {
                        self.observe_output(&value);
                    }
                    self.finish(status, None);
                }
                yield Ok(chunk);
            }
            if length.is_none() {
                if let Some(value) = bytes.and_then(|buf| serde_json::from_slice(&buf).ok()) {
                    self.observe_output(&value);
                }
                self.finish(status, None);
            } else if length != Some(total) {
                self.store.observed_tools.lock().take();
                self.finish(502, Some("Downstream body relay incomplete".into()));
            }
        };
        Response::from_parts(parts, Body::from_stream(output))
    }
}

pub(super) fn record(
    issuer: Issuer,
    seen: Observations,
    event: &mut UsageEvent,
    last: &mut Value,
    usage: &str,
    turn: &liftgate::Turn,
) {
    let diagnostics = &mut last["routing_diagnostics_json"];
    let fallback = &diagnostics["moderation_fallback"];
    let model = diagnostics["protocol_attempts"]
        .as_array()
        .and_then(|xs| xs.last())
        .and_then(|v| v["model"].as_str())
        .or_else(|| fallback["target_model"].as_str())
        .or(event.mapped_model.as_deref())
        .or(event.model.as_deref());
    let source = if fallback["target_provider"] == liftgate::PROVIDER {
        "liftgate"
    } else if model.is_some_and(moderation_fallback::is_grok) && fallback["attempted"] == true {
        "grok"
    } else if fallback["attempted"] == true {
        "other"
    } else {
        "kiro"
    };
    let waiting = seen.expects_result();
    let reply = seen.tool_reply();
    issuer.commit(seen, source, model, usage);
    if source != "liftgate" {
        return;
    }
    let Some(receipt) = diagnostics.get_mut("liftgate_recovery") else {
        return;
    };
    if receipt["receipt_verified"] == true
        && receipt["usage_id"] == usage
        && receipt["session_ref"].is_string()
        && receipt["stage"] != "P3"
        && (receipt["status"] == "waiting"
            || (receipt["status"] == "running" && receipt["stream_finished"] == true))
    {
        if let (Some(reply), Some(session)) = (reply, receipt["session_ref"].as_str()) {
            turn.seal_review(usage, session, reply);
        }
    }
    if receipt["receipt_verified"] == true
        && receipt["stream_finished"] == true
        && receipt["status"] == "running"
    {
        receipt["status"] = json!(if waiting { "waiting" } else { "completed" });
        if let Some(mut root) = event
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
        {
            root["liftgate_recovery"] = receipt.clone();
            event.routing_diagnostics_json = Some(root.to_string());
        }
    }
}
