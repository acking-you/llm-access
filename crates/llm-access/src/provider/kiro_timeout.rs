//! Structured Kiro timeout diagnostics shared by dispatch and stream guards.

use serde_json::{json, Map, Value};

use super::ProviderUsageMetadata;

const MAX_TIMEOUT_EVENTS: usize = 32;

pub(super) const KIRO_HEADERS_TIMEOUT_REASON: &str = "upstream_headers_timeout";
pub(super) const KIRO_STREAM_IDLE_TIMEOUT_REASON: &str = "stream_token_idle_timeout";

pub(super) struct KiroTimeoutDiagnostic<'a> {
    pub phase: &'a str,
    pub reason: &'a str,
    pub attempt: usize,
    pub timeout_ms: u64,
    pub received_output_tokens: i32,
    pub attempt_received_output_tokens: i32,
    pub retry_action: &'a str,
}

pub(super) fn record_kiro_timeout(
    meta: &mut ProviderUsageMetadata,
    event: KiroTimeoutDiagnostic<'_>,
) {
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut timeout = diagnostics
        .remove("kiro_timeouts")
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let count = timeout.get("count").and_then(Value::as_u64).unwrap_or(0);
    let mut events = timeout
        .remove("events")
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    events.push(json!({
        "phase": event.phase,
        "reason": event.reason,
        "attempt": event.attempt,
        "timeout_ms": event.timeout_ms,
        "received_output_tokens": event.received_output_tokens.max(0),
        "attempt_received_output_tokens": event.attempt_received_output_tokens.max(0),
        "retry_action": event.retry_action,
    }));
    if events.len() > MAX_TIMEOUT_EVENTS {
        events.drain(..events.len() - MAX_TIMEOUT_EVENTS);
    }
    timeout.insert("count".to_string(), json!(count.saturating_add(1)));
    timeout.insert("events".to_string(), Value::Array(events));
    diagnostics.insert("kiro_timeouts".to_string(), Value::Object(timeout));
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
}

pub(super) fn record_kiro_headers_timeout(
    meta: &mut ProviderUsageMetadata,
    timeout_ms: u64,
    attempt: usize,
    retry_action: &'static str,
) {
    record_legacy_headers_timeout(meta, timeout_ms);
    record_kiro_timeout(meta, KiroTimeoutDiagnostic {
        phase: "response_headers",
        reason: KIRO_HEADERS_TIMEOUT_REASON,
        attempt,
        timeout_ms,
        received_output_tokens: 0,
        attempt_received_output_tokens: 0,
        retry_action,
    });
}

fn record_legacy_headers_timeout(meta: &mut ProviderUsageMetadata, timeout_ms: u64) {
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let prior_count = diagnostics
        .get("kiro_upstream_headers_timeout")
        .and_then(Value::as_object)
        .and_then(|value| value.get("count"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    diagnostics.insert(
        "kiro_upstream_headers_timeout".to_string(),
        Value::Object(Map::from_iter([
            ("count".to_string(), json!(prior_count.saturating_add(1))),
            ("timeout_ms".to_string(), json!(timeout_ms)),
        ])),
    );
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::{record_kiro_headers_timeout, record_kiro_timeout, KiroTimeoutDiagnostic};
    use crate::provider::ProviderUsageMetadata;

    #[test]
    fn timeout_diagnostics_retain_reason_tokens_and_retry_action() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
        record_kiro_headers_timeout(&mut meta, 30_000, 1, "same_account");
        record_kiro_timeout(&mut meta, KiroTimeoutDiagnostic {
            phase: "response_stream",
            reason: "stream_token_idle_timeout",
            attempt: 2,
            timeout_ms: 30_000,
            received_output_tokens: 17,
            attempt_received_output_tokens: 5,
            retry_action: "terminal",
        });

        let diagnostics: Value = serde_json::from_str(
            meta.routing_diagnostics_json
                .as_deref()
                .expect("timeout diagnostics"),
        )
        .expect("valid diagnostics");
        assert_eq!(diagnostics["kiro_timeouts"]["count"], 2);
        assert_eq!(diagnostics["kiro_timeouts"]["events"][1]["received_output_tokens"], 17);
        assert_eq!(
            diagnostics["kiro_timeouts"]["events"][1]["reason"],
            "stream_token_idle_timeout"
        );
        assert_eq!(diagnostics["kiro_upstream_headers_timeout"]["count"], 1);
    }
}
