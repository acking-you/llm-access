//! Structured Kiro timeout diagnostics shared by dispatch and stream guards.

use std::time::{Duration, Instant};

use axum::body::Bytes;
use futures_util::StreamExt;
use llm_access_kiro::parser::decoder::EventStreamDecoder;
use serde_json::{json, Map, Value};

use super::ProviderUsageMetadata;

const MAX_TIMEOUT_EVENTS: usize = 32;

pub(super) const KIRO_NATIVE_FIRST_OUTPUT_BUDGET: Duration = Duration::from_secs(20);
pub(super) const KIRO_FIRST_OUTPUT_TIMEOUT_REASON: &str = "kiro_first_output_timeout";
pub(super) const KIRO_FIRST_OUTPUT_TIMEOUT_MESSAGE: &str =
    "AWS Bedrock did not produce the first client-visible event before the fallback deadline";

pub(super) const KIRO_HEADERS_TIMEOUT_REASON: &str = "upstream_headers_timeout";
pub(super) const KIRO_STREAM_IDLE_TIMEOUT_REASON: &str = "stream_idle_timeout";

pub(super) fn watchdog_timeout_ms(configured_ms: u64, enabled: bool) -> u64 {
    if !enabled {
        return 0;
    }
    std::env::var("KIRO_STREAM_IDLE_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(configured_ms)
}

pub(super) fn watchdog_warn_ms() -> u64 {
    std::env::var("KIRO_STREAM_IDLE_WARN_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(60_000)
}

pub(super) fn record_stream_stall(
    meta: &mut ProviderUsageMetadata,
    idle_ms: u64,
    attempt: usize,
    tokens: i32,
) {
    record_kiro_timeout(meta, KiroTimeoutDiagnostic {
        phase: "response_stream_warning",
        reason: "stream_stalled",
        attempt,
        timeout_ms: idle_ms,
        received_output_tokens: tokens,
        attempt_received_output_tokens: 0,
        retry_action: "waiting",
    });
}

/// A body failure retains event progress for the dedicated reasoning-stall cap.
#[derive(Debug)]
pub(super) struct BodyInterrupted {
    pub progress: super::kiro_stream_retry::StreamProgress,
    pub idle: bool,
    message: String,
}
impl std::fmt::Display for BodyInterrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for BodyInterrupted {}

/// Applies the same event watchdog and completion rules to buffered requests.
pub(super) async fn read_response_body(
    response: reqwest::Response,
    timeout_ms: u64,
    meta: &mut ProviderUsageMetadata,
    attempt: usize,
    stream_error_recovery: bool,
    tool_continuation: bool,
) -> anyhow::Result<Bytes> {
    let mut stream = response.bytes_stream();
    let mut decoder = EventStreamDecoder::new();
    let mut progress = super::kiro_stream_retry::StreamProgress::default();
    let mut body = Vec::new();
    let timeout = Duration::from_millis(timeout_ms);
    let warn_ms = watchdog_warn_ms();
    let warn = Duration::from_millis(warn_ms);
    let mut remaining = timeout;
    let mut warned = false;
    loop {
        let started = Instant::now();
        let warn_enabled = timeout_ms > 0 && warn_ms > 0 && warn < timeout && !warned;
        let warning_remaining = remaining.saturating_sub(timeout.saturating_sub(warn));
        let chunk = tokio::select! {
            chunk = stream.next() => match chunk {
                Some(Ok(bytes)) => Ok(Some(bytes)),
                Some(Err(error)) => Err((false, error.to_string())),
                None => Ok(None),
            },
            _ = tokio::time::sleep(remaining), if timeout_ms > 0 => {
                Err((true, format!("{KIRO_STREAM_IDLE_TIMEOUT_REASON}: no upstream event for {timeout_ms}ms")))
            }
            _ = tokio::time::sleep(warning_remaining), if warn_enabled => {
                remaining = remaining.saturating_sub(started.elapsed());
                warned = true;
                record_stream_stall(meta, warn_ms, attempt, 0);
                continue;
            }
        };
        remaining = remaining.saturating_sub(started.elapsed());
        let chunk = match chunk {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err((idle, message)) => {
                if let Some(reason) =
                    progress.completion(idle, stream_error_recovery, tool_continuation)
                {
                    record_kiro_timeout(meta, KiroTimeoutDiagnostic {
                        phase: "response_body",
                        reason,
                        attempt,
                        timeout_ms,
                        received_output_tokens: 0,
                        attempt_received_output_tokens: 0,
                        retry_action: "complete_turn",
                    });
                    body.truncate(body.len().saturating_sub(decoder.pending_bytes()));
                    if reason == "stall_tool_complete" {
                        // Explicitly inferred local completion, recorded above. No
                        // metering or token usage is fabricated for the missing tail.
                        llm_access_kiro::parser::frame::encode_json_frame(
                            &mut body,
                            "event",
                            ":event-type",
                            "metadataEvent",
                            &json!({"stopReason":"TOOL_USE"}),
                        );
                    }
                    return Ok(Bytes::from(body));
                }
                if idle {
                    record_kiro_timeout(meta, KiroTimeoutDiagnostic {
                        phase: "response_body",
                        reason: KIRO_STREAM_IDLE_TIMEOUT_REASON,
                        attempt,
                        timeout_ms,
                        received_output_tokens: 0,
                        attempt_received_output_tokens: 0,
                        retry_action: "retry_budget",
                    });
                }
                return Err(BodyInterrupted {
                    progress,
                    idle,
                    message,
                }
                .into());
            },
        };
        decoder.feed(&chunk)?;
        for frame in decoder.decode_iter() {
            let event = llm_access_kiro::wire::Event::from_frame(frame?)?;
            progress.observe(&event);
            remaining = timeout;
            warned = false;
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(body))
}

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
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    append_kiro_timeout(&mut diagnostics, event);
    meta.routing_diagnostics_json = Some(diagnostics.to_string());
}

pub(super) fn append_kiro_timeout(diagnostics: &mut Value, event: KiroTimeoutDiagnostic<'_>) {
    let mut timeout = diagnostics["kiro_timeouts"]
        .take()
        .as_object()
        .cloned()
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
    diagnostics["kiro_timeouts"] = Value::Object(timeout);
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

    use super::{
        record_kiro_headers_timeout, record_kiro_timeout, KiroTimeoutDiagnostic,
        KIRO_STREAM_IDLE_TIMEOUT_REASON,
    };
    use crate::provider::ProviderUsageMetadata;

    #[test]
    fn timeout_diagnostics_retain_reason_tokens_and_retry_action() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
        record_kiro_headers_timeout(&mut meta, 30_000, 1, "same_account");
        record_kiro_timeout(&mut meta, KiroTimeoutDiagnostic {
            phase: "response_stream",
            reason: KIRO_STREAM_IDLE_TIMEOUT_REASON,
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
            KIRO_STREAM_IDLE_TIMEOUT_REASON
        );
        assert_eq!(diagnostics["kiro_upstream_headers_timeout"]["count"], 1);
    }
}

#[cfg(test)]
mod stable_recovery_tests {
    use llm_access_kiro::{parser::frame::encode_json_frame, wire::Event};

    use super::*;

    fn stalled(events: &[(&str, Value)], trailing_partial: bool) -> reqwest::Response {
        let mut bytes = Vec::new();
        for (kind, value) in events {
            encode_json_frame(&mut bytes, "event", ":event-type", kind, value);
        }
        if trailing_partial {
            bytes.extend_from_slice(&[0, 0, 0]);
        }
        let stream =
            futures_util::stream::once(async move { Ok::<_, std::io::Error>(Bytes::from(bytes)) })
                .chain(futures_util::stream::pending());
        reqwest::Response::from(axum::http::Response::new(reqwest::Body::wrap_stream(stream)))
    }

    #[tokio::test]
    async fn buffered_post_stop_and_complete_tool_stalls_recover_without_fake_usage() {
        for (events, reason) in [
            (
                vec![
                    ("assistantResponseEvent", json!({"content":"done"})),
                    ("metadataEvent", json!({"stopReason":"END_TURN"})),
                ],
                "post_stop_complete",
            ),
            (
                vec![(
                    "toolUseEvent",
                    json!({"toolUseId":"t","name":"read","input":"{}","stop":true}),
                )],
                "stall_tool_complete",
            ),
        ] {
            let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
            let bytes = read_response_body(stalled(&events, true), 5, &mut meta, 1, true, true)
                .await
                .expect("valid fixture");
            let mut decoder = EventStreamDecoder::new();
            decoder.feed(&bytes).expect("valid fixture");
            let decoded: Vec<_> = decoder
                .decode_iter()
                .map(|f| Event::from_frame(f.expect("valid fixture")).expect("valid fixture"))
                .collect();
            assert_eq!(decoder.pending_bytes(), 0);
            assert!(!decoded.iter().any(|e| matches!(e, Event::Metering(_))));
            assert!(decoded
                .iter()
                .any(|e| matches!(e,Event::Metadata(m) if m.stop_reason.is_some())));
            assert!(meta
                .routing_diagnostics_json
                .expect("valid fixture")
                .contains(reason));
        }
    }

    #[tokio::test]
    async fn buffered_incomplete_tools_fail_and_open_reasoning_retries_only_once() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
        let body = stalled(
            &[
                ("toolUseEvent", json!({"toolUseId":"t","name":"read","input":"{","stop":false})),
                ("metadataEvent", json!({"stopReason":"END_TURN"})),
            ],
            false,
        );
        assert!(read_response_body(body, 5, &mut meta, 1, true, true)
            .await
            .is_err());
        let body = stalled(&[("reasoningContentEvent", json!({"text":"thinking"}))], false);
        let error = read_response_body(body, 5, &mut meta, 1, true, true)
            .await
            .expect_err("expected failure");
        let mut budget = super::super::kiro_stream_retry::KiroStreamRetryBudget::default();
        assert!(budget.try_body_retry(&error, true, true, 1));
        assert!(!budget.try_body_retry(&error, true, true, 2));
        assert!(!super::super::kiro_stream_retry::KiroStreamRetryBudget::default()
            .try_body_retry(&error, true, false, 1));
    }
}
