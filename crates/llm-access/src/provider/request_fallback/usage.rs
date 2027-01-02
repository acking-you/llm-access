//! One terminal request record, with ordered attempts and explicit accounting.
use llm_access_core::{
    store::{RequestUsageAccounting, UsageRollupBatch},
    usage::UsageBody,
};

use super::*;
use crate::provider::moderation_fallback;

mod handoff;

pub(super) struct Outcome {
    status: u16,
    error: Option<String>,
    streaming: bool,
    finished_at: Option<Instant>,
    first_output_ms: Option<i64>,
    forwarded: moderation_fallback::PublicOutput,
    bytes_streamed: i64,
    compaction_failure: Option<CompactionFailure>,
    compatibility_failure: Option<(String, Option<String>)>,
    kiro_refusal: bool,
}

struct CompactionFailure {
    message: String,
    error_class: String,
    source_usage_event_id: String,
}

impl CompactionFailure {
    fn body(&self) -> Value {
        json!({"type":"error", "error":{"type":"invalid_request_error", "message":self.message}})
    }

    fn public_message(message: &str, error_class: Option<&str>) -> String {
        // Preserve the gateway's numeric overflow contract without forwarding
        // arbitrary text from an otherwise unclassified upstream error.
        let numeric_overflow = message
            .strip_prefix("Prompt is too long: ")
            .and_then(|rest| rest.strip_suffix(" tokens for the model context window."))
            .and_then(|rest| rest.split_once(" tokens > "))
            .is_some_and(|(actual, limit)| {
                matches!(
                    (actual.parse::<u64>(), limit.parse::<u64>()),
                    (Ok(actual), Ok(limit)) if actual > limit
                )
            });
        if numeric_overflow
            || (matches!(
                error_class,
                Some("kiro_context_compaction_cannot_fit" | "kiro_input_content_length_exceeded")
            ) && message.to_ascii_lowercase().contains("context window"))
        {
            return message.to_owned();
        }
        "Prompt is too long: request exceeds the model context window or input size limit. Please \
         compact the conversation before retrying."
            .into()
    }
}

impl Default for Outcome {
    fn default() -> Self {
        Self {
            status: 499,
            error: Some("Client disconnected before the request completed".into()),
            streaming: false,
            finished_at: None,
            first_output_ms: None,
            forwarded: Default::default(),
            bytes_streamed: 0,
            compaction_failure: None,
            compatibility_failure: None,
            kiro_refusal: false,
        }
    }
}

pub(super) struct Completion {
    store: Arc<ChainStore>,
}

impl Completion {
    pub fn new(store: Arc<ChainStore>) -> Self {
        super::super::request_usage::claim_recording();
        Self {
            store,
        }
    }

    fn finish(&self, status: u16, mut error: Option<String>) {
        let compatibility_failure = if (400..600).contains(&status) && status != 499 {
            let events = self.store.events.lock();
            events
                .last_key_value()
                .filter(|(_, attempt)| {
                    attempt.error_class.as_deref() == Some("fallback_unsupported_capability")
                })
                .and_then(|_| {
                    events.values().rev().find(|attempt| {
                        attempt.error_class.as_deref() != Some("fallback_unsupported_capability")
                    })
                })
                .filter(|attempt| attempt.status_code == i64::from(status))
                .map(|attempt| (attempt.event_id.clone(), attempt.error_class.clone()))
        } else {
            None
        };
        if let Some((source_id, _)) = &compatibility_failure {
            error.get_or_insert_with(|| {
                format!(
                    "{} (usage id: {source_id})",
                    llm_access_managed_protocol::anthropic::error::public_upstream_error_message(
                        StatusCode::from_u16(status).expect("validated error status"),
                    )
                )
            });
        }
        let mut outcome = self.store.outcome.lock();
        outcome.status = status;
        outcome.kiro_refusal = false;
        outcome.error = error;
        outcome.compatibility_failure = compatibility_failure;
        outcome.finished_at = Some(Instant::now());
    }

    fn finish_kiro_refusal(&self) {
        self.finish(403, Some(KIRO_TURN_REFUSED.into()));
        self.store.outcome.lock().kiro_refusal = true;
    }

    fn compaction_failure(&self, status: u16) -> Option<CompactionFailure> {
        if self.store.base.provider_type != ProviderType::Kiro
            || !(400..=599).contains(&status)
            || status == 499
        {
            return None;
        }
        // Routing eligibility belongs to the attempt, not to the client error
        // contract. Even a terminal fallback 403 must retain the original
        // compaction signal, while the real errors remain in ordered attempts.
        let events = self.store.events.lock();
        events.values().find_map(|attempt| {
            let message = attempt.error_message.as_deref()?;
            let native =
                attempt.provider_type == ProviderType::Kiro && attempt.mapped_model.is_none();
            (native && attempt.status_code == 413 && message.starts_with("Prompt is too long"))
                .then(|| CompactionFailure {
                    message: CompactionFailure::public_message(
                        message,
                        attempt.error_class.as_deref(),
                    ),
                    error_class: attempt
                        .error_class
                        .clone()
                        .unwrap_or_else(|| "kiro_context_length_exceeded".into()),
                    source_usage_event_id: attempt.event_id.clone(),
                })
        })
    }

    fn finish_compaction(&self, failure: CompactionFailure) {
        self.finish(413, Some(failure.message.clone()));
        let mut outcome = self.store.outcome.lock();
        outcome.compatibility_failure = None;
        outcome.compaction_failure = Some(failure);
    }

    fn compaction_frame(&self, status: u16) -> Option<Bytes> {
        let failure = self.compaction_failure(status)?;
        let mut value = failure.body();
        value["status"] = json!(413);
        self.finish_compaction(failure);
        Some(llm_access_support::sse::encode_json_sse("error", &value))
    }

    fn count_bytes(&self, bytes: &[u8]) {
        self.count_output(bytes, None);
    }

    fn count_output(&self, bytes: &[u8], forwarded: Option<moderation_fallback::PublicOutput>) {
        let mut outcome = self.store.outcome.lock();
        if let Some(output) = forwarded {
            outcome.forwarded = output;
        }
        outcome.bytes_streamed = outcome
            .bytes_streamed
            .saturating_add(i64::try_from(bytes.len()).unwrap_or(i64::MAX));
    }

    pub fn respond(self, response: Response) -> Response {
        let streaming = response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"));
        if !streaming {
            if response.extensions().get::<KiroTurnRefused>().is_some() {
                self.finish_kiro_refusal();
                return response;
            }
            if let Some(failure) = self.compaction_failure(response.status().as_u16()) {
                let body = failure.body().to_string();
                let message = failure.message.clone();
                self.finish_compaction(failure);
                let (mut parts, _) = response.into_parts();
                parts.status = StatusCode::PAYLOAD_TOO_LARGE;
                for header in ["content-length", "retry-after", "x-should-retry"] {
                    parts.headers.remove(header);
                }
                parts.headers.insert(
                    axum::http::header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static("application/json"),
                );
                parts.extensions.insert(
                    llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails {
                        message,
                    },
                );
                return Response::from_parts(parts, Body::from(body));
            }
            if response.status().is_success() && self.store.observed_tools.lock().is_some() {
                return self.observe_buffered(response);
            }
            self.finish(response.status().as_u16(), None);
            return response;
        }
        self.store.outcome.lock().streaming = true;
        let (parts, body) = response.into_parts();
        let http_status = parts.status.as_u16();
        let body = async_stream::stream! {
            let mut chunks = body.into_data_stream();
            let mut decoder = llm_access_support::sse::SseDecoder::new(16 * 1024 * 1024);
            let mut completed = false;
            let mut kiro_refusal = false;
            let mut failure = None;
            let mut output_observed = false;
            let mut forwarded = moderation_fallback::PublicOutput::default();
            // Once native context overflow is known, buffer complete prelude
            // events so a split error cannot leak half its original frame.
            let mut normalize_prelude = false;
            while let Some(chunk) = chunks.next().await {
                match chunk {
                    Ok(chunk) => {
                        if !output_observed && !normalize_prelude && decoder.finish().is_ok()
                            && self.compaction_failure(502).is_some()
                        {
                            normalize_prelude = true;
                        }
                        let mut outgoing = Vec::new();
                        match decoder.push(&chunk) {
                            Ok(events) => for event in events {
                                use llm_access_managed_protocol::server::{classify_sse_attempt, SsePreludeDecision};
                                let value = serde_json::from_str::<Value>(&event.data).unwrap_or_default();
                                self.observe_output(&value);
                                forwarded.observe(event.event.as_deref(), &value);
                                match classify_sse_attempt(&event, Default::default(), false) {
                                    SsePreludeDecision::Failure(status, message) => {
                                        // The Kiro relay embeds a terminal HTTP failure's
                                        // status when that response arrives after SSE started.
                                        let status = if self.store.base.provider_type == ProviderType::Kiro {
                                            let status = value["status"].as_u64().filter(|status| (400..=599).contains(status))
                                                .map_or(status, |status| status as u16);
                                            if kiro::client_compaction_required(status, &message) { 413 } else { status }
                                        } else { status };
                                        if !output_observed && normalize_prelude {
                                            if let Some(frame) = self.compaction_frame(status) {
                                                outgoing.extend_from_slice(&frame);
                                                drop(chunks);
                                                self.count_bytes(&outgoing);
                                                yield Ok::<Bytes, axum::Error>(Bytes::from(outgoing));
                                                return;
                                            }
                                        }
                                        failure = Some((status, message));
                                    },
                                    SsePreludeDecision::Commit if !output_observed => {
                                        output_observed = true;
                                        self.store.outcome.lock().first_output_ms = Some(
                                            self.store.started.elapsed().as_millis().min(i64::MAX as u128) as i64);
                                    },
                                    _ => {},
                                }
                                let kind = value["type"].as_str().or(event.event.as_deref()).unwrap_or("");
                                completed |= matches!(kind, "response.completed" | "message_stop") || event.data.trim() == "[DONE]";
                                kiro_refusal |= self.store.base.provider_type == ProviderType::Kiro
                                    && kind == "message_delta" && value["delta"]["stop_reason"] == "refusal";
                                if kind == "response.incomplete" {
                                    failure = Some((502, "Request stream was incomplete".into()));
                                }
                                if normalize_prelude {
                                    outgoing.extend_from_slice(&llm_access_support::sse::encode_sse(event.event.as_deref(), &event.data));
                                }
                            },
                            Err(error) => {
                                if !output_observed && normalize_prelude {
                                    if let Some(frame) = self.compaction_frame(502) {
                                        drop(chunks);
                                        self.count_bytes(&frame);
                                        yield Ok(frame);
                                        return;
                                    }
                                }
                                failure = Some((502, error.to_string()));
                            },
                        }
                        let outgoing = if normalize_prelude {
                            if outgoing.is_empty() && decoder.finish().is_ok() {
                                outgoing.extend_from_slice(b": keepalive\n\n");
                            }
                            if output_observed && decoder.finish().is_ok() {
                                normalize_prelude = false;
                            }
                            Bytes::from(outgoing)
                        } else {
                            chunk
                        };
                        if let Some((status, message)) = &failure {
                            self.finish(*status, Some(message.clone()));
                        } else if completed && kiro_refusal {
                            self.finish_kiro_refusal();
                        } else if completed {
                            // A consumer can stop polling after receiving the terminal frame.
                            self.finish(http_status, None);
                        }
                        if !outgoing.is_empty() {
                            self.count_output(&outgoing, Some(forwarded));
                            yield Ok::<Bytes, axum::Error>(outgoing);
                        }
                    },
                    Err(error) => {
                        if !output_observed && (normalize_prelude || decoder.finish().is_ok()) {
                            if let Some(frame) = self.compaction_frame(502) {
                                drop(chunks);
                                self.count_bytes(&frame);
                                yield Ok(frame);
                                return;
                            }
                        }
                        self.finish(502, Some(error.to_string()));
                        yield Err(error);
                        return;
                    },
                }
            }
            // Dropping the inner body releases its provider finalizer first.
            drop(chunks);
            if !completed && failure.is_none() && !output_observed
                && (normalize_prelude || decoder.finish().is_ok())
            {
                if let Some(frame) = self.compaction_frame(502) {
                    self.count_bytes(&frame);
                    yield Ok(frame);
                    return;
                }
            }
            if let Some((status, message)) = failure {
                self.finish(status, Some(message));
            } else if completed && decoder.finish().is_ok() && kiro_refusal {
                self.finish_kiro_refusal();
            } else if (completed && decoder.finish().is_ok()) || http_status >= 400 {
                self.finish(http_status, None);
            } else {
                self.finish(502, Some("Request stream ended before completion".into()));
            }
        };
        Response::from_parts(parts, Body::from_stream(body))
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        // Record the response/cancellation time independently of delayed usage.
        self.store
            .outcome
            .lock()
            .finished_at
            .get_or_insert_with(Instant::now);
    }
}

impl ChainStore {
    fn complete_usage(&mut self) -> anyhow::Result<UsageEvent> {
        // No further fallback can inspect the live per-hop diagnostic trees.
        self.observed.get_mut().clear();
        let events = std::mem::take(self.events.get_mut());
        // Move captures rather than cloning the entire chain and its final response.
        let (indices, mut attempts): (Vec<_>, Vec<_>) = events.into_iter().unzip();
        let mut accounting = UsageRollupBatch::from_usage_events(
            self.root.chain_id.clone(),
            None,
            self.base.created_at_ms,
            &attempts,
        )?;
        let mut attempt_details: Vec<_> = indices
            .iter()
            .zip(&mut attempts)
            .map(|(index, attempt)| {
                let mut detail = attempt
                    .routing_diagnostics_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .unwrap_or_else(|| json!({}));
                // Relay decisions can postdate provider finalization. Merge
                // the bounded receipt at the last request-level write.
                if let (Some(window), Some(policy)) = (
                    self.summary_windows.get_mut().remove(&attempt.event_id),
                    detail.get_mut("kiro_tool_policy").and_then(Value::as_object_mut),
                ) {
                    policy.insert("summary_window".into(), window);
                }
                if self.relay_failure.get_mut().get(&attempt.event_id).is_some_and(|f| f.committed) {
                    if let Some(retry) = detail.get_mut("stream_retry").and_then(Value::as_object_mut) {
                        retry.insert("scope".into(), json!("committed"));
                        retry.insert("account_retryable".into(), json!(false));
                    }
                }
                // The provider may have been dropped before its finalizer.
                // Use only the physical sends owned by this layer.
                let trace = self.protocol_trace.at(*index);
                trace.append_to(&mut detail);
                kiro::observe_model(attempt, &detail);
                sol::observe(attempt, &mut detail);
                trace.attach_usage(
                    &self.root.request_usage_event_id,
                    attempt.account_name.as_deref(),
                    attempt.status_code.try_into().ok(),
                );
                if let Some(object) = detail.as_object_mut() {
                    object.remove("request_chain");
                    object.entry("protocol_attempts").or_insert_with(|| json!([]));
                }
                // The root contains the cumulative history; repeating it in every
                // attempt makes diagnostic size quadratic in chain length.
                if let Some(chain) = detail
                    .get_mut("moderation_fallback_chain")
                    .and_then(Value::as_object_mut)
                {
                    chain.remove("previous_attempts");
                }
                let mut entry = json!({
                    "attempt": index,
                    "id": attempt.event_id,
                    "account_name": attempt.account_name,
                    "provider_type": attempt.provider_type,
                    "model": attempt.model,
                    "mapped_model": attempt.mapped_model,
                    "status_code": attempt.status_code,
                    "error_class": attempt.error_class,
                    "error_message": attempt.error_message,
                    "latency_ms": attempt.timing.latency_ms,
                    "stream_completed_cleanly": attempt.stream.stream_completed_cleanly,
                    "downstream_disconnect": attempt.stream.downstream_disconnect,
                    "input_uncached_tokens": attempt.input_uncached_tokens,
                    "input_cached_tokens": attempt.input_cached_tokens,
                    "output_tokens": attempt.output_tokens,
                    "billable_tokens": attempt.billable_tokens,
                    "usage_missing": attempt.usage_missing,
                    "credit_usage": attempt.credit_usage,
                    "credit_usage_missing": attempt.credit_usage_missing,
                    "quota_failover_count": attempt.quota_failover_count,
                    "retry": attempt.retry,
                    "upstream_request": attempt.upstream_request,
                    "upstream_protocol": detail.get("upstream_protocol"),
                });
                entry["routing_diagnostics_json"] = detail;
                entry
            })
            .collect();
        let mut totals = [0i64; 4];
        let mut credits = None;
        for attempt in &attempts {
            for (total, value) in totals.iter_mut().zip([
                attempt.input_uncached_tokens,
                attempt.input_cached_tokens,
                attempt.output_tokens,
                attempt.billable_tokens,
            ]) {
                *total = total.saturating_add(value);
            }
            if let Some(value) = attempt
                .credit_usage
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|v| v.is_finite())
            {
                credits = Some(credits.unwrap_or(0.0) + value);
            }
        }
        let mut event = attempts.pop().unwrap_or_else(|| self.base.clone());
        if (200..300).contains(&self.outcome.get_mut().status)
            && (200..300).contains(&event.status_code)
        {
            if let (Some((issuer, seen)), Some(last)) =
                (self.observed_tools.get_mut().take(), attempt_details.last_mut())
            {
                if let Some(affinity) = self.affinity.as_mut().filter(|_| {
                    event.stream.stream_completed_cleanly != Some(false)
                        && event.stream.downstream_disconnect != Some(true)
                        && event.error_class.is_none()
                }) {
                    affinity.complete(last,&self.root.request_usage_event_id,seen.expects_result());
                }
                handoff::record(issuer, seen, &mut event, last, &self.root.request_usage_event_id,&self.liftgate);
            }
        }
        let original_outcome = event.status_code;
        let outcome = self.outcome.get_mut();
        event.event_id.clone_from(&self.root.request_usage_event_id);
        event.created_at_ms = self.base.created_at_ms;
        event.model.clone_from(&self.base.model);
        event
            .request_headers_json
            .clone_from(&self.base.request_headers_json);
        // Successful attempts already resolved full-logging/review policy.
        // Only a terminal failure may need to restore a missing request capture.
        if outcome.status >= 400 {
            event.full_request_json = Some(UsageBody::from_bytes(self.original.clone()));
        }
        event.status_code = i64::from(outcome.status);
        event.timing.latency_ms = Some(
            outcome
                .finished_at
                .unwrap_or_else(Instant::now)
                .duration_since(self.started)
                .as_millis()
                .min(i64::MAX as u128) as i64,
        );
        if outcome.streaming {
            // Measure at the client-facing relay, not inside a buffered attempt.
            event.timing.first_sse_write_ms = outcome.first_output_ms;
            event.timing.stream_finish_ms = event.timing.latency_ms;
            event.stream.stream_completed_cleanly =
                Some(outcome.status < 400 || outcome.kiro_refusal);
            event.stream.downstream_disconnect = Some(outcome.status == 499);
            event.stream.bytes_streamed = Some(outcome.bytes_streamed);
        }
        if let Some(error) = &outcome.error {
            event.error_message = Some(error.clone());
            if event.error_class.is_none() || original_outcome != i64::from(outcome.status) {
                event.error_class = Some(
                    if outcome.status == 499 {
                        "downstream_disconnected"
                    } else {
                        "request_chain_failed"
                    }
                    .into(),
                );
            }
        } else if outcome.status < 400 {
            event.error_message = None;
            event.error_class = None;
            event.error_body = None;
        } else if original_outcome < 400 || event.error_message.is_none() {
            event.error_message = Some(format!("Request failed with HTTP {}", outcome.status));
        }
        if let Some(failure) = &outcome.compaction_failure {
            event.error_class = Some(failure.error_class.clone());
            let body = failure.body().to_string();
            event.error_body = Some(body.clone());
            event.response_body = Some(body);
        }
        if let Some((_, error_class)) = &outcome.compatibility_failure {
            event.error_class = error_class
                .clone()
                .or_else(|| Some("request_chain_failed".into()));
            let status = StatusCode::from_u16(outcome.status).unwrap_or(StatusCode::BAD_GATEWAY);
            let body = super::super::errors::anthropic_json_error_body(
                llm_access_managed_protocol::error_policy::anthropic_error_kind(status.as_u16()),
                outcome.error.as_deref().unwrap_or("Request chain failed"),
            );
            event.error_body = Some(body.clone());
            event.response_body = Some(body);
        }
        [
            event.input_uncached_tokens,
            event.input_cached_tokens,
            event.output_tokens,
            event.billable_tokens,
        ] = totals;
        event.credit_usage = credits.map(|v| v.to_string());
        let mut diagnostics = event
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        if let Some(hint) = &self.affinity {
            diagnostics["session_priority"] = hint.diagnostics(&mut attempt_details);
        }
        if let Some(base) = self
            .base
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        {
            // Preceding review nodes have independent keys and usage records.
            // Retain their links even if a later fallback owns the final event.
            for name in ["review_opencode_attempt", "review_kiro_attempt"] {
                if let Some(attempt) = base.get(name) {
                    diagnostics[name] = attempt.clone();
                }
            }
        }
        if let Some(failure) = &outcome.compaction_failure {
            diagnostics["client_compaction_error"] = json!({
                "source_usage_event_id":failure.source_usage_event_id,
                "terminal_attempt_status_code":original_outcome,
            });
        }
        if let Some((source_id, _)) = &outcome.compatibility_failure {
            diagnostics["fallback_compatibility_failure"] = json!({
                "source_usage_event_id":source_id,
                "terminal_attempt_status_code":original_outcome,
            });
        }
        if outcome.streaming {
            // A provider finalizer can be dropped by the relay after its
            // terminal frame. The client-facing outcome owns this reason.
            if outcome.status >= 400 && !outcome.kiro_refusal {
                diagnostics["downstream_disconnect_reason"] = json!(if outcome.status == 499 {
                    "client_disconnect"
                } else {
                    "internal_stream_error"
                });
            } else if let Some(object) = diagnostics.as_object_mut() {
                object.remove("downstream_disconnect_reason");
            }
        }
        let key = accounting
            .deltas
            .pop()
            .unwrap_or(llm_access_core::store::KeyUsageRollupDelta::from_usage_event(&self.base)?);
        anyhow::ensure!(accounting.deltas.is_empty(), "request contains multiple source keys");
        // A metered final attempt does not repair an earlier missing receipt.
        // Keep the partial sum and the completeness bit on the same fact row.
        if event.provider_type == ProviderType::Kiro && key.credit_missing_events > 0 {
            event.credit_usage_missing = true;
        }
        diagnostics["request_accounting"] = serde_json::to_value(RequestUsageAccounting {
            key,
            accounts: accounting.account_model_deltas,
        })?;
        diagnostics["billing_scope"] = json!("request");
        if let Some(sol) = attempt_details
            .last()
            .and_then(|last| last["routing_diagnostics_json"].get("sol_pool_fallback"))
        {
            diagnostics["sol_pool_fallback"] = sol.clone();
        }
        // A rejected request may finish on a locally skipped node. Retain
        // the last real send and count all dispatches once on the root.
        if diagnostics["review_fallback"]["trigger"] == "content_review" {
            let mut last = None;
            let mut sends = 0usize;
            let mut grok = false;
            for attempt in &attempt_details {
                let dispatch = &attempt["routing_diagnostics_json"]["review_dispatch"];
                if dispatch["started"] == true {
                    last = Some(dispatch);
                    sends += 1;
                    grok |= dispatch["receiver"] == "grok_build";
                }
            }
            if let Some(last) = last {
                diagnostics["review_dispatch"] = last.clone();
                diagnostics["review_dispatch"]["count"] = json!(sends);
                diagnostics["review_dispatch"]["grok_build"] = json!(grok);
            }
        }
        // Last selected and last sent can differ when the final node fails
        // preflight. The list badge must agree with the detailed send log.
        if let Some(last) = attempt_details
            .iter()
            .rev()
            .find_map(|attempt| attempt["upstream_protocol"].as_str())
        {
            diagnostics["upstream_protocol"] = json!(last);
        }
        // Correlate only with the last, selected attempt. Never attribute
        // the next provider's output to an abandoned Liftgate request.
        if let Some(visit) = attempt_details
            .last_mut()
            .filter(|_| outcome.streaming)
            .and_then(|last| last["routing_diagnostics_json"].get_mut("liftgate_recovery"))
            .filter(|visit| {
                visit["receipt_verified"] == true
                    && visit["usage_id"] == self.root.request_usage_event_id
                    && visit["stream_finished"] == true
            })
        {
            outcome.forwarded.stamp(visit, true);
            diagnostics["liftgate_recovery"] = visit.clone();
        }
        diagnostics["request_chain"] = json!({
            "chain_id": self.root.chain_id,
            "request_usage_event_id": self.root.request_usage_event_id,
            "record_kind": "request",
            "complete": true,
            "attempt_count": attempt_details.len(),
        });
        diagnostics["request_chain"]["attempts"] = Value::Array(attempt_details);
        event.routing_diagnostics_json = Some(diagnostics.to_string());
        crate::usage_retention::apply_request_body_retention(&mut event);
        Ok(event)
    }
}

impl Drop for ChainStore {
    fn drop(&mut self) {
        // Provider stream finalizers own Arc<ChainStore> too. The last reference
        // therefore sees their real usage without a timeout or a second write.
        let event = match self.complete_usage() {
            Ok(event) => event,
            Err(error) => {
                tracing::error!(%error, "failed to consolidate request usage");
                return;
            },
        };
        let inner = self.inner.clone();
        tokio::spawn(async move {
            if let Err(error) = inner.apply_usage_rollup_owned(event).await {
                tracing::error!(%error, "failed to persist complete request usage");
            }
        });
    }
}

#[cfg(test)]
mod tests;
