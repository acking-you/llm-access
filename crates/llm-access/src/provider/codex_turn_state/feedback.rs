//! Publish business-response tickets only after confirmed response completion.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};

use axum::http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

use super::{
    state::{Ticket, TicketObservation, TicketSource, HEADER},
    Injection, ProbeEvent, TurnStateRuntime,
};
use crate::provider::ProviderUsageMetadata;

pub(crate) struct ResponseFeedback {
    runtime: Arc<TurnStateRuntime>,
    injection: Injection,
    headers: HeaderMap,
    upstream_status: u16,
    headers_received_at_ms: i64,
    completed: AtomicBool,
    result: OnceLock<Value>,
}

impl std::fmt::Debug for ResponseFeedback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Neither response headers nor the injection snapshot may expose raw tickets.
        f.debug_struct("ResponseFeedback").finish_non_exhaustive()
    }
}

impl ResponseFeedback {
    pub(super) fn new(
        runtime: Arc<TurnStateRuntime>,
        injection: Injection,
        headers: &HeaderMap,
        upstream_status: u16,
    ) -> Self {
        let mut selected = HeaderMap::new();
        for name in [HEADER, "date"] {
            if let Some(value) = headers.get(name) {
                selected.insert(name, value.clone());
            }
        }
        Self {
            runtime,
            injection,
            headers: selected,
            upstream_status,
            headers_received_at_ms: chrono::Utc::now().timestamp_millis(),
            completed: AtomicBool::new(false),
            result: OnceLock::new(),
        }
    }

    pub(crate) fn mark_completed(&self) {
        self.completed.store(true, Ordering::Release);
    }

    pub(crate) fn routing_diagnostics(
        &self,
        status: StatusCode,
        meta: &ProviderUsageMetadata,
    ) -> String {
        let result = self.result.get_or_init(|| self.finish(status, meta));
        let mut diagnostics = meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        diagnostics.insert("codex_turn_state_collection".into(), result.clone());
        Value::Object(diagnostics).to_string()
    }

    fn finish(&self, status: StatusCode, meta: &ProviderUsageMetadata) -> Value {
        let now = chrono::Utc::now().timestamp_millis();
        let mut result = json!({"source": "business", "outcome": "response_not_completed", "accepted": false,
            "response_state_present": self.headers.contains_key(HEADER), "upstream_status": self.upstream_status,
            "account_name": self.injection.diagnostic["account_name"], "model": self.injection.diagnostic["model"],
            "proxy_config_id": self.injection.response_egress.id, "proxy_name": self.injection.response_egress.name});
        let observed = self
            .headers
            .get(HEADER)
            .and_then(|value| value.to_str().ok())
            .map(|value| TicketObservation::new(value, self.injection.expected_blocks));
        result["ticket"] = json!(observed);
        if !status.is_success()
            || !(200..300).contains(&self.upstream_status)
            || !self.completed.load(Ordering::Acquire)
            || meta.error_message.is_some()
            || meta.stream_completed_cleanly == Some(false)
            || meta.downstream_disconnect == Some(true)
        {
            return result;
        }
        let Some(id) = &self.injection.partition else {
            return result;
        };
        let _changed = super::persistence::DirtyOnDrop(&self.runtime.dirty);
        let mut state = self.runtime.inner.lock();
        let config = state.config.clone();
        if state.epoch != self.injection.epoch {
            result["outcome"] = json!("configuration_changed");
            return result;
        }
        let Some(mut p) = state.partitions.get_mut(id).filter(|p| {
            p.target.generation == self.injection.generation
                && Some(&p.target.credential) == self.injection.credential.as_ref()
        }) else {
            result["outcome"] = json!("account_changed");
            return result;
        };
        let expected_blocks = p.target.blocks;
        p.slots
            .observe_time(&self.headers, self.headers_received_at_ms);
        p.slots.acquire(expected_blocks, &config, now);
        let value = self.headers.get(HEADER).and_then(|v| v.to_str().ok());
        if self.injection.snapshot.is_some() {
            let rejected = p
                .slots
                .response_rejected(value, expected_blocks, &config, now);
            p.shape_rejections += u64::from(rejected);
            result["response_state_rejected"] = json!(rejected);
        }
        let Some(value) = value else {
            result["outcome"] = json!("missing_state_header");
            return result;
        };
        p.business_responses += 1;
        let mut fingerprint = None;
        let mut issued_at_ms = None;
        let mut blocks = None;
        let mut replaced_fingerprint = None;
        let mut accepted = false;
        let outcome = match Ticket::parse(value) {
            Ok(ticket) => {
                issued_at_ms = Some(ticket.issued_at_ms);
                blocks = Some(ticket.blocks);
                fingerprint = Some(ticket.fingerprint.clone());
                let admission = p.slots.offer(
                    ticket,
                    self.injection.response_egress.clone(),
                    expected_blocks,
                    &config,
                    now,
                    TicketSource::Business,
                );
                accepted = admission.accepted();
                replaced_fingerprint = admission.replaced_fingerprint;
                admission.outcome
            },
            Err(reason) => reason,
        };
        p.business_accepted += u64::from(accepted);
        let pool_size = p.slots.len();
        state.totals.business_responses += 1;
        state.totals.business_accepted += u64::from(accepted);
        result["outcome"] = json!(outcome);
        result["accepted"] = json!(accepted);
        result["fingerprint"] = json!(fingerprint);
        result["blocks"] = json!(blocks);
        result["issued_at_ms"] = json!(issued_at_ms);
        result["expires_at_ms"] =
            json!(issued_at_ms.map(|at| at + config.state_ttl_seconds as i64 * 1000));
        result["replaced_fingerprint"] = json!(replaced_fingerprint);
        result["pool_size"] = json!(pool_size);
        let proxy = Some(self.injection.response_egress.diagnostic(&state.proxies));
        state.events.push_front(ProbeEvent {
            ticket: observed,
            proxy,
            event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
            selection: None,
            issued_at_ms,
            expires_at_ms: issued_at_ms.map(|at| at + config.state_ttl_seconds as i64 * 1000),
            source: TicketSource::Business,
            request_kind: self.injection.diagnostic["request_kind"]
                .as_str()
                .unwrap_or("other")
                .into(),
            is_compact: self.injection.diagnostic["is_compact"] == true,
            fingerprint,
            replaced_fingerprint,
            pool_size,
            attempted: true,
            usage_missing: false,
            at_ms: now,
            account_name: self.injection.diagnostic["account_name"]
                .as_str()
                .unwrap_or_default()
                .into(),
            model: self.injection.diagnostic["model"]
                .as_str()
                .unwrap_or_default()
                .into(),
            proxy_config_id: self.injection.response_egress.id.clone(),
            proxy_name: self.injection.response_egress.name.clone(),
            result: outcome,
            http_status: Some(self.upstream_status),
            blocks,
            duration_ms: meta.started_at.elapsed().as_millis() as u64,
            // Business usage belongs to the existing usage record, never probe totals.
            input_tokens: 0,
            input_cached_tokens: 0,
            output_tokens: 0,
        });
        state.events.truncate(200);
        tracing::info!(account = %self.injection.diagnostic["account_name"], source = "business", result = outcome, pool_size, "codex turn-state replenishment");
        result
    }
}

/// Call on upstream events before protocol adaptation changes their names.
pub(crate) fn observe_completion(meta: &ProviderUsageMetadata, text: &str) {
    if let Some(feedback) = &meta.codex_turn_state_feedback {
        if let Ok(value) = serde_json::from_str::<Value>(text) {
            if value["type"] == "response.completed"
                || (value["object"] == "response" && value["status"] == "completed")
                || (feedback.injection.diagnostic["is_compact"] == true
                    && value["object"] == "response.compaction"
                    && value["output"].is_array()
                    && value.get("error").is_none_or(Value::is_null))
            {
                feedback.mark_completed();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::AdminRuntimeConfig;

    use super::{
        super::tests::{auth, key, request, ticket},
        *,
    };

    #[test]
    fn stream_duration_does_not_extend_ticket_expiry() {
        let now = chrono::Utc::now().timestamp_millis();
        let received = now - 300_000;
        let runtime = Arc::new(TurnStateRuntime::default());
        let config = AdminRuntimeConfig::default();
        let route = crate::provider::tests::codex_route_for_account("a", "token");
        let injection = runtime
            .select(
                &key("key"),
                &route,
                &auth("token"),
                &request("gpt-6-astra"),
                &HeaderMap::new(),
                &config,
            )
            .expect("valid test fixture");
        let mut headers = HeaderMap::new();
        headers.insert(
            "date",
            chrono::DateTime::from_timestamp_millis(received)
                .expect("valid test fixture")
                .to_rfc2822()
                .parse()
                .expect("valid test fixture"),
        );
        // Valid at header receipt, expired by stream completion.
        headers.insert(
            HEADER,
            ticket(now - 3_700_000, 10, 1)
                .value
                .parse()
                .expect("valid test fixture"),
        );
        let mut feedback = ResponseFeedback::new(runtime.clone(), injection, &headers, 200);
        feedback.headers_received_at_ms = received;
        feedback.mark_completed();
        let meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        let result = feedback.finish(StatusCode::OK, &meta);
        assert_eq!(result["outcome"], "state_time_rejected");
        let status = runtime.status(&config);
        assert_eq!(status["sessions"][0]["ticket_count"], 0);
        assert!(
            status["sessions"][0]["clock_skew_seconds"]
                .as_i64()
                .expect("valid test fixture")
                .abs()
                <= 1
        );
    }
}
