//! Publish business-response tickets only after confirmed response completion.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, OnceLock,
};

use axum::http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

use super::{
    state::{Ticket, TicketSource, HEADER},
    Injection, ProbeEvent, TurnStateRuntime,
};
use crate::provider::ProviderUsageMetadata;

pub(crate) struct ResponseFeedback {
    runtime: Arc<TurnStateRuntime>,
    injection: Injection,
    headers: HeaderMap,
    upstream_status: u16,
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
        let mut state = self.runtime.inner.lock();
        let config = state.config.clone();
        if state.epoch != self.injection.epoch {
            result["outcome"] = json!("configuration_changed");
            return result;
        }
        let Some(p) = state
            .partitions
            .get_mut(id)
            .filter(|p| Some(&p.target.credential) == self.injection.credential.as_ref())
        else {
            result["outcome"] = json!("account_changed");
            return result;
        };
        if self.injection.response_egress.id.is_none()
            && self.injection.response_egress.proxy != p.target.account_egress.proxy
        {
            result["outcome"] = json!("configuration_changed");
            return result;
        }
        p.slots.observe_time(&self.headers, now);
        let value = self.headers.get(HEADER).and_then(|v| v.to_str().ok());
        if let Some(used) = &self.injection.snapshot {
            let rejected = p.slots.observe(used, value, p.target.blocks, &config, now);
            p.shape_rejections += u64::from(rejected);
            result["response_state_rejected"] = json!(rejected);
        }
        let Some(value) = value else {
            result["outcome"] = json!("missing_state_header");
            return result;
        };
        p.business_responses += 1;
        let mut fingerprint = None;
        let mut blocks = None;
        let mut replaced_fingerprint = None;
        let mut accepted = false;
        let outcome = match Ticket::parse(value) {
            Ok(ticket) => {
                blocks = Some(ticket.blocks);
                fingerprint = Some(ticket.fingerprint.clone());
                let admission = p.slots.offer(
                    ticket,
                    self.injection.response_egress.clone(),
                    p.target.blocks,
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
        result["replaced_fingerprint"] = json!(replaced_fingerprint);
        result["pool_size"] = json!(pool_size);
        state.events.push_front(ProbeEvent {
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
