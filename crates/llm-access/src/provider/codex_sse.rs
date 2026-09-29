//! Completed-Codex SSE accumulation + Codex usage/preflight recording.


use axum::http::StatusCode;
use llm_access_codex::{
    response::extract_usage_from_bytes,
    types::{PreparedGatewayRequest, UsageBreakdown},
};
use llm_access_core::{
    provider::ProviderType,
    store::{AuthenticatedKey, ControlStore, ProviderCodexRoute},
    usage::UsageEvent,
};
use serde_json::Value;

use super::{
    codex_auth::codex_protocol_family_for_endpoint,
    codex_dispatch::codex_status_from_error_json_value,
    errors::extract_error_message_from_json_value,
    usage_meta::{captured_body_json, should_capture_request_details},
    util::{clamp_u64_to_i64, clamp_usize_to_i64, now_millis},
    CodexPreflightFailureRecord, CompletedCodexSse, CompletedCodexSseAccumulator,
    CompletedCodexSseError, ProviderUsageMetadata, SsePayload,
};

impl CompletedCodexSseAccumulator {
    fn observe_payload(
        &mut self,
        event_type: Option<&str>,
        data: &str,
    ) -> Result<(), &'static str> {
        let mut value =
            serde_json::from_str::<Value>(data).map_err(|_| "invalid codex upstream SSE JSON")?;
        if let (Some(event_type), Some(object)) = (event_type, value.as_object_mut()) {
            object
                .entry("type")
                .or_insert_with(|| Value::String(event_type.to_string()));
        }
        if let Some(observed_usage) = extract_usage_from_bytes(data.as_bytes()) {
            self.usage = Some(observed_usage);
        }
        self.capture_failure(&value);

        match value.get("type").and_then(Value::as_str) {
            Some("response.output_item.done") => {
                if let Some(item) = value.get("item") {
                    let output_index = value
                        .get("output_index")
                        .and_then(Value::as_u64)
                        .unwrap_or(self.output_items.len() as u64);
                    self.output_items.insert(output_index, item.clone());
                }
            },
            Some("response.output_text.delta") => {
                self.capture_fallback_item_id(&value);
                if let Some(delta) = value.get("delta").and_then(Value::as_str) {
                    self.delta_text.push_str(delta);
                }
            },
            Some("response.output_text.done") => {
                self.capture_fallback_item_id(&value);
                if let Some(text) = value.get("text").and_then(Value::as_str) {
                    self.done_text = Some(text.to_string());
                }
            },
            Some("response.completed") if self.failure.is_none() && self.incomplete.is_none() => {
                self.response = Some(
                    value
                        .get("response")
                        .cloned()
                        .ok_or("codex upstream terminal response event is missing response")?,
                );
            },
            Some("response.incomplete") if self.failure.is_none() && self.response.is_none() => {
                self.incomplete = Some(value);
            },
            _ => {},
        }

        Ok(())
    }

    fn capture_failure(&mut self, value: &Value) {
        if self.failure.is_some() || self.response.is_some() {
            return;
        }
        let event_type = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let looks_like_failure =
            matches!(event_type, "error" | "response.error" | "response.failed")
                || has_non_null_pointer(value, "/response/error")
                || has_non_null_field(value, "error");
        if looks_like_failure
            && extract_error_message_from_json_value(value)
                .map(|message| !message.trim().is_empty())
                .unwrap_or(false)
        {
            self.failure = Some(value.clone());
        }
    }

    fn capture_fallback_item_id(&mut self, value: &Value) {
        if self.fallback_item_id.is_none() {
            self.fallback_item_id = value
                .get("item_id")
                .and_then(Value::as_str)
                .map(ToString::to_string);
        }
    }

    fn finish(mut self) -> Result<CompletedCodexSse, CompletedCodexSseError> {
        if let Some(incomplete) = self.incomplete.take() {
            let reason = incomplete
                .pointer("/response/incomplete_details/reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            if !matches!(reason, "max_output_tokens" | "max_tokens" | "length") {
                return Err(CompletedCodexSseError {
                    status: StatusCode::BAD_GATEWAY,
                    message: format!("Incomplete response returned, reason: {reason}"),
                    body: Some(incomplete.to_string()),
                });
            }
            let mut response =
                incomplete
                    .get("response")
                    .cloned()
                    .ok_or_else(|| CompletedCodexSseError {
                        status: StatusCode::BAD_GATEWAY,
                        message: "codex upstream response.incomplete event is missing response"
                            .to_string(),
                        body: Some(incomplete.to_string()),
                    })?;
            self.patch_empty_completed_output(&mut response);
            return Ok(CompletedCodexSse {
                response,
                usage: self.usage,
            });
        }
        let Some(mut response) = self.response.take() else {
            if let Some(failure) = self.failure.as_ref() {
                return Err(completed_codex_sse_error_from_value(failure));
            }
            return Err(CompletedCodexSseError {
                status: StatusCode::BAD_GATEWAY,
                message: "codex upstream SSE stream did not include response.completed".to_string(),
                body: None,
            });
        };
        self.patch_empty_completed_output(&mut response);
        Ok(CompletedCodexSse {
            response,
            usage: self.usage,
        })
    }

    fn patch_empty_completed_output(&self, response: &mut Value) {
        if response
            .get("output")
            .and_then(Value::as_array)
            .is_some_and(|items| !items.is_empty())
        {
            return;
        }

        let output = if self.output_items.is_empty() {
            let Some(text) = self
                .done_text
                .as_deref()
                .filter(|text| !text.is_empty())
                .or_else(|| (!self.delta_text.is_empty()).then_some(self.delta_text.as_str()))
            else {
                return;
            };
            let item_id = self.fallback_item_id.as_deref().unwrap_or("msg_0");
            serde_json::json!([{
                "id": item_id,
                "type": "message",
                "role": "assistant",
                "status": "completed",
                "content": [{
                    "type": "output_text",
                    "text": text
                }]
            }])
        } else {
            Value::Array(self.output_items.values().cloned().collect())
        };

        if let Some(response) = response.as_object_mut() {
            response.insert("output".to_string(), output);
        }
    }
}

fn has_non_null_field(value: &Value, field: &str) -> bool {
    value.get(field).is_some_and(|value| !value.is_null())
}

fn has_non_null_pointer(value: &Value, pointer: &str) -> bool {
    value.pointer(pointer).is_some_and(|value| !value.is_null())
}

fn completed_codex_sse_error_from_value(value: &Value) -> CompletedCodexSseError {
    let message = extract_error_message_from_json_value(value)
        .map(|message| message.trim().to_string())
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| "Unknown upstream error".to_string());
    let status = codex_status_from_error_json_value(value).unwrap_or(StatusCode::BAD_GATEWAY);
    CompletedCodexSseError {
        status,
        message,
        body: Some(value.to_string()),
    }
}
pub fn completed_response_from_sse_bytes(
    bytes: &[u8],
) -> Result<CompletedCodexSse, CompletedCodexSseError> {
    let mut accumulator = CompletedCodexSseAccumulator::default();
    for payload in sse_payloads(bytes) {
        let data = payload.data;
        if data.trim() == "[DONE]" {
            continue;
        }
        accumulator
            .observe_payload(payload.event.as_deref(), &data)
            .map_err(|message| CompletedCodexSseError {
                status: StatusCode::BAD_GATEWAY,
                message: message.to_string(),
                body: None,
            })?;
    }
    accumulator.finish()
}
fn sse_payloads(bytes: &[u8]) -> Vec<SsePayload> {
    let text = String::from_utf8_lossy(bytes).replace("\r\n", "\n");
    text.split("\n\n")
        .filter_map(|event| {
            let event_type = event.lines().find_map(|line| {
                line.strip_prefix("event:")
                    .map(|value| value.strip_prefix(' ').unwrap_or(value).trim())
                    .filter(|value| !value.is_empty())
                    .map(ToString::to_string)
            });
            let data = event
                .lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(|line| line.strip_prefix(' ').unwrap_or(line))
                .collect::<Vec<_>>();
            if data.is_empty() {
                None
            } else {
                Some(SsePayload {
                    event: event_type,
                    data: data.join("\n"),
                })
            }
        })
        .collect()
}
pub async fn record_codex_preflight_failure(record: CodexPreflightFailureRecord<'_>) {
    record.meta.mark_stream_finish();
    if let Some(metrics) = &record.meta.codex_turn_state_metrics {
        metrics.finish(record.status, record.meta);
    }
    let event = UsageEvent {
        event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        created_at_ms: now_millis(),
        provider_type: ProviderType::Codex,
        protocol_family: codex_protocol_family_for_endpoint(record.endpoint),
        key_id: record.key.key_id.clone(),
        key_name: record.key.key_name.clone(),
        account_name: None,
        account_group_id_at_event: None,
        route_strategy_at_event: None,
        request_method: record.meta.request_method.clone(),
        request_url: record.meta.request_url.clone(),
        endpoint: record.endpoint.to_string(),
        model: record.model,
        mapped_model: None,
        status_code: i64::from(record.status.as_u16()),
        request_body_bytes: record.meta.request_body_bytes,
        quota_failover_count: record.meta.quota_failover_count,
        retry: record.meta.retry.clone(),
        routing_diagnostics_json: record.meta.routing_diagnostics_json.clone(),
        input_uncached_tokens: 0,
        input_cached_tokens: 0,
        output_tokens: 0,
        billable_tokens: 0,
        credit_usage: None,
        usage_missing: true,
        credit_usage_missing: false,
        client_ip: record.meta.client_ip.clone(),
        ip_region: record.meta.ip_region.clone(),
        request_headers_json: record.meta.request_headers_json.clone(),
        upstream_request: record.meta.upstream_request.clone(),
        last_message_content: record.meta.last_message_content.clone(),
        client_request_body_json: captured_body_json(&record.meta.client_request_body_json),
        upstream_request_body_json: captured_body_json(&record.meta.upstream_request_body_json),
        full_request_json: captured_body_json(&record.meta.full_request_json),
        error_message: record.meta.error_message.clone(),
        error_class: record.meta.error_class.clone(),
        session_blocked: record.meta.session_blocked,
        response_image_count: None,
        error_body: record.meta.error_body.clone(),
        response_body: record.meta.response_body.clone(),
        timing: record.meta.to_timing(),
        stream: record.meta.to_stream_details(),
    };
    match record.control_store.apply_usage_rollup_owned(event).await {
        Ok(()) => {
            if let Some(context) = record.meta.structured_review_context.as_ref() {
                context.mark_usage_recorded();
            }
        },
        Err(err) => {
            tracing::warn!(
                key_id = %record.key.key_id,
                endpoint = record.endpoint,
                status = %record.status,
                error = %err,
                "failed to record codex preflight failure usage"
            );
        },
    }
}
pub async fn record_codex_usage(
    control_store: &dyn ControlStore,
    key: &AuthenticatedKey,
    prepared: &PreparedGatewayRequest,
    status: StatusCode,
    route: &ProviderCodexRoute,
    usage: UsageBreakdown,
    meta: &ProviderUsageMetadata,
) -> anyhow::Result<()> {
    if let Some(metrics) = &meta.codex_turn_state_metrics {
        metrics.finish(status, meta);
    }
    let is_review = meta.structured_review_context.is_some();
    let capture_request_details =
        should_capture_request_details(status, key.codex_full_request_logging_enabled, is_review);
    let client_request_body_json = capture_request_details
        .then(|| {
            captured_body_json(&meta.client_request_body_json)
                .or_else(|| non_empty_body_json(prepared.client_request_body_or_upstream()))
        })
        .flatten();
    let upstream_request_body_json = capture_request_details
        .then(|| {
            captured_body_json(&meta.upstream_request_body_json)
                .or_else(|| non_empty_body_json(&prepared.request_body))
        })
        .flatten();
    let full_request_json = capture_request_details
        .then(|| {
            captured_body_json(&meta.full_request_json).or_else(|| client_request_body_json.clone())
        })
        .flatten();
    let feedback_diagnostics = meta
        .codex_turn_state_feedback
        .as_ref()
        .map(|feedback| feedback.routing_diagnostics(status, meta));
    let routing_diagnostics_json = codex_usage_routing_diagnostics(
        feedback_diagnostics
            .as_deref()
            .or(meta.routing_diagnostics_json.as_deref()),
        &usage,
        configured_pre_subtraction_tokens(meta.routing_diagnostics_json.as_deref()),
    );
    let event = UsageEvent {
        event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        created_at_ms: now_millis(),
        provider_type: ProviderType::Codex,
        protocol_family: codex_protocol_family_for_endpoint(&prepared.original_path),
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        account_name: Some(route.account_name.clone()),
        account_group_id_at_event: route.account_group_id_at_event.clone(),
        route_strategy_at_event: Some(route.route_strategy_at_event),
        request_method: meta.request_method.clone(),
        request_url: meta.request_url.clone(),
        endpoint: prepared.original_path.clone(),
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        mapped_model: prepared.model.clone(),
        status_code: i64::from(status.as_u16()),
        request_body_bytes: meta
            .request_body_bytes
            .or(Some(clamp_usize_to_i64(prepared.request_body.len()))),
        quota_failover_count: meta.quota_failover_count,
        retry: meta.retry.clone(),
        routing_diagnostics_json,
        input_uncached_tokens: clamp_u64_to_i64(usage.input_uncached_tokens),
        input_cached_tokens: clamp_u64_to_i64(usage.input_cached_tokens),
        output_tokens: clamp_u64_to_i64(usage.output_tokens),
        billable_tokens: clamp_u64_to_i64(
            usage.billable_tokens_with_multiplier(prepared.billable_multiplier),
        ),
        credit_usage: None,
        usage_missing: usage.usage_missing,
        credit_usage_missing: false,
        client_ip: meta.client_ip.clone(),
        ip_region: meta.ip_region.clone(),
        request_headers_json: meta.request_headers_json.clone(),
        upstream_request: meta.upstream_request.clone(),
        last_message_content: meta.last_message_content.clone(),
        client_request_body_json,
        upstream_request_body_json,
        full_request_json,
        error_message: meta.error_message.clone(),
        error_class: meta.error_class.clone(),
        session_blocked: meta.session_blocked,
        response_image_count: None,
        error_body: meta.error_body.clone(),
        response_body: meta.response_body.clone(),
        timing: meta.to_timing(),
        stream: meta.to_stream_details(),
    };
    let result = control_store.apply_usage_rollup_owned(event).await;
    if result.is_ok() {
        if let Some(context) = meta.structured_review_context.as_ref() {
            context.mark_usage_recorded();
        }
    }
    result
}

fn codex_usage_routing_diagnostics(
    existing: Option<&str>,
    usage: &UsageBreakdown,
    pre_subtraction_tokens: u64,
) -> Option<String> {
    if usage.cache_write_input_tokens == 0
        && usage.codex_rollout_budget_units.is_none()
        && usage.service_tier.is_none()
        && pre_subtraction_tokens == 0
    {
        return existing.map(ToString::to_string);
    }
    let mut diagnostics = existing
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut codex_usage = diagnostics
        .remove("codex_usage")
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    codex_usage.insert(
        "cache_write_input_tokens".to_string(),
        Value::from(usage.cache_write_input_tokens),
    );
    if let Some(tier) = &usage.service_tier {
        codex_usage.insert("service_tier".to_string(), Value::String(tier.clone()));
    }
    if let Some(units) = usage.codex_rollout_budget_units.as_ref() {
        codex_usage.insert("codex_rollout_budget_units".to_string(), Value::Number(units.clone()));
    }
    if pre_subtraction_tokens > 0 {
        codex_usage.insert(
            "pre_subtraction_configured_tokens".to_string(),
            Value::from(pre_subtraction_tokens),
        );
        codex_usage.insert(
            "pre_subtraction_applied_tokens".to_string(),
            Value::from(
                pre_subtraction_tokens.min(
                    usage
                        .input_uncached_tokens
                        .saturating_add(usage.input_cached_tokens),
                ),
            ),
        );
    }
    diagnostics.insert("codex_usage".to_string(), Value::Object(codex_usage));
    Some(Value::Object(diagnostics).to_string())
}

fn configured_pre_subtraction_tokens(existing: Option<&str>) -> u64 {
    existing
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get("codex_usage_pre_subtraction").cloned())
        .and_then(|value| value.get("configured_tokens").and_then(Value::as_u64))
        .unwrap_or(0)
}

fn non_empty_body_json(body: &axum::body::Bytes) -> Option<llm_access_core::usage::UsageBody> {
    (!body.is_empty()).then(|| llm_access_core::usage::UsageBody::from_bytes(body.clone()))
}
pub fn missing_codex_usage() -> UsageBreakdown {
    UsageBreakdown {
        usage_missing: true,
        ..UsageBreakdown::default()
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use llm_access_codex::types::UsageBreakdown;
    use serde_json::{json, Number, Value};

    use super::codex_usage_routing_diagnostics;
    use crate::provider::usage_meta::should_capture_request_details;

    #[test]
    fn codex_usage_diagnostics_preserve_current_usage_extensions() {
        let usage = UsageBreakdown {
            cache_write_input_tokens: 4,
            codex_rollout_budget_units: Number::from_f64(2.5),
            ..UsageBreakdown::default()
        };
        let diagnostics = codex_usage_routing_diagnostics(
            Some(r#"{"route":{"strategy":"affinity"},"codex_usage":{"source":"upstream"}}"#),
            &usage,
            0,
        )
        .expect("diagnostics should be present");
        let diagnostics: Value = serde_json::from_str(&diagnostics).expect("valid diagnostics");

        assert_eq!(diagnostics["route"]["strategy"], json!("affinity"));
        assert_eq!(diagnostics["codex_usage"]["source"], json!("upstream"));
        assert_eq!(diagnostics["codex_usage"]["cache_write_input_tokens"], json!(4));
        assert_eq!(diagnostics["codex_usage"]["codex_rollout_budget_units"], json!(2.5));
    }

    #[test]
    fn successful_guard_reviews_always_capture_request_details() {
        assert!(should_capture_request_details(StatusCode::OK, false, true));
        assert!(!should_capture_request_details(StatusCode::OK, false, false));
        for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::SERVICE_UNAVAILABLE] {
            assert!(!should_capture_request_details(status, true, true));
        }
    }
}
