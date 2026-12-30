//! Convert terminal Cursor/Grok protocol events into shared usage records.

use std::{sync::Arc, time::UNIX_EPOCH};

use llm_access_core::{
    provider::{ProtocolFamily, ProviderType, RouteStrategy},
    usage::{UsageEvent, UsageStreamDetails},
};
use llm_access_managed_protocol::monitor::{
    CompletedRequest, CompletionSink, EndpointKind, RequestStatus,
};

use crate::{
    managed_data_plane::dispatch_snapshot::ManagedDispatchCache,
    runtime::{UsageAccounting, UsageEventFlusherHandle},
};

/// Terminal records enter the same byte-bounded batch writer as the main API.
/// HTTP admission also bounds records waiting to enter that writer; remote
/// accounting uses compact rollup batches rather than full request records.
pub struct ManagedUsageRecorder {
    pub(crate) accounting: Arc<UsageAccounting>,
    pub(crate) flusher: Arc<UsageEventFlusherHandle>,
    pub(crate) dispatch: Arc<ManagedDispatchCache>,
}

impl std::fmt::Debug for ManagedUsageRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedUsageRecorder")
            .finish_non_exhaustive()
    }
}

impl ManagedUsageRecorder {
    pub(crate) async fn refresh_config(
        &self,
        store: &dyn llm_access_core::store::AdminConfigStore,
    ) -> anyhow::Result<()> {
        self.accounting
            .update_config(store.get_admin_runtime_config().await?);
        Ok(())
    }

    /// Drain accepted records after all HTTP streams have finished.
    pub async fn shutdown(&self) {
        self.flusher.shutdown().await;
    }
}

impl CompletionSink for ManagedUsageRecorder {
    fn completed(&self, request: CompletedRequest) {
        let Some(event) = event_from_completed(&request) else {
            tracing::error!(request_id = %request.request_id, "managed usage missing key metadata");
            return;
        };
        let reservation = request.request_metadata.usage_reservation.clone();
        if let Some(lease) = &reservation {
            lease.account_payload_bytes(crate::runtime::estimate_usage_event_bytes(&event));
        }
        drop(request);
        let accounting = self.accounting.clone();
        let dispatch = self.dispatch.clone();
        // The request reserved producer capacity before reading its body. This
        // task keeps that reservation until the writer takes ownership; it
        // cannot become an unbounded second payload queue.
        tokio::spawn(async move {
            let event_id = event.event_id.clone();
            let key_id = event.key_id.clone();
            let billable_tokens = event.billable_tokens;
            match accounting.enqueue_reserved(vec![event], reservation).await {
                Ok(()) => dispatch.apply_key_billable_usage(&key_id, billable_tokens),
                Err(error) => tracing::error!(%event_id, %error, "managed usage writer stopped"),
            }
        });
    }
}

// Denials bypass the completion sink. Use the same bounded, gateway-owned
// attribution as the normal terminal record, independent of body retention.
pub(super) fn annotate_client(
    diagnostics: &mut serde_json::Value,
    report: &llm_access_core::client_instructions::Normalization,
) {
    diagnostics["client_instruction_normalization"] = serde_json::json!(report);
    diagnostics["harness"] = serde_json::json!(report.harness);
}

fn event_from_completed(request: &CompletedRequest) -> Option<UsageEvent> {
    let key_id = request.key_id.clone()?;
    let key_name = request.key_name.clone()?;
    let status_code = i64::from(request.http_status.unwrap_or(match request.status {
        RequestStatus::Failed => 502,
        RequestStatus::Abandoned => 499,
        _ => 200,
    }));
    let estimated_success =
        request.status == RequestStatus::Completed && (200..300).contains(&status_code);
    let accounting = request.usage_provenance.as_ref().map(|usage| {
        if estimated_success {
            usage.accounting()
        } else {
            usage.clone()
        }
    });
    let (input_tokens, cache_read_tokens, cache_write_tokens, output_tokens) =
        accounting.as_ref().map_or(
            (
                request.input_tokens,
                request.cache_read_tokens,
                request.cache_write_tokens,
                request.output_tokens,
            ),
            |usage| {
                (
                    usage.uncached_input(),
                    usage.cache_read_tokens,
                    usage.cache_write_tokens,
                    usage.output_tokens,
                )
            },
        );
    let input = input_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let cache_read = cache_read_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let cache_write = cache_write_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let cached_input = cache_read.saturating_add(cache_write);
    let output = output_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    // Use the same inclusive total as the downstream wire, counting cache
    // once. Successful native Cursor requests may use explicitly labeled
    // estimates; other transports and failed requests retain reported usage.
    let billable_input = accounting
        .as_ref()
        .and_then(|usage| usage.input_tokens)
        .map(|input| input.min(i64::MAX as u64) as i64)
        .unwrap_or_else(|| input.saturating_add(cached_input));
    let usage_missing = request.usage_provenance.as_ref().map_or_else(
        || {
            request.input_tokens.is_none()
                && request.cache_read_tokens.is_none()
                && request.cache_write_tokens.is_none()
                && request.output_tokens.is_none()
        },
        |usage| !usage.complete(),
    );
    let endpoint = match request.endpoint {
        EndpointKind::Messages => "/v1/messages",
        EndpointKind::Responses => "/v1/responses",
        EndpointKind::CountTokens => "/v1/messages/count_tokens",
        EndpointKind::Decisions => "/v1/decisions",
    };
    let request_url = if request.request_metadata.request_url.is_empty() {
        endpoint.to_string()
    } else {
        request.request_metadata.request_url.clone()
    };
    let client_ip = if request.request_metadata.client_ip.is_empty() {
        "unknown".to_string()
    } else {
        request.request_metadata.client_ip.clone()
    };
    let request_headers_json = if request.request_metadata.request_headers_json.is_empty() {
        "{}".to_string()
    } else {
        request.request_metadata.request_headers_json.clone()
    };
    let route_strategy_at_event = request
        .route_strategy_at_event
        .as_deref()
        .and_then(RouteStrategy::from_storage_str);
    let latency_ms = request.latency.as_millis().min(i64::MAX as u128) as i64;
    let mut timing = request.request_metadata.timing.clone();
    timing.latency_ms.get_or_insert(latency_ms);
    timing.stream_finish_ms.get_or_insert(latency_ms);

    let mut routing_diagnostics = serde_json::json!({
        "protocol": match request.provider.as_deref() { Some("grok") => "grok-build-responses", Some("opencode") => "opencode-system-one", _ => "cursor-agent-run" },
        "session_id": request.session_id,
        "client_type": request.client_type,
        "effort": request.effort,
        "key_reasoning_effort": request.request_metadata.key_reasoning_effort,
        "key_reasoning_mode": request.request_metadata.key_reasoning_mode,
        "transport": request.provider,
        "transport_attempts": request.transport_attempts,
        "stream_chunks": request.stream_chunks,
        "status": request.status.label(),
        "timing_phases_ms": request.request_metadata.phase_ms,
        "cache_read_tokens": cache_read_tokens,
        "cache_write_tokens": cache_write_tokens,
        "cursor_usage": request.usage_provenance,
        "cursor_usage_accounting": accounting,
        "cursor_usage_estimation": request.usage_provenance.as_ref()
            .filter(|_| estimated_success)
            .map(|usage| usage.estimation()),
        "response_body_truncated": request.response_body_truncated,
        "responses_adaptation": request.responses_adaptation,
    });
    if let Some(review) = request
        .request_metadata
        .content_review
        .as_ref()
        .and_then(serde_json::Value::as_object)
    {
        if let Some(target) = routing_diagnostics.as_object_mut() {
            target.extend(review.clone());
        }
    }
    if let Some(link) = request
        .transport_attempts
        .iter()
        .find(|attempt| attempt["kind"] == "review_link")
    {
        routing_diagnostics["special_request_type"] =
            serde_json::json!("kiro_thinking_guard_review_provider");
        routing_diagnostics["review_id"] = link["review_id"].clone();
        routing_diagnostics["review_key_id"] = link["review_key_id"].clone();
        if let Some(parent)=&request.request_metadata.review_request_owner{
            routing_diagnostics["request_owner_id"]=serde_json::json!(parent);
        }
        routing_diagnostics["billing_scope"] = serde_json::json!("provider_cost");
    }
    if let Some(trace) = request.request_metadata.moderation_fallback.as_ref() {
        routing_diagnostics["special_request_type"] = serde_json::Value::String(
            if trace.trigger == "moderation" {
                "moderation_fallback_provider"
            } else {
                "kiro_key_fallback_provider"
            }
            .into(),
        );
        routing_diagnostics["moderation_fallback"] =
            serde_json::to_value(trace).unwrap_or(serde_json::Value::Null);
        routing_diagnostics["billing_scope"] = serde_json::Value::String("provider_cost".into());
    }
    annotate_client(
        &mut routing_diagnostics,
        &request.request_metadata.client_instruction_normalization,
    );
    if routing_diagnostics["billing_scope"] == "provider_cost"
        || request.endpoint == EndpointKind::Decisions
    {
        routing_diagnostics["harness"] =
            serde_json::json!(llm_access_core::client_instructions::HarnessReport::internal());
    }
    if let Some(provider_usage) = request.provider_usage_details.clone().or_else(|| {
        request.response_body.as_deref().and_then(|body| {
            llm_access_managed_protocol::monitor::provider_usage_details(body.as_bytes())
        })
    }) {
        routing_diagnostics["provider_usage_body"] = provider_usage;
    }

    let shared_request = request
        .request_metadata
        .moderation_fallback
        .as_ref()
        .and_then(|trace| trace.request_chain.as_ref());
    if let Some(chain) = shared_request {
        routing_diagnostics["kiro_request_chain"] =
            serde_json::to_value(chain).unwrap_or_default();
    }
    let mut event = UsageEvent {
        event_id: request
            .request_metadata
            .usage_event_id
            .clone()
            .unwrap_or_else(|| request.request_id.clone()),
        created_at_ms: request
            .finished_at
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
            .unwrap_or(0),
        provider_type: match request.provider.as_deref() {
            Some("opencode") => ProviderType::Opencode,
            _ => ProviderType::Cursor,
        },
        protocol_family: match request.endpoint {
            EndpointKind::Responses | EndpointKind::Decisions => ProtocolFamily::OpenAi,
            EndpointKind::Messages | EndpointKind::CountTokens => ProtocolFamily::Anthropic,
        },
        key_id,
        key_name,
        account_name: request.account_name.clone(),
        account_group_id_at_event: request.account_group_id_at_event.clone(),
        route_strategy_at_event,
        request_method: "POST".into(),
        request_url,
        endpoint: endpoint.into(),
        model: request.model.clone(),
        mapped_model: request
            .mapped_model
            .clone()
            .or_else(|| request.model.clone()),
        status_code,
        request_body_bytes: request.request_metadata.request_body_bytes,
        quota_failover_count: request.quota_failover_count,
        retry: request.retry.clone(),
        input_uncached_tokens: input,
        input_cached_tokens: cached_input,
        output_tokens: output,
        billable_tokens: billable_input.saturating_add(output),
        usage_missing,
        credit_usage_missing: true,
        client_ip,
        ip_region: "unknown".into(),
        request_headers_json,
        upstream_request: request.request_metadata.upstream_request.clone(),
        last_message_content: request.request_metadata.last_message_content.clone(),
        client_request_body_json: shared_request
            .is_none()
            .then(|| request.request_metadata.client_request_body_json.clone())
            .flatten(),
        upstream_request_body_json: shared_request
            .is_none()
            .then(|| request.request_metadata.upstream_request_body_json.clone())
            .flatten(),
        full_request_json: shared_request
            .is_none()
            .then(|| request.request_metadata.full_request_json.clone())
            .flatten(),
        routing_diagnostics_json: Some(routing_diagnostics.to_string()),
        error_message: request.error.clone(),
        error_class: (request.provider.as_deref() == Some("opencode")
            && request.status != RequestStatus::Completed)
            .then(|| request.error.clone())
            .flatten(),
        response_body: request.response_body.clone(),
        timing,
        stream: UsageStreamDetails {
            stream_completed_cleanly: Some(request.status == RequestStatus::Completed),
            downstream_disconnect: Some(request.status == RequestStatus::Abandoned),
            final_event_type: request.final_event_type.clone(),
            bytes_streamed: Some(request.streamed_bytes.min(i64::MAX as u64) as i64),
        },
        ..UsageEvent::default()
    };
    crate::usage_retention::apply_request_body_retention(&mut event);
    Some(event)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use llm_access_core::usage::ModerationFallbackTrace;
    use llm_access_managed_protocol::{
        monitor::{CompletedRequest, EndpointKind, RequestStatus},
        provider::ManagedRequestMetadata,
    };

    use super::event_from_completed;

    #[test]
    fn managed_account_failures_drop_request_bodies_before_completion_is_queued() {
        for provider in ["cursor", "grok"] {
            let mut request = completed_request();
            request.provider = Some(provider.into());
            request.status = RequestStatus::Failed;
            request.http_status = Some(429);
            request.response_body = Some(r#"{"error":{"code":"insufficient_quota"}}"#.into());
            request.request_metadata.full_request_logging_enabled = true;
            request.request_metadata.client_request_body_json = Some("client".into());
            request.request_metadata.upstream_request_body_json = Some("upstream".into());
            request.request_metadata.full_request_json = Some("full".into());
            let event = event_from_completed(&request).expect("usage");
            assert!(event.client_request_body_json.is_none(), "{provider}");
            assert!(event.upstream_request_body_json.is_none());
            assert!(event.full_request_json.is_none());
            assert!(event.response_body.is_none());
            assert_eq!(event.status_code, 429);
        }
    }


    #[test]
    fn admission_wait_is_visible_without_doubling_managed_total_latency() {
        let mut request = completed_request();
        request.latency = std::time::Duration::from_millis(7500);
        request
            .request_metadata
            .phase_ms
            .insert("usage_admission_wait".into(), 5000);
        let event = event_from_completed(&request).expect("event");
        assert_eq!(event.timing.latency_ms, Some(7500));
        assert_eq!(event.timing.stream_finish_ms, Some(7500));
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        assert_eq!(diagnostics["timing_phases_ms"]["usage_admission_wait"], 5000);
    }

    #[test]
    fn build_account_rollup_preserves_cache_write_pricing_without_changing_key_quota() {
        let mut request = completed_request();
        request.provider = Some("grok".into());
        request.account_name = Some("build-fixture".into());
        request.usage_provenance = Some(llm_access_managed_protocol::usage::UsageProvenance {
            input_tokens: Some(100),
            output_tokens: Some(9),
            cache_read_tokens: Some(80),
            cache_write_tokens: Some(5),
            ..Default::default()
        });
        let event = event_from_completed(&request).expect("event");
        let delta = llm_access_core::store::AccountModelUsageRollupDelta::from_usage_event(&event)
            .expect("account delta");
        assert_eq!(
            (
                delta.input_uncached_tokens,
                delta.input_cached_tokens,
                delta.cache_write_input_tokens
            ),
            (20, 80, 5)
        );
        assert_eq!(
            (event.input_uncached_tokens, event.input_cached_tokens, event.billable_tokens),
            (15, 85, 109)
        );
        assert_eq!(delta.usage_missing_events, 0);
        let mut unrelated = event.clone();
        unrelated.provider_type = llm_access_core::provider::ProviderType::Kiro;
        let delta =
            llm_access_core::store::AccountModelUsageRollupDelta::from_usage_event(&unrelated)
                .expect("other provider");
        assert_eq!(delta.cache_write_input_tokens, 0);
    }

    #[test]
    fn cursor_policy_usage_matches_wire_without_estimating_rejections() {
        let mut request = completed_request();
        request.usage_provenance = Some(llm_access_managed_protocol::usage::UsageProvenance {
            estimated_input_tokens: 1000,
            estimated_output_tokens: 37,
            cursor_cache_hit_rate_bps: Some(7500),
            ..Default::default()
        });
        let event = event_from_completed(&request).expect("test usage");
        assert_eq!(
            (
                event.input_uncached_tokens,
                event.input_cached_tokens,
                event.output_tokens,
                event.billable_tokens
            ),
            (250, 750, 37, 1037)
        );
        assert!(event.usage_missing, "upstream did not report these estimates");
        let diag: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("test usage"),
        )
        .expect("test usage");
        assert!(diag["cursor_usage"]["input_tokens"].is_null());
        assert_eq!(diag["cursor_usage_estimation"]["cache_hit_rate_bps"], 7500);
        for status in [200, 429, 499, 502] {
            request.http_status = Some(status);
            request.status = RequestStatus::Failed;
            let event = event_from_completed(&request).expect("test usage");
            assert_eq!(
                (
                    event.input_uncached_tokens,
                    event.input_cached_tokens,
                    event.output_tokens,
                    event.billable_tokens
                ),
                (0, 0, 0, 0)
            );
        }
    }

    #[test]
    fn cursor_estimates_are_not_billed_or_marked_reported() {
        let mut request = completed_request();
        // Even a stale presentation counter must not override provenance.
        request.input_tokens = Some(37_153);
        request.output_tokens = Some(478);
        request.usage_provenance = Some(llm_access_managed_protocol::usage::UsageProvenance {
            estimated_input_tokens: 37_153,
            estimated_output_tokens: 478,
            ..Default::default()
        });
        let event = event_from_completed(&request).expect("shared usage event");
        assert!(event.usage_missing);
        assert_eq!(event.billable_tokens, 0);
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("routing diagnostics"),
        )
        .expect("valid diagnostics JSON");
        assert_eq!(diagnostics["cursor_usage"]["estimated_input_tokens"], 37_153);
        assert!(diagnostics["cache_read_tokens"].is_null());
        request
            .usage_provenance
            .as_mut()
            .expect("Cursor usage observation")
            .record(Some(0), Some(0), Some(0), Some(0), Some(0));
        assert!(
            !event_from_completed(&request)
                .expect("zero usage event")
                .usage_missing,
            "reported zero is a complete observation"
        );
        assert_eq!(
            event_from_completed(&request)
                .expect("zero usage event")
                .billable_tokens,
            0
        );
    }

    #[test]
    fn partial_usage_provenance_preserves_known_total_without_fabricating_cache() {
        let mut request = completed_request();
        request.usage_provenance = Some(llm_access_managed_protocol::usage::UsageProvenance {
            input_tokens: Some(100),
            output_tokens: Some(7),
            estimated_input_tokens: 999_999,
            ..Default::default()
        });
        let event = event_from_completed(&request).expect("partial usage event");
        assert!(event.usage_missing);
        assert_eq!(event.billable_tokens, 107);
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("routing diagnostics"),
        )
        .expect("valid diagnostics JSON");
        assert!(diagnostics["cache_read_tokens"].is_null());
        request
            .usage_provenance
            .as_mut()
            .expect("Cursor usage observation")
            .record(None, None, Some(80), Some(15), Some(0));
        let event = event_from_completed(&request).expect("complete usage event");
        assert!(!event.usage_missing);
        assert_eq!(
            (event.input_uncached_tokens, event.input_cached_tokens, event.billable_tokens),
            (5, 95, 107)
        );
    }

    #[test]
    fn completion_keeps_shared_route_identity() {
        let now = SystemTime::now();
        let event = event_from_completed(&CompletedRequest {
            transport_attempts: Vec::new(),
            request_id: "request-1".into(),
            session_id: Some("session-1".into()),
            provider: Some("cursor".into()),
            model: Some("claude-sonnet-4-5".into()),
            mapped_model: Some("claude-sonnet-4-5".into()),
            account_name: Some("cursor-account-a".into()),
            key_id: Some("key-a".into()),
            key_name: Some("Cursor team".into()),
            account_group_id_at_event: Some("group-a".into()),
            route_strategy_at_event: Some("auto".into()),
            request_metadata: ManagedRequestMetadata {
                request_url: "https://example.test/api/cursor-gateway/v1/messages".into(),
                client_ip: "198.51.100.20".into(),
                request_headers_json: r#"{"x-request-id":["request-1"]}"#.into(),
                request_body_bytes: Some(128),
                last_message_content: Some("hello".into()),
                client_request_body_json: Some(r#"{"model":"claude"}"#.into()),
                full_request_json: Some(r#"{"model":"claude"}"#.into()),
                upstream_request_body_json: Some(r#"{"model":"claude-upstream"}"#.into()),
                upstream_request: llm_access_core::usage::UsageUpstreamRequest {
                    method: Some("POST".into()),
                    url: Some("https://upstream.example/v1/messages".into()),
                    headers_json: Some(r#"{"authorization":["<redacted>"]}"#.into()),
                },
                ..ManagedRequestMetadata::default()
            },
            client_type: Some("cli".into()),
            effort: None,
            endpoint: EndpointKind::Messages,
            finished_at: now,
            status: RequestStatus::Completed,
            http_status: Some(200),
            latency: Duration::from_millis(80),
            streamed_bytes: 512,
            stream_chunks: 4,
            input_tokens: Some(12),
            usage_provenance: None,
            cache_read_tokens: Some(6),
            cache_write_tokens: Some(2),
            output_tokens: Some(8),
            quota_failover_count: 0,
            retry: Default::default(),
            error: None,
            response_body: Some(r#"{"type":"message"}"#.into()),
            response_body_truncated: false,
            provider_usage_details: None,
            responses_adaptation: None,
            final_event_type: Some("message_stop".into()),
        })
        .expect("shared key metadata");

        assert_eq!(event.key_id, "key-a");
        assert_eq!(event.account_name.as_deref(), Some("cursor-account-a"));
        assert_eq!(event.input_cached_tokens, 8);
        assert_eq!(event.billable_tokens, 28);
        assert_eq!(event.stream.bytes_streamed, Some(512));
        assert_eq!(event.client_ip, "198.51.100.20");
        assert_eq!(event.request_body_bytes, Some(128));
        assert_eq!(event.last_message_content.as_deref(), Some("hello"));
        assert_eq!(event.client_request_body_json.as_deref(), Some(r#"{"model":"claude"}"#));
        assert_eq!(
            event.upstream_request.url.as_deref(),
            Some("https://upstream.example/v1/messages")
        );
        assert_eq!(event.response_body.as_deref(), Some(r#"{"type":"message"}"#));
        assert_eq!(event.stream.final_event_type.as_deref(), Some("message_stop"));

        let batch = llm_access_core::store::UsageRollupBatch::from_usage_events(
            "test-rollup".into(),
            None,
            event.created_at_ms,
            &[event],
        )
        .expect("rollup batch");
        assert_eq!(batch.source_event_count, 1);
        assert_eq!(batch.deltas.len(), 1);
        assert_eq!(batch.deltas[0].key_id, "key-a");
        assert_eq!(batch.deltas[0].input_uncached_tokens, 12);
        assert_eq!(batch.deltas[0].input_cached_tokens, 8);
        assert_eq!(batch.deltas[0].output_tokens, 8);
        assert_eq!(batch.deltas[0].billable_tokens, 28);
    }

    #[test]
    fn completion_without_authenticated_key_is_rejected() {
        let mut request = completed_request();
        request.key_id = None;
        assert!(event_from_completed(&request).is_none());
    }

    #[test]
    fn fallback_completion_uses_predetermined_event_id_and_exact_provider_usage() {
        let mut request = completed_request();
        request.request_metadata.usage_event_id = Some("llm-usage-cursor".into());
        request.request_metadata.moderation_fallback = Some(ModerationFallbackTrace {
            request_chain: None,
            trigger: "moderation".into(),
            invocation_id: "invocation-1".into(),
            source_usage_event_id: "llm-usage-source".into(),
            cursor_usage_event_id: "llm-usage-cursor".into(),
            review_id: "review-1".into(),
            source_key_id: "kiro-key".into(),
            source_provider: "kiro".into(),
        });
        request.provider_usage_details = Some(serde_json::json!({
            "wire_format": "sse",
            "samples": [{
                "event_type": "response.completed",
                "usage": {
                    "input_tokens": 12,
                    "output_tokens": 3,
                    "server_side_tool_usage_details": {"web_search_calls": 1},
                    "cost_in_usd_ticks": 77
                }
            }],
            "truncated": false
        }));

        let event = event_from_completed(&request).expect("fallback event");
        assert_eq!(event.event_id, "llm-usage-cursor");
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("routing diagnostics"),
        )
        .expect("diagnostics json");
        assert_eq!(diagnostics["special_request_type"], "moderation_fallback_provider");
        assert_eq!(diagnostics["harness"]["id"], "internal");
        assert_eq!(diagnostics["billing_scope"], "provider_cost");
        assert_eq!(diagnostics["moderation_fallback"]["source_usage_event_id"], "llm-usage-source");
        assert_eq!(
            diagnostics["provider_usage_body"]["samples"][0]["usage"]
                ["server_side_tool_usage_details"]["web_search_calls"],
            1
        );
        assert_eq!(
            diagnostics["provider_usage_body"]["samples"][0]["usage"]["cost_in_usd_ticks"],
            77
        );
    }

    #[test]
    fn trusted_chain_provider_failure_keeps_links_without_duplicate_request_payloads() {
        let mut request = completed_request();
        request.status = RequestStatus::Failed;
        request.http_status = Some(503);
        request.request_metadata.client_request_body_json = Some("original".into());
        request.request_metadata.full_request_json = Some("original".into());
        request.request_metadata.upstream_request_body_json = Some("normalized".into());
        request.request_metadata.moderation_fallback = Some(ModerationFallbackTrace {
            request_chain: Some(llm_access_core::usage::UsageRequestChain {
                chain_id: "chain-1".into(),
                request_usage_event_id: "primary-source".into(),
                attempt_usage_event_ids: vec!["primary-source".into(), "fallback-source".into()],
                attempt_offset: 0,
                attempt: 1,
                previous_usage_event_id: Some("primary-source".into()),
            }),
            trigger: "kiro_primary_error".into(),
            invocation_id: "invocation".into(),
            source_usage_event_id: "fallback-source".into(),
            cursor_usage_event_id: "provider-usage".into(),
            review_id: String::new(),
            source_key_id: "kiro-key".into(),
            source_provider: "kiro".into(),
        });
        let event = event_from_completed(&request).expect("event");
        assert!(event.client_request_body_json.is_none());
        assert!(event.upstream_request_body_json.is_none());
        assert!(event.full_request_json.is_none());
        let diag: serde_json::Value =
            serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("diag"))
                .expect("json");
        assert_eq!(diag["kiro_request_chain"]["request_usage_event_id"], "primary-source");
        assert!(llm_access_core::usage::record::receipt_owner(&event).is_none());
        request.request_metadata.usage_event_id = Some("provider-usage".into());
        let linked = event_from_completed(&request).expect("linked provider");
        assert_eq!(llm_access_core::usage::record::receipt_owner(&linked), Some("primary-source"));
    }

    fn completed_request() -> CompletedRequest {
        let now = SystemTime::now();
        CompletedRequest {
            transport_attempts: Vec::new(),
            request_id: "request-1".into(),
            session_id: None,
            provider: Some("cursor".into()),
            model: None,
            mapped_model: None,
            account_name: None,
            key_id: Some("key-a".into()),
            key_name: Some("key".into()),
            account_group_id_at_event: None,
            route_strategy_at_event: Some("auto".into()),
            request_metadata: ManagedRequestMetadata::default(),
            client_type: None,
            effort: None,
            endpoint: EndpointKind::Messages,
            finished_at: now,
            status: RequestStatus::Completed,
            http_status: Some(200),
            latency: Duration::from_millis(1),
            streamed_bytes: 0,
            stream_chunks: 0,
            input_tokens: None,
            usage_provenance: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            output_tokens: None,
            quota_failover_count: 0,
            retry: Default::default(),
            error: None,
            response_body: None,
            response_body_truncated: false,
            provider_usage_details: None,
            responses_adaptation: None,
            final_event_type: None,
        }
    }

    #[test]
    fn opencode_review_usage_keeps_correlation_cost_and_account_once() {
        let mut request = completed_request();
        request.request_id = "llm-usage-fixture".into();
        request.request_metadata.review_request_owner = Some("llm-usage-owner".into());
        request.provider = Some("opencode".into());
        request.endpoint = EndpointKind::Decisions;
        request.model = Some("jev-1.13-free".into());
        request.account_name = Some("opencode-account".into());
        request.input_tokens = Some(20);
        request.output_tokens = Some(4);
        request.transport_attempts = vec![
            serde_json::json!({"kind":"review_link","review_id":"review-1","review_key_id":"review-key"}),
            serde_json::json!({"kind":"upstream_attempt","account_name":"opencode-account","status_code":200,"latency_ms":12}),
        ];
        request.provider_usage_details =
            Some(serde_json::json!({"input_tokens":20,"output_tokens":4,"cost":0.0}));
        let event = event_from_completed(&request).expect("event");
        assert_eq!(event.provider_type, llm_access_core::provider::ProviderType::Opencode);
        assert_eq!(
            (event.input_uncached_tokens, event.output_tokens, event.billable_tokens),
            (20, 4, 24)
        );
        assert_eq!(event.account_name.as_deref(), Some("opencode-account"));
        assert!(event.full_request_json.is_none());
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        assert_eq!(diagnostics["review_id"], "review-1");
        assert_eq!(diagnostics["review_key_id"], "review-key");
        assert_eq!(llm_access_core::usage::record::receipt_owner(&event), Some("llm-usage-owner"));
        assert_eq!(diagnostics["provider_usage_body"]["cost"], 0.0);
        assert_eq!(diagnostics["transport_attempts"][1]["latency_ms"], 12);
    }

    #[test]
    fn managed_client_keeps_the_owner_id_after_review() {
        let mut request = completed_request();
        let mut body = serde_json::json!({
            "tools": [{"name": "private_fixture", "description": "private text"}],
            "input": "private conversation"
        });
        request.request_metadata.client_instruction_normalization =
            llm_access_core::client_instructions::normalize(&mut body);
        let mut denial = serde_json::json!({"content_screening": {"state": "blocked"}});
        super::annotate_client(
            &mut denial,
            &request.request_metadata.client_instruction_normalization,
        );
        assert_eq!(denial["harness"]["id"], "unknown");
        assert_eq!(denial["content_screening"]["state"], "blocked");
        assert!(!denial.to_string().contains("private"));
        request.request_metadata.usage_event_id = Some("llm-usage-owner".into());
        request.request_metadata.content_review = Some(serde_json::json!({
            "content_screening":{"state":"matched","review_id":"signal-1"},
            "content_review":{"review_id":"signal-1","review_completed":true,"review_action":"allow"},
            "review_receipts":[{"kind":"content_review","id":"receipt-1","status_code":200}]
        }));
        for provider in ["opencode", "cursor"] {
            request.provider = Some(provider.into());
            let event = event_from_completed(&request).expect("ordinary client");
            assert_eq!(event.event_id, "llm-usage-owner");
            assert!(llm_access_core::usage::record::receipt_owner(&event).is_none());
            let root: serde_json::Value =
                serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("audit"))
                    .expect("metadata");
            assert_eq!(root["harness"], denial["harness"]);
            assert_eq!(root["review_receipts"][0]["id"], "receipt-1");
            assert_eq!(root["content_screening"]["state"], "matched");
            assert_eq!(root["content_review"]["review_action"], "allow");
        }
    }

    #[test]
    fn transport_failover_attempts_survive_journal_conversion() {
        let mut request = completed_request();
        request.key_id = Some("fallback-key".into());
        request.key_name = Some("fallback".into());
        request.provider = Some("grok".into());
        request.account_name = Some("grok-a".into());
        request.transport_attempts = vec![serde_json::json!({
            "transport":"cursor", "account_name":"cursor-a", "status_code":429,
            "next_transport":"grok", "error":"account quota exceeded"
        })];
        let event = event_from_completed(&request).expect("managed request produces a usage event");
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("usage event retains routing diagnostics"),
        )
        .expect("routing diagnostics are valid JSON");
        assert_eq!(diagnostics["transport"], "grok");
        assert_eq!(
            diagnostics["transport_attempts"],
            serde_json::json!(request.transport_attempts)
        );
        assert_eq!(event.account_name.as_deref(), Some("grok-a"));
    }
}
