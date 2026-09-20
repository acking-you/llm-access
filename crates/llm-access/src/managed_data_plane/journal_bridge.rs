//! Convert terminal Cursor/Grok protocol events into shared usage records.

use std::{
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use anyhow::Context;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType, RouteStrategy},
    store::{UsageRollupBatch, UsageRollupBatchSink},
    usage::{UsageEvent, UsageStreamDetails},
};
use llm_access_managed_protocol::monitor::{CompletedRequest, EndpointKind, RequestStatus};
use tokio::sync::mpsc;

use crate::{
    managed_data_plane::dispatch_snapshot::ManagedDispatchCache,
    rollup_backlog::UsageRollupBacklog, usage_journal::JournalUsageEventSink,
};

const PERSIST_RETRY_DELAY: Duration = Duration::from_secs(1);
const ROLLUP_RETRY_INTERVAL: Duration = Duration::from_secs(30);

/// Drain the monitor's completion channel into the same durable journal used
/// by the main `llm-access` API process.
///
/// The channel is used instead of polling the recent-request ring so a busy
/// process cannot silently lose records between snapshots.
pub async fn pump_completed_requests(
    mut completions: mpsc::Receiver<CompletedRequest>,
    journal: Arc<JournalUsageEventSink>,
    rollup_sink: Arc<dyn UsageRollupBatchSink>,
    dispatch: Arc<ManagedDispatchCache>,
    mut rollup_backlog: UsageRollupBacklog,
) {
    let mut retry_tick = tokio::time::interval(ROLLUP_RETRY_INTERVAL);
    retry_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            request = completions.recv() => {
                let Some(request) = request else {
                    break;
                };
                let Some(event) = event_from_completed(&request) else {
                    tracing::error!(
                        request_id = %request.request_id,
                        "dropping Cursor usage event without shared key metadata"
                    );
                    continue;
                };
                drop(request);
                append_journal_until_durable(journal.as_ref(), &event).await;
                dispatch.apply_key_billable_usage(&event.key_id, event.billable_tokens);
                let batch = match rollup_batch_for_event(&event) {
                    Ok(batch) => batch,
                    Err(error) => {
                        tracing::error!(
                            event_id = %event.event_id,
                            "failed to aggregate Cursor usage rollup: {error:#}"
                        );
                        continue;
                    },
                };
                // Rollups contain only counters. Release full payloads before
                // awaiting the remote store or its retry backlog.
                let event_id = event.event_id.clone();
                drop(event);
                if let Err(error) = rollup_sink
                    .apply_usage_rollup_batches(std::slice::from_ref(&batch))
                    .await
                {
                    tracing::error!(
                        event_id = %event_id,
                        batch_id = %batch.batch_id,
                        "failed to apply Cursor usage rollup; parking durable retry: {error:#}"
                    );
                    append_rollup_until_durable(&mut rollup_backlog, &batch).await;
                }
            },
            _ = retry_tick.tick() => {
                if let Err(error) = drain_rollup_backlog(rollup_sink.as_ref(), &rollup_backlog).await {
                    tracing::warn!("Cursor usage rollup backlog retry remains pending: {error:#}");
                }
            },
        }
    }
}

fn rollup_batch_for_event(event: &UsageEvent) -> anyhow::Result<UsageRollupBatch> {
    UsageRollupBatch::from_usage_events(
        format!("llm-access-cursor:event:{}", event.event_id),
        Some("llm-access-cursor".to_string()),
        event.created_at_ms,
        std::slice::from_ref(event),
    )
}

async fn append_journal_until_durable(journal: &JournalUsageEventSink, event: &UsageEvent) {
    loop {
        match journal.append_usage_events_strict(std::slice::from_ref(event)) {
            Ok(()) => return,
            Err(error) => {
                tracing::error!(
                    event_id = %event.event_id,
                    "failed to append Cursor usage event; retrying: {error:#}"
                );
                tokio::time::sleep(PERSIST_RETRY_DELAY).await;
            },
        }
    }
}

async fn append_rollup_until_durable(backlog: &mut UsageRollupBacklog, batch: &UsageRollupBatch) {
    loop {
        match backlog.append_batches(std::slice::from_ref(batch)) {
            Ok(()) => return,
            Err(error) => {
                tracing::error!(
                    batch_id = %batch.batch_id,
                    "failed to persist Cursor usage rollup backlog; retrying: {error:#}"
                );
                tokio::time::sleep(PERSIST_RETRY_DELAY).await;
            },
        }
    }
}

async fn drain_rollup_backlog(
    rollup_sink: &dyn UsageRollupBatchSink,
    backlog: &UsageRollupBacklog,
) -> anyhow::Result<()> {
    while let Some(claim) = backlog.claim_next()? {
        let claim_path = claim.path().display().to_string();
        let batches = match backlog.read_claim(&claim) {
            Ok(batches) => batches,
            Err(error) => {
                let bad_path = backlog.quarantine_claim(claim)?;
                tracing::error!(
                    path = %claim_path,
                    bad_path = %bad_path.display(),
                    "quarantined unreadable Cursor usage rollup backlog: {error:#}"
                );
                continue;
            },
        };
        if let Err(error) = rollup_sink.apply_usage_rollup_batches(&batches).await {
            backlog.restore_claim(claim)?;
            return Err(error).context("apply Cursor usage rollup backlog");
        }
        backlog.complete_claim(claim)?;
        tracing::info!(
            path = %claim_path,
            batch_count = batches.len(),
            "applied Cursor usage rollup backlog"
        );
    }
    Ok(())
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
        "protocol": match request.provider.as_deref() { Some("antigravity") => "antigravity-cloud-code", Some("grok_bot") => "grok-bot-inference", Some("grok") => "grok-build-responses", _ => "cursor-agent-run" },
        "session_id": request.session_id,
        "client_type": request.client_type,
        "effort": request.effort,
        "key_reasoning_effort": request.request_metadata.key_reasoning_effort,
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
    if let Some(trace) = request.request_metadata.moderation_fallback.as_ref() {
        routing_diagnostics["special_request_type"] = serde_json::Value::String(
            if trace.trigger == "moderation" {
                "moderation_fallback_provider"
            } else {
                "codex_key_fallback_provider"
            }
            .into(),
        );
        routing_diagnostics["moderation_fallback"] =
            serde_json::to_value(trace).unwrap_or(serde_json::Value::Null);
        routing_diagnostics["billing_scope"] = serde_json::Value::String("provider_cost".into());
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
        routing_diagnostics["codex_request_chain"] =
            serde_json::to_value(chain).unwrap_or_default();
    }
    Some(UsageEvent {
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
        provider_type: if request.provider.as_deref() == Some("antigravity") {
            ProviderType::Antigravity
        } else {
            ProviderType::Cursor
        },
        protocol_family: match request.endpoint {
            EndpointKind::Responses => ProtocolFamily::OpenAi,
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
        response_body: request.response_body.clone(),
        timing,
        stream: UsageStreamDetails {
            stream_completed_cleanly: Some(request.status == RequestStatus::Completed),
            downstream_disconnect: Some(request.status == RequestStatus::Abandoned),
            final_event_type: request.final_event_type.clone(),
            bytes_streamed: Some(request.streamed_bytes.min(i64::MAX as u64) as i64),
        },
        ..UsageEvent::default()
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use llm_access_core::usage::ModerationFallbackTrace;
    use llm_access_managed_protocol::{
        monitor::{CompletedRequest, EndpointKind, RequestStatus},
        provider::ManagedRequestMetadata,
    };

    use super::{event_from_completed, rollup_batch_for_event};

    #[test]
    fn antigravity_usage_and_account_rollups_keep_their_own_provider() {
        let mut request = completed_request();
        request.provider = Some("antigravity".into());
        request.account_name = Some("ag-fixture".into());
        request.mapped_model = Some("gemini-3.1-pro-high".into());
        request.usage_provenance = Some(llm_access_managed_protocol::usage::UsageProvenance {
            input_tokens: Some(200_001),
            output_tokens: Some(9),
            cache_read_tokens: Some(100_000),
            cache_write_tokens: Some(0),
            ..Default::default()
        });
        let event = event_from_completed(&request).expect("event");
        assert_eq!(event.provider_type, llm_access_core::provider::ProviderType::Antigravity);
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        assert_eq!(diagnostics["protocol"], "antigravity-cloud-code");
        let delta = llm_access_core::store::AccountModelUsageRollupDelta::from_usage_event(&event)
            .expect("delta");
        assert_eq!(delta.provider_type, "antigravity");
        assert_eq!(delta.pricing_tier, "long_context_standard");
        assert_eq!(
            (delta.input_uncached_tokens, delta.input_cached_tokens, delta.output_tokens),
            (100_001, 100_000, 9)
        );
        request
            .usage_provenance
            .as_mut()
            .expect("usage")
            .input_tokens = Some(200_000);
        let event = event_from_completed(&request).expect("event");
        assert_eq!(
            llm_access_core::store::AccountModelUsageRollupDelta::from_usage_event(&event)
                .expect("delta")
                .pricing_tier,
            "standard"
        );
    }

    #[test]
    fn bot_account_rollup_preserves_cache_write_pricing_without_changing_key_quota() {
        let mut request = completed_request();
        request.provider = Some("grok_bot".into());
        request.account_name = Some("bot-fixture".into());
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
        unrelated.provider_type = llm_access_core::provider::ProviderType::Codex;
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

        let batch = rollup_batch_for_event(&event).expect("rollup batch");
        assert_eq!(batch.batch_id, "llm-access-cursor:event:request-1");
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
            source_key_id: "codex-key".into(),
            source_provider: "codex".into(),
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
            trigger: "codex_primary_error".into(),
            invocation_id: "invocation".into(),
            source_usage_event_id: "fallback-source".into(),
            cursor_usage_event_id: "provider-usage".into(),
            review_id: String::new(),
            source_key_id: "codex-key".into(),
            source_provider: "codex".into(),
        });
        let event = event_from_completed(&request).expect("event");
        assert!(event.client_request_body_json.is_none());
        assert!(event.upstream_request_body_json.is_none());
        assert!(event.full_request_json.is_none());
        let diag: serde_json::Value =
            serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("diag"))
                .expect("json");
        assert_eq!(diag["codex_request_chain"]["request_usage_event_id"], "primary-source");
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
