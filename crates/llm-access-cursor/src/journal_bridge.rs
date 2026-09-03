//! Convert terminal Cursor/Grok protocol events into shared usage records.

use std::{sync::Arc, time::UNIX_EPOCH};

use llm_access::usage_journal::JournalUsageEventSink;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType, RouteStrategy},
    store::UsageEventSink,
    usage::{UsageEvent, UsageStreamDetails},
};
use llm_access_cursor_protocol::monitor::{CompletedRequest, EndpointKind, RequestStatus};
use tokio::sync::mpsc;

/// Drain the monitor's completion channel into the same durable journal used
/// by the main `llm-access` API process.
///
/// The channel is used instead of polling the recent-request ring so a busy
/// process cannot silently lose records between snapshots.
pub async fn pump_completed_requests(
    mut completions: mpsc::UnboundedReceiver<CompletedRequest>,
    journal: Arc<JournalUsageEventSink>,
) {
    while let Some(request) = completions.recv().await {
        let Some(event) = event_from_completed(&request) else {
            tracing::error!(
                request_id = %request.request_id,
                "dropping Cursor usage event without shared key metadata"
            );
            continue;
        };
        if let Err(error) = journal.append_usage_event(&event).await {
            tracing::error!(
                request_id = %request.request_id,
                %error,
                "failed to append Cursor usage event"
            );
        }
    }
}

fn event_from_completed(request: &CompletedRequest) -> Option<UsageEvent> {
    let key_id = request.key_id.clone()?;
    let key_name = request.key_name.clone()?;
    let input = request.input_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let cache_read = request.cache_read_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let cache_write = request.cache_write_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let cached_input = cache_read.saturating_add(cache_write);
    let output = request.output_tokens.unwrap_or(0).min(i64::MAX as u64) as i64;
    let usage_missing = request.input_tokens.is_none()
        && request.cache_read_tokens.is_none()
        && request.cache_write_tokens.is_none()
        && request.output_tokens.is_none();
    let status_code = i64::from(request.http_status.unwrap_or(match request.status {
        RequestStatus::Failed => 502,
        RequestStatus::Abandoned => 499,
        _ => 200,
    }));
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

    Some(UsageEvent {
        event_id: request.request_id.clone(),
        created_at_ms: request
            .finished_at
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
            .unwrap_or(0),
        provider_type: ProviderType::Cursor,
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
        billable_tokens: input.saturating_add(cached_input).saturating_add(output),
        usage_missing,
        credit_usage_missing: true,
        client_ip,
        ip_region: "unknown".into(),
        request_headers_json,
        routing_diagnostics_json: Some(
            serde_json::json!({
                "protocol": "cursor-agent-run",
                "session_id": request.session_id,
                "client_type": request.client_type,
                "effort": request.effort,
                "transport": request.provider,
                "stream_chunks": request.stream_chunks,
                "status": request.status.label(),
                "timing_phases_ms": request.request_metadata.phase_ms,
                "cache_read_tokens": request.cache_read_tokens,
                "cache_write_tokens": request.cache_write_tokens,
            })
            .to_string(),
        ),
        error_message: request.error.clone(),
        timing,
        stream: UsageStreamDetails {
            stream_completed_cleanly: Some(request.status == RequestStatus::Completed),
            downstream_disconnect: Some(request.status == RequestStatus::Abandoned),
            bytes_streamed: Some(request.streamed_bytes.min(i64::MAX as u64) as i64),
            ..UsageStreamDetails::default()
        },
        ..UsageEvent::default()
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use llm_access_cursor_protocol::{
        monitor::{CompletedRequest, EndpointKind, RequestStatus},
        provider::ManagedRequestMetadata,
    };

    use super::event_from_completed;

    #[test]
    fn completion_keeps_shared_route_identity() {
        let now = SystemTime::now();
        let event = event_from_completed(&CompletedRequest {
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
            cache_read_tokens: Some(6),
            cache_write_tokens: Some(2),
            output_tokens: Some(8),
            quota_failover_count: 0,
            retry: Default::default(),
            error: None,
        })
        .expect("shared key metadata");

        assert_eq!(event.key_id, "key-a");
        assert_eq!(event.account_name.as_deref(), Some("cursor-account-a"));
        assert_eq!(event.input_cached_tokens, 8);
        assert_eq!(event.billable_tokens, 28);
        assert_eq!(event.stream.bytes_streamed, Some(512));
        assert_eq!(event.client_ip, "198.51.100.20");
        assert_eq!(event.request_body_bytes, Some(128));
    }

    #[test]
    fn completion_without_authenticated_key_is_rejected() {
        let mut request = completed_request();
        request.key_id = None;
        assert!(event_from_completed(&request).is_none());
    }

    fn completed_request() -> CompletedRequest {
        let now = SystemTime::now();
        CompletedRequest {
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
            cache_read_tokens: None,
            cache_write_tokens: None,
            output_tokens: None,
            quota_failover_count: 0,
            retry: Default::default(),
            error: None,
        }
    }
}
