//! Copy completed Cursor monitor turns into the llm-access usage journal.

use std::{collections::HashSet, time::Duration};

use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    usage::UsageEvent,
};
use llm_access_cursor_protocol::monitor::{CompletedRequest, MonitorHandle, RequestStatus};

use crate::usage::CursorUsageJournal;

/// Poll the Cursor monitor and append new completions to the shared journal.
pub async fn pump_completed_requests(
    monitor: MonitorHandle,
    journal: std::sync::Arc<CursorUsageJournal>,
) {
    let mut seen = HashSet::<String>::new();
    loop {
        tokio::time::sleep(Duration::from_millis(750)).await;
        let snapshot = monitor.snapshot();
        for request in snapshot.recent {
            if !seen.insert(request.request_id.clone()) {
                continue;
            }
            journal.emit(event_from_completed(&request));
        }
        if seen.len() > 4_096 {
            seen.clear();
            for request in monitor.snapshot().recent {
                seen.insert(request.request_id);
            }
        }
    }
}

fn event_from_completed(request: &CompletedRequest) -> UsageEvent {
    let input = request.input_tokens.unwrap_or(0) as i64;
    let output = request.output_tokens.unwrap_or(0) as i64;
    let missing = request.input_tokens.is_none() && request.output_tokens.is_none();
    let status_code = i64::from(request.http_status.unwrap_or(match request.status {
        RequestStatus::Failed => 502,
        RequestStatus::Abandoned => 499,
        _ => 200,
    }));
    let endpoint = match request.endpoint {
        llm_access_cursor_protocol::monitor::EndpointKind::Messages => "/v1/messages",
        llm_access_cursor_protocol::monitor::EndpointKind::CountTokens => {
            "/v1/messages/count_tokens"
        },
    };
    UsageEvent {
        event_id: request.request_id.clone(),
        created_at_ms: request
            .finished_at
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0),
        provider_type: ProviderType::Cursor,
        protocol_family: ProtocolFamily::Anthropic,
        key_id: "cursor-http".into(),
        key_name: "cursor-http".into(),
        account_name: request
            .project
            .clone()
            .or_else(|| Some("cursor-oauth".into())),
        request_method: "POST".into(),
        request_url: endpoint.into(),
        endpoint: endpoint.into(),
        model: request.model.clone(),
        mapped_model: request.model.clone(),
        status_code,
        input_uncached_tokens: input,
        output_tokens: output,
        billable_tokens: input.saturating_add(output),
        usage_missing: missing,
        credit_usage_missing: true,
        routing_diagnostics_json: Some(
            serde_json::json!({
                "protocol": "cursor-agent-run",
                "session_id": request.session_id,
                "client_type": request.client_type,
                "effort": request.effort,
                "provider": request.provider,
                "stream_chunks": request.stream_chunks,
                "streamed_bytes": request.streamed_bytes,
                "latency_ms": request.latency.as_millis() as u64,
                "status": request.status.label(),
            })
            .to_string(),
        ),
        error_message: request.error.clone(),
        ..UsageEvent::default()
    }
}
