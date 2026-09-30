//! Codex SSE preflight buffering and downstream stream relay.

use async_stream::stream;
use axum::{
    body::{Body, Bytes},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use eventsource_stream::{Event as SseEvent, Eventsource};
use futures_util::{StreamExt, TryStreamExt};
use llm_access_codex::{
    anthropic_messages::{convert_response_event_to_anthropic_sse_chunks, AnthropicStreamMetadata},
    response::{
        apply_upstream_response_headers, convert_response_event_to_chat_chunk,
        encode_json_sse_chunk, encode_sse_event_with_model_alias, is_terminal_usage_event,
        subtract_openai_usage_in_value, SseUsageCollector,
    },
    types::{ChatStreamMetadata, GatewayResponseAdapter},
};
use serde_json::Value;

use super::{
    super::{
        codex_sse::{missing_codex_usage, record_codex_usage},
        codex_stream_error::codex_stream_failure_chunks,
        codex_upstream_error::{
            classify_codex_sse_event_failure, CodexClassifiedUpstreamError, CodexUpstreamErrorClass,
        },
        errors::{codex_surface_error_body_with_code, codex_surface_error_response_with_code},
        usage_meta::{
            capture_codex_prepared_request_json, capture_error_body, capture_error_bytes,
            capture_error_message,
        },
        CodexStreamContext, CodexStreamRecordGuard, StreamRecordState,
    },
    *,
};

/// Match prism-codex's three lifecycle events plus the deciding event. Time
/// alone must not commit an output-free response and disable account failover.
const CODEX_STREAM_PREFLIGHT_MAX_EVENTS: usize = 4;
/// Companion byte cap for [`CODEX_STREAM_PREFLIGHT_MAX_EVENTS`]: stop buffering
/// preflight events once their combined wire + encoded size reaches this, so a
/// burst of large lifecycle payloads cannot grow the preflight buffer
/// unbounded.
const CODEX_STREAM_PREFLIGHT_MAX_BYTES: usize = 512 * 1024;

fn codex_event_type(event: &SseEvent) -> Option<String> {
    if let Some(event_type) = serde_json::from_str::<Value>(&event.data)
        .ok()
        .and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_owned))
    {
        return Some(event_type);
    }
    let event_name = event.event.trim();
    if !event_name.is_empty() && event_name != "message" {
        return Some(event_name.to_string());
    }
    None
}

/// Buffer the same lifecycle prologue as prism-codex. The first output item or
/// an unknown event commits the stream; event/byte caps bound memory even if an
/// upstream repeats lifecycle frames. Cancelling the request drops this wait.
fn is_codex_retry_safe_precommit_event(event: &SseEvent) -> bool {
    matches!(
        codex_event_type(event).as_deref(),
        Some("response.created" | "response.in_progress" | "response.metadata")
    )
}

fn codex_stream_protocol_error(
    status: StatusCode,
    message: impl Into<String>,
) -> CodexClassifiedUpstreamError {
    CodexClassifiedUpstreamError {
        class: CodexUpstreamErrorClass::Stream,
        status,
        message: message.into(),
        body: Bytes::new(),
        machine_code: None,
        limit_id: None,
        limit_name: None,
        limit_window_minutes: None,
        primary_used_percent: None,
        primary_reset_at: None,
        secondary_used_percent: None,
        secondary_reset_at: None,
        retry_after: None,
    }
}

/// Adapt one upstream Codex SSE event into the client-visible byte chunks for
/// the active response protocol.
///
/// Shared by the preflight buffering loop and the main streaming loop so the
/// two paths cannot diverge in how an event is encoded. Returns an empty vec
/// for events that produce no downstream bytes (e.g. lifecycle events under the
/// chat/Anthropic adapters); `chat_metadata`/`anthropic_metadata` are threaded
/// through so streaming state stays continuous across the preflight -> stream
/// boundary.
fn adapt_codex_event_to_client_chunks(
    response_adapter: GatewayResponseAdapter,
    event: &SseEvent,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    chat_metadata: &mut ChatStreamMetadata,
    anthropic_metadata: &mut AnthropicStreamMetadata,
    pre_subtraction_tokens: u64,
) -> Vec<Bytes> {
    let mut adjusted_event = if pre_subtraction_tokens > 0 && is_terminal_usage_event(event) {
        match serde_json::from_str::<Value>(&event.data) {
            Ok(mut value) => {
                if subtract_openai_usage_in_value(&mut value, pre_subtraction_tokens) > 0 {
                    SseEvent {
                        event: event.event.clone(),
                        data: serde_json::to_string(&value).unwrap_or_else(|_| event.data.clone()),
                        id: event.id.clone(),
                        retry: event.retry,
                    }
                } else {
                    event.clone()
                }
            },
            Err(_) => event.clone(),
        }
    } else {
        event.clone()
    };
    if !prepared.account_identity_restore_map.is_empty() {
        if let Ok(mut value) = serde_json::from_str::<Value>(&adjusted_event.data) {
            llm_access_codex::request::restore_account_session_identity(
                &mut value,
                &prepared.account_identity_restore_map,
            );
            adjusted_event.data = value.to_string();
        }
    }
    let event = &adjusted_event;
    match response_adapter {
        GatewayResponseAdapter::Responses => vec![encode_sse_event_with_model_alias(
            event,
            prepared.model.as_deref(),
            prepared.client_visible_model.as_deref(),
        )],
        GatewayResponseAdapter::ChatCompletions => convert_response_event_to_chat_chunk(
            event,
            Some(&prepared.tool_name_restore_map),
            chat_metadata,
            prepared.model.as_deref(),
            prepared.client_visible_model.as_deref(),
        )
        .map(|chunk| vec![encode_json_sse_chunk(&chunk)])
        .unwrap_or_default(),
        GatewayResponseAdapter::AnthropicMessages => {
            convert_response_event_to_anthropic_sse_chunks(
                event,
                Some(&prepared.tool_name_restore_map),
                anthropic_metadata,
                prepared.model.as_deref(),
                prepared.client_visible_model.as_deref(),
            )
        },
    }
}

fn record_preflight(
    ctx: &mut CodexStreamContext,
    decision: &str,
    error: Option<&CodexClassifiedUpstreamError>,
    events: &[String],
    bytes: usize,
    started: std::time::Instant,
    reason: Option<&str>,
) {
    super::super::codex_observability::event(
        &mut ctx.usage_meta,
        serde_json::json!({
            "decision":decision, "account":ctx.route.account_name, "event_types":events,
            "observed_events":events.len(), "buffered_bytes":bytes, "wait_ms":started.elapsed().as_millis() as u64,
            "reason":reason, "status":error.map(|e|e.status.as_u16()), "error_class":error.map(|e|e.class.as_str()),
            "event_limit":CODEX_STREAM_PREFLIGHT_MAX_EVENTS,"byte_limit":CODEX_STREAM_PREFLIGHT_MAX_BYTES,
        }),
    );
}

pub(super) async fn stream_codex_upstream_response(
    response: reqwest::Response,
    status: StatusCode,
    upstream_headers: reqwest::header::HeaderMap,
    mut ctx: CodexStreamContext,
) -> CodexUpstreamOutcome {
    let response_adapter = ctx.prepared.response_adapter;
    let mut events = response
        .bytes_stream()
        .map_err(std::io::Error::other)
        .eventsource();
    let mut preflight_events = Vec::new();
    let mut preflight_bytes = 0usize;
    let preflight_started = std::time::Instant::now();
    let mut observed_events = Vec::<String>::new();
    let mut chat_metadata = ChatStreamMetadata::default();
    let mut anthropic_metadata = AnthropicStreamMetadata::default();
    let pre_subtraction_tokens = codex_usage_pre_subtraction_tokens(&ctx.usage_meta);
    loop {
        let event = match events.next().await {
            Some(Ok(event)) => event,
            Some(Err(err)) => {
                let error = codex_stream_protocol_error(
                    StatusCode::BAD_GATEWAY,
                    format!("failed to parse codex upstream SSE event: {err}"),
                );
                record_preflight(
                    &mut ctx,
                    "precommit_failure",
                    Some(&error),
                    &observed_events,
                    preflight_bytes,
                    preflight_started,
                    None,
                );
                return CodexUpstreamOutcome::Failover {
                    error,
                    ctx: Box::new(ctx),
                };
            },
            None => {
                let error = codex_stream_protocol_error(
                    StatusCode::BAD_GATEWAY,
                    "codex upstream stream closed before response.completed",
                );
                record_preflight(
                    &mut ctx,
                    "precommit_failure",
                    Some(&error),
                    &observed_events,
                    preflight_bytes,
                    preflight_started,
                    None,
                );
                return CodexUpstreamOutcome::Failover {
                    error,
                    ctx: Box::new(ctx),
                };
            },
        };
        observed_events.push(
            codex_event_type(&event)
                .unwrap_or_else(|| "unknown".into())
                .chars()
                .take(128)
                .collect(),
        );
        super::super::codex_turn_state::observe_completion(&ctx.usage_meta, &event.data);
        if let Some(error) = classify_codex_sse_event_failure(
            status,
            &upstream_headers,
            Some(event.event.as_str()),
            &event.data,
        ) {
            record_preflight(
                &mut ctx,
                "precommit_failure",
                Some(&error),
                &observed_events,
                preflight_bytes,
                preflight_started,
                None,
            );
            return CodexUpstreamOutcome::Failover {
                error,
                ctx: Box::new(ctx),
            };
        }
        let chunks = adapt_codex_event_to_client_chunks(
            response_adapter,
            &event,
            &ctx.prepared,
            &mut chat_metadata,
            &mut anthropic_metadata,
            pre_subtraction_tokens,
        );
        let retry_safe = is_codex_retry_safe_precommit_event(&event);
        preflight_bytes = preflight_bytes
            .saturating_add(event.event.len())
            .saturating_add(event.data.len())
            .saturating_add(chunks.iter().map(|chunk| chunk.len()).sum::<usize>());
        preflight_events.push(CodexPreflightEvent {
            event,
            chunks,
        });
        if !retry_safe
            || preflight_events.len() >= CODEX_STREAM_PREFLIGHT_MAX_EVENTS
            || preflight_bytes >= CODEX_STREAM_PREFLIGHT_MAX_BYTES
        {
            let reason = if !retry_safe {
                "output_or_unknown_event"
            } else if preflight_events.len() >= CODEX_STREAM_PREFLIGHT_MAX_EVENTS {
                "event_limit"
            } else {
                "byte_limit"
            };
            record_preflight(
                &mut ctx,
                "stream_committed",
                None,
                &observed_events,
                preflight_bytes,
                preflight_started,
                Some(reason),
            );
            break;
        }
    }
    let failure_headers = upstream_headers.clone();
    let body_stream = stream! {
        let CodexStreamContext {
            prepared,
            key,
            route,
            control_store,
            codex_session_rejection,
            moderation_gate,
            codex_account_cooldowns,
            codex_session_affinity,
            affinity_config,
            upstream_error_cooldown,
            codex_affinity_id,
            permits,
            usage_meta,
        } = ctx;
        let _permits = permits;
        let mut chat_metadata = chat_metadata;
        let mut anthropic_metadata = anthropic_metadata;
        let mut guard = CodexStreamRecordGuard {
            prepared,
            key,
            route,
            control_store,
            affinity_config,
            status,
            usage_meta,
            usage_collector: SseUsageCollector::default(),
            state: StreamRecordState::Pending,
            record_committed: false,
        };
        let mut affinity_recorded = false;
        for preflight in preflight_events {
            guard.usage_collector.observe_event(&preflight.event);
            if let Some(lease) = &guard.usage_meta.session_lease {
                if matches!(preflight.event.event.as_str(), "response.created" | "response.completed" | "response.incomplete" | "message" | "") {
                    if let Ok(value) = serde_json::from_str::<Value>(&preflight.event.data) { lease.remember_response(&value); }
                }
            }
            if !affinity_recorded && guard.usage_collector.completed_cleanly() {
                remember_codex_affinity(
                    codex_session_affinity.as_ref(),
                    codex_affinity_id.as_ref(),
                    &guard.route.account_name,
                    &guard.affinity_config,
                );
                affinity_recorded = true;
            }
            let chunk_count = preflight.chunks.len();
            for (index, bytes) in preflight.chunks.into_iter().enumerate() {
                guard.observe_chunk(&bytes, Some(preflight.event.event.as_str()));
                if index + 1 == chunk_count
                    && response_adapter != GatewayResponseAdapter::ChatCompletions
                    && guard.usage_collector.completed_cleanly()
                {
                    guard.mark_completed();
                }
                yield Ok::<Bytes, std::io::Error>(bytes);
            }
        }
        loop {
            let event = events.next().await;
            let Some(event) = event else {
                break;
            };
            match event {
                Ok(event) => {
                    if let Some(error) = classify_codex_sse_event_failure(
                        status,
                        &failure_headers,
                        Some(event.event.as_str()),
                        &event.data,
                    ) {
                        maybe_mark_codex_disposition_cooldown(
                            codex_account_cooldowns.as_ref(),
                            &guard.route.account_name,
                            guard.prepared.model.as_deref(),
                            &error,
                            upstream_error_cooldown,
                            &mut guard.usage_meta,
                        );
                        let effective_status =
                            codex_status_for_error_class(error.status, error.class);
                        guard.mark_upstream_failure(
                            effective_status,
                            &error.message,
                            &error.body,
                        );
                        capture_codex_error_classification(&mut guard.usage_meta, &error);
                        maybe_remember_codex_session_rejection(
                            codex_session_rejection.as_ref(),
                            guard.route.codex_strict_session_rejection_enabled,
                            codex_affinity_id.as_ref(),
                            &error,
                            &guard.route.account_name,
                            &guard.affinity_config,
                        );
                        let policy_review_id = maybe_record_codex_upstream_policy_ban(
                            &moderation_gate,
                            &guard.key,
                            &guard.prepared,
                            &guard.usage_meta,
                            &error,
                        );
                        tracing::warn!(
                            key_id = %guard.key.key_id,
                            account = %guard.route.account_name,
                            status = %effective_status.as_u16(),
                            error_class = %error.class.as_str(),
                            "codex stream upstream failure detected after downstream write started"
                        );
                        let mut surfaced_error = error.clone();
                        surfaced_error.message = codex_policy_message(
                            &surfaced_error.message,
                            policy_review_id.as_deref(),
                        );
                        let failure_chunks = codex_stream_failure_chunks(
                            response_adapter,
                            &guard.prepared.original_path,
                            effective_status,
                            &surfaced_error,
                        );
                        for bytes in failure_chunks {
                            guard.observe_chunk(&bytes, Some("error"));
                            yield Ok::<Bytes, std::io::Error>(bytes);
                        }
                        return;
                    }
                    guard.usage_collector.observe_event(&event);
                    super::super::codex_turn_state::observe_completion(&guard.usage_meta, &event.data);
                    if let Some(lease) = &guard.usage_meta.session_lease {
                        if matches!(event.event.as_str(), "response.created" | "response.completed" | "response.incomplete" | "message" | "") {
                            if let Ok(value) = serde_json::from_str::<Value>(&event.data) { lease.remember_response(&value); }
                        }
                    }
                    if !affinity_recorded && guard.usage_collector.completed_cleanly() {
                        remember_codex_affinity(
                            codex_session_affinity.as_ref(),
                            codex_affinity_id.as_ref(),
                            &guard.route.account_name,
                            &guard.affinity_config,
                        );
                        affinity_recorded = true;
                    }
                    let chunks = adapt_codex_event_to_client_chunks(
                        response_adapter,
                        &event,
                        &guard.prepared,
                        &mut chat_metadata,
                        &mut anthropic_metadata,
                        pre_subtraction_tokens,
                    );
                    let chunk_count = chunks.len();
                    for (index, bytes) in chunks.into_iter().enumerate() {
                        guard.observe_chunk(&bytes, Some(event.event.as_str()));
                        // A terminal upstream event may adapt into several chunks.
                        // Mark completion only as its last downstream chunk is yielded.
                        if index + 1 == chunk_count
                            && response_adapter != GatewayResponseAdapter::ChatCompletions
                            && guard.usage_collector.completed_cleanly()
                        {
                            guard.mark_completed();
                        }
                        yield Ok::<Bytes, std::io::Error>(bytes);
                    }
                },
                Err(err) => {
                    let error = codex_stream_protocol_error(
                        StatusCode::BAD_GATEWAY,
                        format!("failed to parse codex upstream SSE event: {err}"),
                    );
                    let effective_status =
                        codex_status_for_error_class(error.status, error.class);
                    guard.mark_upstream_failure(
                        effective_status,
                        &error.message,
                        &error.body,
                    );
                    capture_codex_error_classification(&mut guard.usage_meta, &error);
                    tracing::warn!(
                        key_id = %guard.key.key_id,
                        account = %guard.route.account_name,
                        status = %effective_status.as_u16(),
                        error_class = %error.class.as_str(),
                        error_message = %error.message,
                        "codex stream parse failure detected after downstream write started"
                    );
                    for bytes in codex_stream_failure_chunks(
                        response_adapter,
                        &guard.prepared.original_path,
                        effective_status,
                        &error,
                    ) {
                        guard.observe_chunk(&bytes, Some("error"));
                        yield Ok::<Bytes, std::io::Error>(bytes);
                    }
                    return;
                },
            }
        }
        if !guard.usage_collector.completed_cleanly() {
            let error = codex_stream_protocol_error(
                status,
                "codex upstream stream closed before response.completed",
            );
            let effective_status = codex_status_for_error_class(error.status, error.class);
            guard.mark_upstream_failure(effective_status, &error.message, &error.body);
            capture_codex_error_classification(&mut guard.usage_meta, &error);
            tracing::warn!(
                key_id = %guard.key.key_id,
                account = %guard.route.account_name,
                status = %effective_status.as_u16(),
                error_class = %error.class.as_str(),
                error_message = %error.message,
                "codex stream closed before terminal response event"
            );
            for bytes in codex_stream_failure_chunks(
                response_adapter,
                &guard.prepared.original_path,
                effective_status,
                &error,
            ) {
                guard.observe_chunk(&bytes, Some("error"));
                yield Ok::<Bytes, std::io::Error>(bytes);
            }
            return;
        }
        if response_adapter == GatewayResponseAdapter::ChatCompletions {
            let bytes = Bytes::from_static(b"data: [DONE]\n\n");
            guard.observe_chunk(&bytes, Some("done"));
            guard.mark_completed();
            yield Ok::<Bytes, std::io::Error>(bytes);
        }
        guard.finish_success().await;
    };
    // This path decodes and emits SSE even when the upstream mislabeled its
    // response. Downstream clients and automatic fallback must see that type.
    let builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-store");
    CodexUpstreamOutcome::Responded(
        apply_upstream_response_headers(builder, &upstream_headers)
            .body(Body::from_stream(body_stream))
            .unwrap_or_else(|_| {
                (StatusCode::BAD_GATEWAY, "codex upstream stream response build failed")
                    .into_response()
            }),
    )
}

pub(super) async fn record_codex_stream_preflight_failure(
    error: CodexClassifiedUpstreamError,
    ctx: CodexStreamContext,
) -> Response {
    let CodexStreamContext {
        prepared,
        key,
        route,
        control_store,
        codex_session_rejection,
        moderation_gate,
        codex_account_cooldowns: _codex_account_cooldowns,
        codex_session_affinity: _codex_session_affinity,
        affinity_config,
        upstream_error_cooldown: _upstream_error_cooldown,
        codex_affinity_id,
        permits,
        mut usage_meta,
    } = ctx;
    let _permits = permits;
    let effective_status = codex_status_for_error_class(error.status, error.class);
    usage_meta.mark_post_headers_body();
    usage_meta.mark_stream_finish();
    capture_codex_prepared_request_json(&mut usage_meta, &prepared);
    if error.body.is_empty() {
        capture_error_message(&mut usage_meta, &error.message);
        capture_error_body(
            &mut usage_meta,
            &codex_surface_error_body_with_code(
                &prepared.original_path,
                effective_status,
                &error.message,
                error.surface_error_code(),
            ),
        );
    } else {
        capture_error_bytes(&mut usage_meta, &error.body);
        capture_error_message(&mut usage_meta, &error.message);
    }
    capture_codex_error_classification(&mut usage_meta, &error);
    maybe_remember_codex_session_rejection(
        codex_session_rejection.as_ref(),
        route.codex_strict_session_rejection_enabled,
        codex_affinity_id.as_ref(),
        &error,
        &route.account_name,
        &affinity_config,
    );
    let policy_review_id = maybe_record_codex_upstream_policy_ban(
        &moderation_gate,
        &key,
        &prepared,
        &usage_meta,
        &error,
    );
    tracing::warn!(
        key_id = %key.key_id,
        account = %route.account_name,
        status = %effective_status.as_u16(),
        error_class = %error.class.as_str(),
        "codex stream preflight failure returned before downstream write"
    );
    if let Err(err) = record_codex_usage(
        control_store.as_ref(),
        &key,
        &prepared,
        effective_status,
        &route,
        missing_codex_usage(),
        &usage_meta,
    )
    .await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("failed to record codex usage: {err}"))
            .into_response();
    }
    let message = codex_policy_message(&error.message, policy_review_id.as_deref());
    codex_surface_error_response_with_code(
        &prepared.original_path,
        effective_status,
        &message,
        error.surface_error_code(),
    )
}
