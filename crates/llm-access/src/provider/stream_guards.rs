//! Kiro stream record guards and upstream stream relay.

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use async_stream::stream;
use axum::{
    body::{Body, Bytes},
    http::{header, StatusCode},
    response::Response,
};
use futures_util::{stream::BoxStream, StreamExt};
use llm_access_core::store::ProviderKiroRoute;
use llm_access_kiro::{
    anthropic::stream::{
        resolve_input_tokens_with_threshold, KiroRuntimeFailure, SseEvent, StreamContext,
    },
    cache_sim::AnchorTokenCounts,
    scheduler::KiroRequestScheduler,
    wire::{AssistantMessage, Event, RefusalDetails},
};
use tokio::sync::oneshot;

use super::{
    errors::{
        anthropic_json_error, anthropic_json_error_body,
        kiro_events_contain_content_length_exceeded, kiro_prompt_too_long_message,
        randomized_same_account_retry_delay, SameAccountRetryReason,
    },
    kiro_dispatch::{
        call_kiro_generate_for_route_with_usage, is_invalid_kiro_thinking_signature,
        prepare_kiro_policy_fallback_request, prepare_kiro_stream_response_for_route,
        KiroStreamPrepareContext,
    },
    kiro_error::{
        kiro_json_error, policy_fallback_failure_status, rebrand_kiro_for_user, KiroRouteFailure,
        KiroRouteFailureKind,
    },
    kiro_error_disposition::{
        capture_kiro_runtime_error_diagnostic, capture_kiro_runtime_failure_diagnostic,
        capture_kiro_runtime_response_diagnostics, kiro_generation_error_disposition,
        kiro_runtime_failure_message, kiro_runtime_failure_retry_delay, KiroRetryAction,
        KiroRuntimeErrorDiagnostic,
    },
    kiro_policy::{capture_kiro_refusal, mark_kiro_turn_refused, KiroTurnRefused},
    kiro_responses::BufferedTurn,
    kiro_stream_retry::{KiroStreamRetryBudget, StreamErrorRetryInput},
    kiro_timeout::{record_kiro_timeout, KiroTimeoutDiagnostic, KIRO_STREAM_IDLE_TIMEOUT_REASON},
    kiro_usage::{
        anthropic_usage_json_from_summary_with_policy, build_kiro_usage_summary,
        build_successful_kiro_usage_summary, record_kiro_usage,
    },
    usage_meta::{
        capture_client_request_body_json, capture_error_body, capture_error_bytes,
        capture_error_message, capture_upstream_request_body_json,
    },
    KiroPeekedStream, KiroPolicyFallbackPlan, KiroResponseContext, KiroStreamRecordGuard,
    KiroUsageInputs, KiroUsageRecord, KiroUsageSummary, ProviderUsageMetadata, StreamRecordState,
};

/// Keep the downstream SSE connection active while Kiro is producing control
/// frames or waiting for its first token. Comments are ignored by Anthropic
/// SSE parsers and therefore cannot be mistaken for model output.
pub(super) const KIRO_DOWNSTREAM_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
pub(super) const KIRO_DOWNSTREAM_KEEPALIVE_COMMENT: &[u8] = b": keep-alive\n\n";

fn prior_refused_switches(
    diagnostics: &mut serde_json::Map<String, serde_json::Value>,
) -> Vec<serde_json::Value> {
    let mut switches = diagnostics
        .get_mut("kiro_policy_fallback")
        .and_then(|item| item.get_mut("switches"))
        .and_then(serde_json::Value::as_array_mut)
        .map(std::mem::take)
        .unwrap_or_default();
    if let Some(previous) = switches.last_mut() {
        previous["result"] = serde_json::json!("refused");
    }
    switches
}

fn record_kiro_policy_fallback_attempt(
    meta: &mut ProviderUsageMetadata,
    fallback: &super::KiroPolicyFallbackRequest,
    refusal: &llm_access_kiro::wire::RefusalDetails,
) {
    let source_model = fallback.source_upstream_model.replace(
        |character: char| !character.is_ascii_alphanumeric() && !"._:/-".contains(character),
        "",
    );
    meta.kiro_model_fallback_header = Some(format!(
        "{};max={};cause=refusal;from={source_model}",
        fallback.switch_index, fallback.switch_limit
    ));
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut switches = prior_refused_switches(&mut diagnostics);
    switches.push(serde_json::json!({
        "index":fallback.switch_index,
        "from":source_model,
        "to":fallback.upstream_request_body.plan().conversation.model,
        "selection":fallback.selection,
        "configured_skip":fallback.configured_skip,
        "result":"retrying",
    }));
    diagnostics.insert(
        "kiro_policy_fallback".to_string(),
        serde_json::json!({
            "triggered": true,
            "source_model": fallback.source_model,
            "configured_model": fallback.configured_model,
            "target_model": fallback.model,
            "switches": switches,
            "limit":fallback.switch_limit,
            "client_tool_result_count": fallback.client_tool_result_count,
            "trigger_category": refusal.category,
            "upstream_recommended_model": refusal.recommended_model,
            "result": "retrying",
        }),
    );
    meta.routing_diagnostics_json = Some(serde_json::Value::Object(diagnostics).to_string());
}

// A selected alternate is not necessarily a send. The shared limiter can
// reject the start after the original model already returned a refusal.
async fn call_policy_alternate(
    route: &ProviderKiroRoute,
    store: &dyn llm_access_core::store::ProviderRouteStore,
    limiter: &super::RpmLimiter,
    url: String,
    body: &llm_access_kiro::canonical::Compiled,
    meta: &mut ProviderUsageMetadata,
) -> Result<reqwest::Response, KiroRouteFailure> {
    let before = meta.protocol_trace.started_count();
    let result =
        call_kiro_generate_for_route_with_usage(route, store, limiter, url, body, meta).await;
    let sent = meta.protocol_trace.started_count() > before;
    if sent {
        meta.record_same_account_retry(SameAccountRetryReason::PolicyModelFallback, Duration::ZERO);
    }
    let local_rpm = match &result {
        Err(failure) => match failure.kind {
            KiroRouteFailureKind::LocalRpmLimited(rejection) => {
                meta.capture_error_class("account_rpm_limit_exceeded");
                Some(rejection)
            },
            _ => None,
        },
        Ok(_) => None,
    };
    if let Some(mut diagnostics) = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
    {
        if let Some(last) = diagnostics
            .pointer_mut("/kiro_policy_fallback/switches")
            .and_then(serde_json::Value::as_array_mut)
            .and_then(|steps| steps.last_mut())
            .filter(|step| step.is_object())
        {
            last["sent_upstream"] = serde_json::json!(sent);
            if sent {
                last["first_protocol_attempt"] = serde_json::json!(before.saturating_add(1));
            }
            if let Some(rpm) = local_rpm {
                last["local_rpm"] = serde_json::json!({
                    "limit":rpm.limit,
                    "observed":rpm.observed,
                    "retry_after_ms":rpm.retry_after.as_millis().min(u128::from(u64::MAX)) as u64,
                });
            }
            meta.routing_diagnostics_json = Some(diagnostics.to_string());
        }
    }
    result
}

fn finish_kiro_policy_fallback_diagnostics(
    meta: &mut ProviderUsageMetadata,
    result: &str,
    failure_status: Option<StatusCode>,
) {
    let Some(mut diagnostics) = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
    else {
        return;
    };
    let Some(fallback) = diagnostics
        .get_mut("kiro_policy_fallback")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return;
    };
    if let Some(last) = fallback
        .get_mut("switches")
        .and_then(serde_json::Value::as_array_mut)
        .and_then(|steps| steps.last_mut())
    {
        last["result"] = serde_json::json!(result);
    }
    fallback.insert("result".to_string(), serde_json::json!(result));
    if let Some(status) = failure_status {
        fallback.insert("failure_status".to_string(), serde_json::json!(status.as_u16()));
    }
    meta.routing_diagnostics_json = Some(serde_json::Value::Object(diagnostics).to_string());
}

fn record_kiro_policy_fallback_prepare_failure(
    meta: &mut ProviderUsageMetadata,
    plan: &KiroPolicyFallbackPlan,
    refusal: &llm_access_kiro::wire::RefusalDetails,
    message: &str,
) {
    let budget_failure = message.starts_with("Prompt is too long:");
    meta.capture_error_class(if budget_failure {
        "kiro_context_compaction_cannot_fit"
    } else {
        "kiro_policy_fallback_prepare_failed"
    });
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let switches = prior_refused_switches(&mut diagnostics);
    diagnostics.insert(
        "kiro_policy_fallback".to_string(),
        serde_json::json!({
            "triggered": true,
            "source_model": plan.source_model,
            "switches": switches,
            "configured_model": plan.configured_model,
            "trigger_category": refusal.category,
            "upstream_recommended_model": refusal.recommended_model,
            "result": "failed",
            "failure_stage": "prepare",
            "failure_status": if budget_failure { StatusCode::PAYLOAD_TOO_LARGE.as_u16() } else { StatusCode::BAD_GATEWAY.as_u16() },
            "failure_message": rebrand_kiro_for_user(message),
        }),
    );
    meta.routing_diagnostics_json = Some(serde_json::Value::Object(diagnostics).to_string());
}

fn kiro_sse_error(error_type: &str, message: &str) -> SseEvent {
    let message = rebrand_kiro_for_user(message);
    SseEvent::new(
        "error",
        serde_json::json!({
            "type": "error",
            "error": {"type": error_type, "message": message},
        }),
    )
}

fn kiro_retryable_stream_timeout_sse_error(message: &str, received_output_tokens: i32) -> SseEvent {
    let message = rebrand_kiro_for_user(message);
    SseEvent::new(
        "error",
        serde_json::json!({
            "type": "error",
            "error": {
                "type": "api_error",
                "code": "stream_token_idle_timeout",
                "message": message,
                "retryable": true,
                "retry_scope": "whole_request",
                "retry_target": "different_account",
                "retry_class": "stream_timeout",
                "received_output_tokens": received_output_tokens,
            },
        }),
    )
}

fn kiro_retryable_runtime_failure_sse_error(
    message: &str,
    failure: &KiroRuntimeFailure,
    received_output_tokens: i32,
) -> SseEvent {
    let message = rebrand_kiro_for_user(message);
    let code = failure
        .downstream_retry_code()
        .expect("structured retryable failures have a downstream code");
    SseEvent::new(
        "error",
        serde_json::json!({
            "type": "error",
            "error": {
                "type": "api_error",
                "code": code,
                "message": message,
                "retryable": true,
                "retry_scope": "whole_request",
                "retry_target": "different_account",
                "retry_class": failure.class.as_str(),
                "received_output_tokens": received_output_tokens,
            },
        }),
    )
}

/// A route loop can switch accounts before returning an HTTP response. Once a
/// response handler owns the stream (for example, during a policy fallback),
/// preserve the same classification by cooling the failed identity and asking
/// the downstream caller to replay the whole request.
fn capture_deferred_kiro_runtime_failover<'a>(
    failure: &'a KiroRouteFailure,
    route: &ProviderKiroRoute,
    scheduler: &KiroRequestScheduler,
    usage_meta: &mut ProviderUsageMetadata,
    model: &str,
) -> Option<&'a KiroRuntimeFailure> {
    let KiroRouteFailureKind::RetryNextWithCooldown {
        cooldown,
    } = failure.kind
    else {
        return None;
    };
    let runtime_failure = failure.runtime_failure.as_ref()?;
    let message = kiro_runtime_failure_message(&runtime_failure.code, &runtime_failure.message);
    scheduler.mark_account_cooldown(&route.routing_identity, cooldown, message);
    let attempt = usize::try_from(usage_meta.retry.same_account_retry_count)
        .unwrap_or(usize::MAX)
        .saturating_add(1);
    capture_kiro_runtime_failure_diagnostic(
        usage_meta,
        attempt,
        model,
        runtime_failure,
        false,
        KiroRetryAction::DownstreamWholeRequest,
        kiro_generation_error_disposition(runtime_failure, route.rate_limit_cooldown_seconds),
    );
    Some(runtime_failure)
}

fn try_kiro_runtime_failure_retry(
    budget: &mut KiroStreamRetryBudget,
    failure: &KiroRuntimeFailure,
    input: StreamErrorRetryInput,
    rate_limit_cooldown_seconds: u64,
) -> Option<Duration> {
    let disposition = kiro_generation_error_disposition(failure, rate_limit_cooldown_seconds);
    if !disposition.permits_same_account_retry() {
        return None;
    }
    let delay = kiro_runtime_failure_retry_delay(failure)?;
    budget
        .try_stream_error_retry(StreamErrorRetryInput {
            retryable_error: disposition.retryable(),
            ..input
        })
        .then_some(delay)
}

impl KiroStreamRecordGuard {
    fn emit_event(&mut self, mut event: SseEvent) -> KiroTurnFrame {
        if self.recorded.is_some() && event.event == "error" {
            event.data["status"] = self.status.as_u16().into();
        }
        let bytes = Bytes::from(event.to_sse_string());
        self.observe_chunk(&bytes, Some(&event.event));
        KiroTurnFrame::Event(event, bytes)
    }

    pub(super) fn observe_chunk(&mut self, bytes: &Bytes, event_type: Option<&str>) {
        self.usage_meta
            .observe_stream_write(bytes.len(), event_type);
        if event_type == Some("error") {
            self.mark_internal_failure();
        }
    }

    pub(super) fn observe_keepalive(&mut self, bytes: &Bytes) {
        self.usage_meta.observe_keepalive_write(bytes.len());
    }

    pub(super) fn mark_internal_failure(&mut self) {
        self.state = StreamRecordState::InternalFailure;
        self.usage_meta.mark_stream_internal_incomplete();
    }

    fn current_usage_summary(&self) -> KiroUsageSummary {
        let (_resolved_input_tokens, output_tokens) = self.stream_ctx.final_usage();
        let (credit_usage, credit_usage_missing) = self.stream_ctx.final_credit_usage();
        build_kiro_usage_summary(
            &self.model,
            KiroUsageInputs {
                request_input_tokens: self.stream_ctx.request_input_tokens(),
                context_input_tokens: self.stream_ctx.context_input_tokens(),
                context_usage_min_request_tokens: self.route.context_usage_min_request_tokens,
                output_tokens,
                credit_usage,
                credit_usage_missing,
                cache_estimation_enabled: self.route.cache_estimation_enabled,
                upstream_token_usage: self.stream_ctx.upstream_token_usage(),
            },
            &self.cache_ctx,
        )
    }

    fn mark_completed(&mut self) {
        if self.state == StreamRecordState::Pending {
            self.state = StreamRecordState::Completed;
            self.usage_meta.mark_stream_completed_cleanly();
        }
    }

    pub(super) async fn finish_success(mut self, usage: KiroUsageSummary) {
        self.mark_completed();
        let _ = self.commit_record(usage).await;
    }

    pub(super) async fn finish_failure(mut self, usage: KiroUsageSummary) {
        self.usage_meta.mark_stream_finish();
        let _ = self.commit_record(usage).await;
    }

    fn commit_record(&mut self, usage: KiroUsageSummary) -> tokio::task::JoinHandle<()> {
        self.record_committed = true;
        capture_kiro_runtime_response_diagnostics(&mut self.usage_meta, &self.stream_ctx);
        let control_store = self.control_store.clone();
        let key = self.key.clone();
        let route = self.route.clone();
        let endpoint = self.endpoint.clone();
        let model = self.model.clone();
        let status = self.status;
        let cache_ctx = self.cache_ctx.clone();
        let meta = self.usage_meta.clone();
        let recorded = self.recorded.take();
        tokio::spawn(async move {
            if let Err(err) = record_kiro_usage(KiroUsageRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: &route,
                endpoint: &endpoint,
                model: &model,
                status,
                usage,
                cache_ctx: &cache_ctx,
                meta: &meta,
            })
            .await
            {
                tracing::warn!(
                    key_id = %key.key_id,
                    account = %route.account_name,
                    error = %err,
                    "failed to record kiro stream usage"
                );
            }
            if let Some(recorded) = recorded {
                let _ = recorded.send(());
            }
        })
    }
}
impl Drop for KiroStreamRecordGuard {
    fn drop(&mut self) {
        if self.record_committed {
            return;
        }
        match self.state {
            StreamRecordState::Completed => {},
            StreamRecordState::Pending => {
                self.usage_meta.mark_downstream_disconnect();
                if self.status.is_success() {
                    self.status = StatusCode::from_u16(499).expect("valid disconnect status");
                    self.usage_meta
                        .capture_error_class("downstream_disconnected");
                    capture_error_message(
                        &mut self.usage_meta,
                        "Downstream disconnected before the response stream completed",
                    );
                }
            },
            StreamRecordState::InternalFailure => {
                self.usage_meta.mark_stream_internal_incomplete();
                if self.status.is_success() {
                    self.status = StatusCode::BAD_GATEWAY;
                    self.usage_meta.capture_error_class("stream_incomplete");
                    capture_error_message(
                        &mut self.usage_meta,
                        "Response stream ended before completion",
                    );
                }
            },
        }
        self.commit_record(self.current_usage_summary());
    }
}

enum KiroInitialStreamOutcome {
    Refusal(RefusalDetails),
    Failure(String),
}

// Inspection must never consume the prefix. A refusal without a policy
// fallback still needs to reach normal stream handling, including metering.
fn kiro_initial_stream_outcome(events: &[Event]) -> Option<KiroInitialStreamOutcome> {
    let refusal = events.iter().find_map(|event| match event {
        Event::Metadata(metadata) => metadata.refusal(),
        _ => None,
    });
    if let Some(refusal) = refusal {
        return Some(KiroInitialStreamOutcome::Refusal(refusal));
    }
    let failure = events
        .iter()
        .filter(|event| matches!(event, Event::Error { .. } | Event::Exception { .. }))
        .find_map(KiroRuntimeFailure::from_event)
        .map(|failure| kiro_runtime_failure_message(&failure.code, &failure.message));
    failure
        .filter(|message| !is_invalid_kiro_thinking_signature(message))
        .map(KiroInitialStreamOutcome::Failure)
}

async fn record_kiro_pre_response_stream_failure(
    ctx: &mut KiroResponseContext,
    status: StatusCode,
) {
    ctx.usage_meta.mark_stream_finish();
    let inputs = KiroUsageInputs {
        request_input_tokens: ctx.request_input_tokens,
        context_input_tokens: None,
        context_usage_min_request_tokens: ctx.route.context_usage_min_request_tokens,
        output_tokens: 0,
        credit_usage: None,
        credit_usage_missing: true,
        cache_estimation_enabled: false,
        upstream_token_usage: None,
    };
    let usage = build_kiro_usage_summary(&ctx.model, inputs, &ctx.cache_ctx);
    if let Err(err) = record_kiro_usage(KiroUsageRecord {
        control_store: ctx.control_store.as_ref(),
        key: &ctx.key,
        route: &ctx.route,
        endpoint: &ctx.public_path,
        model: &ctx.model,
        status,
        usage,
        cache_ctx: &ctx.cache_ctx,
        meta: &ctx.usage_meta,
    })
    .await
    {
        tracing::error!(
            status = status.as_u16(),
            error = %err,
            "failed to record Kiro stream failure before response headers"
        );
    }
}

pub(super) enum KiroTurnFrame {
    KeepAlive(Bytes),
    Event(SseEvent, Bytes),
    Completed { context: Box<KiroResponseContext>, assistant: Vec<AssistantMessage> },
}

// Hosted turns handle completed tool calls after review. The native translator
// still assembles their arguments and retains their order for the coordinator.
fn deferred_tool_event(event: &SseEvent, tool_blocks: &mut HashSet<i64>) -> bool {
    let Some(index) = event.data["index"].as_i64() else {
        return false;
    };
    if event.event == "content_block_start" {
        let block = &event.data["content_block"];
        if block["type"] == "tool_use" {
            tool_blocks.insert(index);
        } else {
            tool_blocks.remove(&index);
        }
    }
    tool_blocks.contains(&index)
}

pub async fn stream_kiro_upstream_response(
    response: KiroPeekedStream,
    ctx: KiroResponseContext,
) -> Response {
    let (status, frames) = match stream_kiro_turn(response, ctx, None).await {
        Ok(turn) => turn,
        Err(response) => return response,
    };
    let body = frames.filter_map(|frame| async {
        match frame {
            Ok(KiroTurnFrame::KeepAlive(bytes) | KiroTurnFrame::Event(_, bytes)) => Some(Ok(bytes)),
            Ok(KiroTurnFrame::Completed {
                ..
            }) => None,
            Err(error) => Some(Err(error)),
        }
    });
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| {
            kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "failed to build stream response",
            )
        })
}

pub(super) async fn stream_kiro_turn(
    mut response: KiroPeekedStream,
    mut ctx: KiroResponseContext,
    recorded: Option<oneshot::Sender<()>>,
) -> Result<(StatusCode, BoxStream<'static, Result<KiroTurnFrame, std::io::Error>>), Response> {
    let mut initial_policy_fallback_attempted = false;
    loop {
        let outcome = kiro_initial_stream_outcome(&response.prefetched);
        let Some(outcome) = outcome else {
            break;
        };
        let refusal = match outcome {
            KiroInitialStreamOutcome::Refusal(details) => details,
            KiroInitialStreamOutcome::Failure(message) => {
                let status = StatusCode::BAD_GATEWAY;
                if initial_policy_fallback_attempted {
                    finish_kiro_policy_fallback_diagnostics(
                        &mut ctx.usage_meta,
                        "failed",
                        Some(status),
                    );
                }
                capture_client_request_body_json(&mut ctx.usage_meta, &ctx.client_request_body);
                capture_upstream_request_body_json(&mut ctx.usage_meta, &ctx.upstream_request_body);
                capture_error_message(&mut ctx.usage_meta, &message);
                capture_error_body(
                    &mut ctx.usage_meta,
                    &anthropic_json_error_body("api_error", &message),
                );
                record_kiro_pre_response_stream_failure(&mut ctx, status).await;
                return Err(kiro_json_error(status, "api_error", &message));
            },
        };

        // The prelude can be dropped without its response ever being polled.
        // Publish the hold before handing the stream to the relay.
        if ctx.kiro_request_scheduler.refusals.enabled {
            for event in &response.prefetched {
                if let Event::Metadata(metadata) = event {
                    super::kiro_policy::protection::observe(
                        &ctx.kiro_request_scheduler.refusals,
                        &mut ctx.usage_meta,
                        &ctx.route,
                        &ctx.model,
                        metadata,
                        false,
                        Some(&ctx.client_request_body),
                    )
                    .await;
                }
            }
        }
        if let Some(plan) = ctx.policy_fallback.as_mut().filter(|_| {
            !response
                .prefetched
                .iter()
                .any(|event| matches!(event, Event::ToolUse(_)))
        }) {
            for event in &response.prefetched {
                if let Event::Metadata(metadata) = event {
                    capture_kiro_refusal(&mut ctx.usage_meta, metadata, &ctx.model, false);
                }
            }
            let fallback = match prepare_kiro_policy_fallback_request(
                plan,
                &refusal,
                &ctx.route,
                ctx.route_store.as_ref(),
                ctx.rpm_limiter.as_ref(),
                ctx.kiro_cache_simulator.as_ref(),
                &mut ctx.usage_meta,
            )
            .await
            {
                Ok(fallback) => fallback,
                Err(message) => {
                    let status = if message.starts_with("Prompt is too long:") {
                        StatusCode::PAYLOAD_TOO_LARGE
                    } else {
                        StatusCode::BAD_GATEWAY
                    };
                    let error_type = if status == StatusCode::PAYLOAD_TOO_LARGE {
                        "invalid_request_error"
                    } else {
                        "api_error"
                    };
                    record_kiro_policy_fallback_prepare_failure(
                        &mut ctx.usage_meta,
                        plan,
                        &refusal,
                        &message,
                    );
                    capture_client_request_body_json(&mut ctx.usage_meta, &ctx.client_request_body);
                    capture_upstream_request_body_json(
                        &mut ctx.usage_meta,
                        &ctx.upstream_request_body,
                    );
                    capture_error_message(&mut ctx.usage_meta, &message);
                    capture_error_body(
                        &mut ctx.usage_meta,
                        &anthropic_json_error_body(error_type, &message),
                    );
                    record_kiro_pre_response_stream_failure(&mut ctx, status).await;
                    return Err(kiro_json_error(status, error_type, &message));
                },
            };
            if let Some(fallback) = fallback {
                record_kiro_policy_fallback_attempt(&mut ctx.usage_meta, &fallback, &refusal);
                if ctx.route.full_request_logging_enabled {
                    capture_upstream_request_body_json(
                        &mut ctx.usage_meta,
                        &fallback.upstream_request_body,
                    );
                }
                let fallback_response = match call_policy_alternate(
                    &ctx.route,
                    ctx.route_store.as_ref(),
                    ctx.rpm_limiter.as_ref(),
                    ctx.upstream_url.clone(),
                    &fallback.upstream_request_body,
                    &mut ctx.usage_meta,
                )
                .await
                {
                    Ok(response) => response,
                    Err(failure) => {
                        let status = policy_fallback_failure_status(&failure);
                        let message = "AWS Bedrock Runtime policy fallback request failed";
                        ctx.model = fallback.model;
                        ctx.request_input_tokens = fallback
                            .compacted_input_tokens
                            .unwrap_or(ctx.request_input_tokens);
                        ctx.cache_ctx = fallback.cache_ctx;
                        ctx.upstream_request_body = fallback.upstream_request_body;
                        let classified_retry = capture_deferred_kiro_runtime_failover(
                            &failure,
                            &ctx.route,
                            &ctx.kiro_request_scheduler,
                            &mut ctx.usage_meta,
                            &ctx.model,
                        )
                        .is_some();
                        finish_kiro_policy_fallback_diagnostics(
                            &mut ctx.usage_meta,
                            "failed",
                            Some(status),
                        );
                        capture_error_message(&mut ctx.usage_meta, message);
                        capture_error_bytes(&mut ctx.usage_meta, &failure.body);
                        record_kiro_pre_response_stream_failure(&mut ctx, status).await;
                        return Err(if classified_retry {
                            failure.into_response()
                        } else {
                            failure.into_public_response(status, message)
                        });
                    },
                };
                let fallback_stream = match prepare_kiro_stream_response_for_route(
                    fallback_response,
                    &ctx.route,
                    KiroStreamPrepareContext {
                        route_store: ctx.route_store.as_ref(),
                        rpm_limiter: ctx.rpm_limiter.as_ref(),
                        upstream_url: &ctx.upstream_url,
                        request_body: &fallback.upstream_request_body,
                        usage_meta: &mut ctx.usage_meta,
                        model: &fallback.model,
                        request_input_tokens: fallback
                            .compacted_input_tokens
                            .unwrap_or(ctx.request_input_tokens),
                        empty_response_retry_enabled: fallback.empty_response_retry_enabled,
                        stream_error_retry_enabled: fallback.stream_error_retry_enabled,
                    },
                )
                .await
                {
                    Ok(response) => response,
                    Err(failure) => {
                        let status = policy_fallback_failure_status(&failure);
                        let message =
                            "AWS Bedrock Runtime policy fallback returned no usable stream";
                        ctx.model = fallback.model;
                        ctx.request_input_tokens = fallback
                            .compacted_input_tokens
                            .unwrap_or(ctx.request_input_tokens);
                        ctx.cache_ctx = fallback.cache_ctx;
                        ctx.upstream_request_body = fallback.upstream_request_body;
                        let classified_retry = capture_deferred_kiro_runtime_failover(
                            &failure,
                            &ctx.route,
                            &ctx.kiro_request_scheduler,
                            &mut ctx.usage_meta,
                            &ctx.model,
                        )
                        .is_some();
                        finish_kiro_policy_fallback_diagnostics(
                            &mut ctx.usage_meta,
                            "failed",
                            Some(status),
                        );
                        capture_error_message(&mut ctx.usage_meta, message);
                        capture_error_bytes(&mut ctx.usage_meta, &failure.body);
                        record_kiro_pre_response_stream_failure(&mut ctx, status).await;
                        return Err(if classified_retry {
                            failure.into_response()
                        } else {
                            failure.into_public_response(status, message)
                        });
                    },
                };
                ctx.model = fallback.model;
                ctx.upstream_request_body = fallback.upstream_request_body;
                ctx.request_input_tokens = fallback
                    .compacted_input_tokens
                    .unwrap_or(ctx.request_input_tokens);
                ctx.cache_ctx = fallback.cache_ctx;
                ctx.thinking_enabled = fallback.thinking_enabled;
                ctx.hidden_thinking_enabled = fallback.hidden_thinking_enabled;
                ctx.tool_name_map = fallback.tool_name_map;
                ctx.structured_output_tool_name = fallback.structured_output_tool_name;
                ctx.empty_response_retry_enabled = fallback.empty_response_retry_enabled;
                ctx.truncated_response_retry_enabled = fallback.truncated_response_retry_enabled;
                ctx.stream_error_retry_enabled = fallback.stream_error_retry_enabled;
                initial_policy_fallback_attempted = true;
                response = fallback_stream;
                continue;
            }
        }

        // The native relay owns the Anthropic terminal frames and the same
        // refusal handling also applies when the signal arrives after output.
        break;
    }

    let recovery_features = super::kiro_capabilities::resolve_kiro_runtime_features(
        &ctx.route,
        ctx.route_store.as_ref(),
    )
    .await;
    let hosted = recorded.is_some();
    if hosted {
        // Review usage belongs to the model turn that incurred it.
        ctx.usage_meta.kiro_safeguard_usage.clear();
        ctx.usage_meta.kiro_safeguard_synthetic_usage = None;
    }
    let status = response.status;
    let KiroResponseContext {
        decision_pool,
        key,
        route,
        public_path,
        model,
        response_model,
        request_input_tokens,
        thinking_enabled,
        hidden_thinking_enabled,
        tool_name_map,
        structured_output_tool_name,
        empty_response_retry_enabled,
        truncated_response_retry_enabled,
        stream_error_retry_enabled,
        refusal_attempt,
        client_request_body,
        route_store,
        rpm_limiter,
        upstream_url,
        upstream_request_body,
        cache_ctx,
        policy_fallback,
        control_store,
        kiro_cache_simulator,
        usage_meta,
        affinity_update,
        kiro_request_scheduler,
        _key_permit,
        _account_permit,
    } = ctx;
    let stream_model = model.clone();
    let context_usage_min_request_tokens = route.context_usage_min_request_tokens;
    let system_prompt_token_offset = cache_ctx.system_prompt_token_offset;
    let hosted_tool_names =
        hosted.then(|| (tool_name_map.clone(), structured_output_tool_name.clone()));
    let guard = KiroStreamRecordGuard {
        control_store,
        key,
        route,
        endpoint: public_path,
        model,
        status,
        cache_ctx,
        usage_meta,
        stream_ctx: StreamContext::new_with_thinking_visibility(
            &stream_model,
            request_input_tokens,
            thinking_enabled,
            hidden_thinking_enabled,
            tool_name_map,
            structured_output_tool_name,
        )
        .with_native_tools(&upstream_request_body.plan().conversation.tool_bridge)
        .with_context_usage_min_request_tokens(context_usage_min_request_tokens)
        .with_system_prompt_token_offset(system_prompt_token_offset),
        state: StreamRecordState::Pending,
        record_committed: false,
        recorded,
    };
    // The relay can discard the body before polling its first native frame.
    // Install usage ownership now so that path records the upstream account.
    let body_stream = stream! {
        let mut guard = guard;
        let mut initial_events_sent = false;
        let mut deferred_tool_blocks = HashSet::new();
        let mut hosted_tool_names = hosted_tool_names;
        let mut thinking_enabled = thinking_enabled;
        let mut hidden_thinking_enabled = hidden_thinking_enabled;
        // Native recovery happens below the outer fallback relay. It must obey
        // the same output boundary or it can duplicate already forwarded text.
        let mut output_committed = false;
        let mut refused = false;
        let mut upstream_response = Some(response);
        let mut retry_request_body = upstream_request_body.clone();
        let mut retry_budget = KiroStreamRetryBudget::default();
        let mut invalid_signature_retried = false;
        let mut policy_fallback = policy_fallback;
        let mut policy_fallback_attempted = initial_policy_fallback_attempted;
        let mut empty_response_retry_enabled = empty_response_retry_enabled;
        let mut truncated_response_retry_enabled = truncated_response_retry_enabled;
        let mut stream_error_retry_enabled = stream_error_retry_enabled;
        let mut model_attempt_base = 0usize;
        let keepalive_comment = Bytes::from_static(KIRO_DOWNSTREAM_KEEPALIVE_COMMENT);
        'attempts: for attempt in 0..6usize {
            let content_chars_before = guard.stream_ctx.upstream_assistant_content_chars();
            let tool_use_count_before = guard.stream_ctx.upstream_tool_use_count();
            let reasoning_event_count_before = guard.stream_ctx.upstream_reasoning_event_count();
            let received_tokens_before = guard.stream_ctx.received_output_tokens();
            let mut progress = super::kiro_stream_retry::StreamProgress::default();
            let mut stream_read_failure = None::<String>;
            let mut stream_token_idle_timeout = false;
            let response = upstream_response
                .take()
                .expect("Kiro stream attempt must have a response");
            let mut first_kiro_frame_marked = !response.prefetched.is_empty();
            let mut body_stream = futures_util::stream::once(async move {
                Ok(response.prefetched)
            })
            .chain(response.remaining)
            .boxed();
            let watchdog_enabled = guard.route.stream_idle_timeout_ms > 0;
            let idle_timeout = Duration::from_millis(guard.route.stream_idle_timeout_ms);
            let warn_ms = super::kiro_timeout::watchdog_warn_ms();
            let warn_duration = Duration::from_millis(warn_ms);
            let mut stall_warned = false;
            // Count only time spent waiting on the upstream body. Time spent
            // yielding already translated SSE to a slow downstream consumer
            // is backpressure, not evidence that Kiro stopped producing
            // events. Every decoded event resets the budget, matching Kiro IDE.
            let mut idle_wait_remaining = response.idle_wait_remaining.min(idle_timeout);
            let keepalive_timer = tokio::time::sleep(KIRO_DOWNSTREAM_KEEPALIVE_INTERVAL);
            tokio::pin!(keepalive_timer);

            // Send one comment as soon as the response body starts. This is
            // especially important when the upstream prelude timed out
            // before producing a complete frame.
            guard.observe_keepalive(&keepalive_comment);
            yield Ok(KiroTurnFrame::KeepAlive(keepalive_comment.clone()));
            'read_attempt: loop {
                let wait_started = Instant::now();
                // Scope the idle timer to the upstream read itself. Keeping a
                // timer alive while yielding downstream bytes would mistake
                // client backpressure for an upstream token stall.
                let idle_timer = tokio::time::sleep(idle_wait_remaining);
                tokio::pin!(idle_timer);
                let warning_remaining = idle_wait_remaining.saturating_sub(idle_timeout.saturating_sub(warn_duration));
                let chunk = tokio::select! {
                    chunk_result = body_stream.next() => {
                        idle_wait_remaining =
                            idle_wait_remaining.saturating_sub(wait_started.elapsed());
                        match chunk_result {
                            Some(Ok(chunk)) => chunk,
                            Some(Err(err)) if !err.is::<reqwest::Error>() => {
                                // Invalid frames must never enter transport retries or
                                // stall recovery, even after a complete tool call.
                                guard.mark_internal_failure();
                                yield Err(std::io::Error::other(format!("failed to decode Kiro event: {err}")));
                                return;
                            },
                            Some(Err(err)) => {
                                stream_read_failure = Some(format!(
                                    "failed to read Kiro Runtime stream: {err}"
                                ));
                                break 'read_attempt;
                            },
                            None => break 'read_attempt,
                        }
                    }
                    _ = &mut idle_timer, if watchdog_enabled => {
                        stream_token_idle_timeout = true;
                        break 'read_attempt;
                    }
                    _ = tokio::time::sleep(warning_remaining), if watchdog_enabled && warn_ms > 0 && warn_duration < idle_timeout && !stall_warned => {
                        idle_wait_remaining = idle_wait_remaining.saturating_sub(wait_started.elapsed());
                        stall_warned = true;
                        super::kiro_timeout::record_stream_stall(&mut guard.usage_meta, warn_ms, attempt + 1 - model_attempt_base, guard.stream_ctx.received_output_tokens());
                        continue 'read_attempt;
                    }
                    _ = &mut keepalive_timer => {
                        idle_wait_remaining =
                            idle_wait_remaining.saturating_sub(wait_started.elapsed());
                        if watchdog_enabled && idle_wait_remaining.is_zero() {
                            stream_token_idle_timeout = true;
                            break 'read_attempt;
                        }
                        guard.observe_keepalive(&keepalive_comment);
                        yield Ok(KiroTurnFrame::KeepAlive(keepalive_comment.clone()));
                        keepalive_timer.as_mut().reset(
                            tokio::time::Instant::now() + KIRO_DOWNSTREAM_KEEPALIVE_INTERVAL,
                        );
                        continue 'read_attempt;
                    }
                };
                guard.stream_ctx.begin_kiro_batch(retry_request_body.plan().protocol, &chunk);
                let mut batch = chunk.into_iter();
                while let Some(event) = batch.next() {
                    if !first_kiro_frame_marked {
                        guard.usage_meta.mark_first_kiro_frame();
                        first_kiro_frame_marked = true;
                    }
                    progress.observe(&event);
                    guard.usage_meta.observe_kiro_content(&event);
                    if !initial_events_sent
                        && matches!(
                            event,
                            Event::AssistantResponse(_)
                                | Event::ReasoningContent(_)
                                | Event::ToolUse(_)
                        )
                    {
                        for mut initial_event in guard.stream_ctx.generate_initial_events() {
                            super::response_model::restore_value(&mut initial_event.data, &response_model);
                            yield Ok(guard.emit_event(initial_event));
                        }
                        initial_events_sent = true;
                    }
                    idle_wait_remaining = idle_timeout;
                    stall_warned = false;
                    if let Event::Metadata(metadata) = &event {
                        capture_kiro_refusal(&mut guard.usage_meta, metadata, &guard.model, output_committed);
                        super::kiro_policy::protection::observe(&kiro_request_scheduler.refusals,
                            &mut guard.usage_meta,&guard.route,&guard.model,metadata,output_committed,Some(&client_request_body)).await;
                    }
                    let translated = guard.stream_ctx.process_kiro_event(&event);
                    if guard.stream_ctx.upstream_failure().is_some() {
                        guard.stream_ctx.settle_client_tool_failure(batch.as_slice());
                        break 'read_attempt;
                    }
                    if let Some(refusal) = guard.stream_ctx.refusal_details().cloned() {
                        if !initial_events_sent && !output_committed {
                            if let Some(plan) = policy_fallback.as_mut() {
                                let fallback = match prepare_kiro_policy_fallback_request(
                                    plan,
                                    &refusal,
                                    &guard.route,
                                    route_store.as_ref(),
                                    rpm_limiter.as_ref(),
                                    kiro_cache_simulator.as_ref(),
                                        &mut guard.usage_meta,
                                )
                                .await
                                {
                                    Ok(fallback) => fallback,
                                    Err(message) => {
                                            let status = if message.starts_with("Prompt is too long:") { StatusCode::PAYLOAD_TOO_LARGE } else { StatusCode::BAD_GATEWAY };
    let error_type = if status == StatusCode::PAYLOAD_TOO_LARGE { "invalid_request_error" } else { "api_error" };
                                        record_kiro_policy_fallback_prepare_failure(
                                            &mut guard.usage_meta,
                                            plan,
                                            &refusal,
                                            &message,
                                        );
                                        guard.status = status;
                                        capture_client_request_body_json(
                                            &mut guard.usage_meta,
                                            &client_request_body,
                                        );
                                        capture_upstream_request_body_json(
                                            &mut guard.usage_meta,
                                            &upstream_request_body,
                                        );
                                        capture_error_message(&mut guard.usage_meta, &message);
                                        capture_error_body(
                                            &mut guard.usage_meta,
                                                &anthropic_json_error_body(error_type, &message),
                                        );
                                            let error_event = kiro_sse_error(error_type, &message);
                                        yield Ok(guard.emit_event(error_event));
                                        let usage = guard.current_usage_summary();
                                        guard.finish_failure(usage).await;
                                        return;
                                    },
                                };
                                if let Some(fallback) = fallback {
                                    record_kiro_policy_fallback_attempt(
                                        &mut guard.usage_meta,
                                        &fallback,
                                        &refusal,
                                    );
                                if guard.route.full_request_logging_enabled {
                                    capture_upstream_request_body_json(
                                        &mut guard.usage_meta,
                                        &fallback.upstream_request_body,
                                    );
                                }
                                let fallback_response = match call_policy_alternate(
                                    &guard.route,
                                    route_store.as_ref(),
                                    rpm_limiter.as_ref(),
                                    upstream_url.clone(),
                                    &fallback.upstream_request_body,
                                    &mut guard.usage_meta,
                                )
                                .await
                                {
                                    Ok(response) => response,
                                    Err(failure) => {
                                        let message =
                                            "AWS Bedrock Runtime policy fallback request failed";
                                        guard.model = fallback.model.clone();
                                        guard.cache_ctx = fallback.cache_ctx;
                                        let status = policy_fallback_failure_status(&failure);
                                        guard.status = status;
                                        finish_kiro_policy_fallback_diagnostics(
                                            &mut guard.usage_meta,
                                            "failed",
                                            Some(status),
                                        );
                                        capture_error_message(&mut guard.usage_meta, message);
                                        capture_error_bytes(
                                            &mut guard.usage_meta,
                                            &failure.body,
                                        );
                                        let error_event = kiro_sse_error("api_error", message);
                                        yield Ok(guard.emit_event(error_event));
                                        let usage = guard.current_usage_summary();
                                        guard.finish_failure(usage).await;
                                        return;
                                    },
                                };
                                let fallback_stream = match prepare_kiro_stream_response_for_route(
                                    fallback_response,
                                    &guard.route,
                                    KiroStreamPrepareContext {
                                        route_store: route_store.as_ref(),
                                        rpm_limiter: rpm_limiter.as_ref(),
                                        upstream_url: &upstream_url,
                                        request_body: &fallback.upstream_request_body,
                                        usage_meta: &mut guard.usage_meta,
                                        model: &fallback.model,
                                            request_input_tokens: fallback.compacted_input_tokens.unwrap_or(request_input_tokens),
                                        empty_response_retry_enabled: fallback
                                            .empty_response_retry_enabled,
                                        stream_error_retry_enabled: fallback
                                            .stream_error_retry_enabled,
                                    },
                                )
                                .await
                                {
                                    Ok(response) => response,
                                    Err(failure) => {
                                        guard.model = fallback.model.clone();
                                        guard.cache_ctx = fallback.cache_ctx;
                                        let runtime_failure =
                                            capture_deferred_kiro_runtime_failover(
                                                &failure,
                                                &guard.route,
                                                &kiro_request_scheduler,
                                                &mut guard.usage_meta,
                                                &guard.model,
                                            )
                                            .cloned();
                                        let runtime_message = runtime_failure.as_ref().map(|error| {
                                            kiro_runtime_failure_message(
                                                &error.code,
                                                &error.message,
                                            )
                                        });
                                        let message = runtime_message.as_deref().unwrap_or(
                                            "AWS Bedrock Runtime policy fallback returned no usable stream",
                                        );
                                        let status = policy_fallback_failure_status(&failure);
                                        guard.status = status;
                                        finish_kiro_policy_fallback_diagnostics(
                                            &mut guard.usage_meta,
                                            "failed",
                                            Some(status),
                                        );
                                        capture_error_message(&mut guard.usage_meta, message);
                                        capture_error_bytes(
                                            &mut guard.usage_meta,
                                            &failure.body,
                                        );
                                        let error_event = runtime_failure
                                            .as_ref()
                                            .map(|error| {
                                                kiro_retryable_runtime_failure_sse_error(
                                                    message,
                                                    error,
                                                    guard
                                                        .stream_ctx
                                                        .received_output_tokens(),
                                                )
                                            })
                                            .unwrap_or_else(|| {
                                                kiro_sse_error("api_error", message)
                                            });
                                        yield Ok(guard.emit_event(error_event));
                                        let usage = guard.current_usage_summary();
                                        guard.finish_failure(usage).await;
                                        return;
                                    },
                                };
                                if let Some((tool_name_map, structured_output_tool_name)) = &mut hosted_tool_names {
                                    thinking_enabled = fallback.thinking_enabled;
                                    hidden_thinking_enabled = fallback.hidden_thinking_enabled;
                                    tool_name_map.clone_from(&fallback.tool_name_map);
                                    structured_output_tool_name.clone_from(&fallback.structured_output_tool_name);
                                }
                                guard.model = fallback.model.clone();
                                let system_prompt_token_offset =
                                    fallback.cache_ctx.system_prompt_token_offset;
                                guard.cache_ctx = fallback.cache_ctx;
                                guard.stream_ctx = StreamContext::new_with_thinking_visibility(
                                    &fallback.model,
                                        fallback.compacted_input_tokens.unwrap_or(request_input_tokens),
                                    fallback.thinking_enabled,
                                    fallback.hidden_thinking_enabled,
                                    fallback.tool_name_map,
                                    fallback.structured_output_tool_name,
                                )
                                .with_native_tools(&fallback.upstream_request_body.plan().conversation.tool_bridge)
                                .with_context_usage_min_request_tokens(
                                    context_usage_min_request_tokens,
                                )
                                .with_system_prompt_token_offset(system_prompt_token_offset);
                                retry_request_body = fallback.upstream_request_body.clone();
                                empty_response_retry_enabled =
                                    fallback.empty_response_retry_enabled;
                                truncated_response_retry_enabled =
                                    fallback.truncated_response_retry_enabled;
                                stream_error_retry_enabled = fallback.stream_error_retry_enabled;
                                retry_budget.reset();
                                invalid_signature_retried = false;
                                policy_fallback_attempted = true;
                                model_attempt_base = attempt + 1;
                                upstream_response = Some(fallback_stream);
                                    continue 'attempts;
                                }
                            }
                        }
                        if policy_fallback_attempted {
                            finish_kiro_policy_fallback_diagnostics(
                                &mut guard.usage_meta,
                                "refused",
                                Some(StatusCode::FORBIDDEN),
                            );
                        }
                        mark_kiro_turn_refused(
                            &mut guard.usage_meta,
                            refusal_attempt.as_ref().filter(|_| !output_committed),
                        );
                        refused = true;
                        break 'attempts;
                    }
                    for sse_event in translated {
                        if hosted
                            && deferred_tool_event(&sse_event, &mut deferred_tool_blocks)
                        {
                            continue;
                        }
                        if !output_committed {
                            use llm_access_managed_protocol::server::{classify_sse_json, SsePreludeDecision};
                            output_committed = matches!(
                                classify_sse_json(&sse_event.data, Some(&sse_event.event), Default::default(), false),
                                SsePreludeDecision::Commit,
                            );
                        }
                        guard.usage_meta.observe_kiro_sse_content(&sse_event);
                        yield Ok(guard.emit_event(sse_event));
                    }
                }
            }
            guard.stream_ctx.finish_native_tools();
            capture_kiro_runtime_response_diagnostics(
                &mut guard.usage_meta,
                &guard.stream_ctx,
            );
            let attempt_number = attempt + 1 - model_attempt_base;
            let stream_retry_input = StreamErrorRetryInput {
                feature_enabled: stream_error_retry_enabled
                    && !output_committed
                    && guard.usage_meta.kiro_same_account_retry_available(),
                retryable_error: false,
                attempt_number,
                text_emitted: guard.stream_ctx.upstream_assistant_content_chars() > 0,
                reasoning_emitted: guard.stream_ctx.upstream_reasoning_event_count() > 0,
                tool_emitted: guard.stream_ctx.upstream_tool_use_count() > 0,
                reference_emitted: guard.stream_ctx.code_reference_count() > 0,
                stop_emitted: guard.stream_ctx.upstream_stop_reason_observed(),
            };
            let mut retry_reason = None;
            let mut runtime_retry_delay = None;
            let mut terminal_failure = None::<(StatusCode, &'static str, String)>;
            let mut terminal_retryable_failure = None::<KiroRuntimeFailure>;
            if let Some(reason) = progress.completion(stream_token_idle_timeout,
                stream_error_retry_enabled && (stream_token_idle_timeout || stream_read_failure.is_some()),
                recovery_features.stall_tool_continuation_enabled) {
                record_kiro_timeout(&mut guard.usage_meta, KiroTimeoutDiagnostic {
                    phase: "response_stream", reason, attempt: attempt_number,
                    timeout_ms: guard.route.stream_idle_timeout_ms,
                    received_output_tokens: guard.stream_ctx.received_output_tokens(),
                    attempt_received_output_tokens: guard.stream_ctx.received_output_tokens().saturating_sub(received_tokens_before),
                    retry_action: "complete_turn",
                });
                break;
            }
            if stream_token_idle_timeout && retry_budget.try_reasoning_stall_retry(
                recovery_features.stall_reasoning_retry_enabled && stream_error_retry_enabled && !output_committed
                    && guard.usage_meta.kiro_same_account_retry_available(), attempt_number, &progress)
            {
                guard.stream_ctx.discard_open_reasoning();
                retry_reason = Some(SameAccountRetryReason::StreamError);
                record_kiro_timeout(&mut guard.usage_meta, KiroTimeoutDiagnostic {
                    phase: "response_stream", reason: "reasoning_stall", attempt: attempt_number,
                    timeout_ms: guard.route.stream_idle_timeout_ms,
                    received_output_tokens: guard.stream_ctx.received_output_tokens(),
                    attempt_received_output_tokens: 0, retry_action: "same_account",
                });
            } else if stream_token_idle_timeout {
                let received_output_tokens = guard.stream_ctx.received_output_tokens();
                let attempt_received_output_tokens =
                    received_output_tokens.saturating_sub(received_tokens_before);
                let message = format!(
                    "AWS Bedrock produced no token-bearing event for {}ms after {} received output tokens. Retry the full request.",
                    guard.route.stream_idle_timeout_ms, received_output_tokens
                );
                // Replaying after response bytes have reached the client can
                // duplicate visible output, and the selected account cannot
                // be changed inside the existing HTTP stream. End this stream
                // with a standard retryable error so a downstream relay can
                // safely retry the whole request.
                terminal_failure =
                    Some((StatusCode::GATEWAY_TIMEOUT, "api_error", message.clone()));
                record_kiro_timeout(
                    &mut guard.usage_meta,
                    KiroTimeoutDiagnostic {
                        phase: "response_stream",
                        reason: KIRO_STREAM_IDLE_TIMEOUT_REASON,
                        attempt: attempt_number,
                        timeout_ms: guard.route.stream_idle_timeout_ms,
                        received_output_tokens,
                        attempt_received_output_tokens,
                        retry_action: "downstream_retry",
                    },
                );
                capture_kiro_runtime_error_diagnostic(
                    &mut guard.usage_meta,
                    KiroRuntimeErrorDiagnostic {
                        attempt: attempt_number,
                        model: &guard.model,
                        source: "timeout",
                        code: "StreamTokenIdleTimeout",
                        message: &message,
                        retryable: true,
                        retried: false,
                        retry_after_milliseconds: None,
                        timeout_ms: Some(guard.route.stream_idle_timeout_ms),
                        received_output_tokens: Some(received_output_tokens),
                        attempt_received_output_tokens: Some(attempt_received_output_tokens),
                        retry_reason: Some(KIRO_STREAM_IDLE_TIMEOUT_REASON),
                        failure_class: Some("stream_timeout"),
                        disposition: Some("whole_request_retry"),
                        retry_action: KiroRetryAction::DownstreamWholeRequest,
                    },
                );
            } else if let Some(failure) = guard.stream_ctx.upstream_failure().cloned() {
                let disposition = kiro_generation_error_disposition(
                    &failure,
                    guard.route.rate_limit_cooldown_seconds,
                );
                let failure_text = kiro_runtime_failure_message(&failure.code, &failure.message);
                if !invalid_signature_retried
                    && !initial_events_sent
                    && attempt_number < 3
                    && guard.usage_meta.kiro_same_account_retry_available()
                    && is_invalid_kiro_thinking_signature(&failure_text)
                    && retry_request_body.without_reasoning()
                {
                    invalid_signature_retried = true;
                    guard.stream_ctx.clear_upstream_failure();
                    retry_reason = Some(SameAccountRetryReason::InvalidThinkingSignature);
                } else if let Some(delay) = try_kiro_runtime_failure_retry(
                    &mut retry_budget,
                    &failure,
                    stream_retry_input,
                    guard.route.rate_limit_cooldown_seconds,
                ) {
                    guard.stream_ctx.clear_upstream_failure();
                    tracing::warn!(
                        model = %guard.model,
                        attempt = attempt_number,
                        error_code = %failure.code,
                        stream_error_retries = retry_budget.stream_error_retries_used(),
                        "retrying Kiro request after retryable event-stream error"
                    );
                    retry_reason = Some(SameAccountRetryReason::StreamError);
                    runtime_retry_delay = Some(delay);
                } else {
                    let content_length_exceeded =
                        failure.code == "ContentLengthExceededException";
                    if disposition.retryable() {
                        if let Some(cooldown) = disposition.fallback_cooldown(guard.route.rate_limit_cooldown_seconds) {
                            kiro_request_scheduler.mark_account_cooldown(
                                &guard.route.routing_identity,
                                cooldown,
                                failure_text.clone(),
                            );
                        }
                        terminal_retryable_failure = Some(failure.clone());
                    }
                    terminal_failure = Some(if content_length_exceeded {
                        (
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "invalid_request_error",
                            kiro_prompt_too_long_message(&guard.model, request_input_tokens),
                        )
                    } else {
                        (StatusCode::BAD_GATEWAY, "api_error", failure_text)
                    });
                }
                capture_kiro_runtime_error_diagnostic(
                    &mut guard.usage_meta,
                    KiroRuntimeErrorDiagnostic {
                        attempt: attempt_number,
                        model: &guard.model,
                        source: failure.source.as_str(),
                        code: &failure.code,
                        message: &failure.message,
                        retryable: disposition.retryable(),
                        retried: retry_reason.is_some(),
                        retry_after_milliseconds: failure.retry_after_milliseconds,
                        timeout_ms: None,
                        received_output_tokens: None,
                        attempt_received_output_tokens: None,
                        retry_reason: retry_reason.map(SameAccountRetryReason::as_str),
                        failure_class: Some(failure.class.as_str()),
                        disposition: Some(disposition.as_str()),
                        retry_action: if retry_reason.is_some() {
                            KiroRetryAction::SameAccount
                        } else if disposition.retryable() {
                            KiroRetryAction::DownstreamWholeRequest
                        } else {
                            KiroRetryAction::ReturnToClient
                        },
                    },
                );
            } else if let Some(message) = stream_read_failure {
                let retried = retry_budget.try_stream_error_retry(StreamErrorRetryInput {
                    retryable_error: true,
                    ..stream_retry_input
                });
                if retried {
                    tracing::warn!(
                        model = %guard.model,
                        attempt = attempt_number,
                        stream_error_retries = retry_budget.stream_error_retries_used(),
                        error = %message,
                        "retrying Kiro request after event-stream transport error"
                    );
                    retry_reason = Some(SameAccountRetryReason::StreamError);
                } else {
                    terminal_failure =
                        Some((StatusCode::BAD_GATEWAY, "api_error", message.clone()));
                }
                capture_kiro_runtime_error_diagnostic(
                    &mut guard.usage_meta,
                    KiroRuntimeErrorDiagnostic {
                        attempt: attempt_number,
                        model: &guard.model,
                        source: "transport",
                        code: "StreamTransportError",
                        message: &message,
                        retryable: true,
                        retried,
                        retry_after_milliseconds: None,
                        timeout_ms: None,
                        received_output_tokens: Some(guard.stream_ctx.received_output_tokens()),
                        attempt_received_output_tokens: Some(
                            guard
                                .stream_ctx
                                .received_output_tokens()
                                .saturating_sub(received_tokens_before),
                        ),
                        retry_reason: retried.then_some(SameAccountRetryReason::StreamError.as_str()),
                        failure_class: Some("transport"),
                        disposition: Some("same_account_then_whole_request"),
                        retry_action: if retried {
                            KiroRetryAction::SameAccount
                        } else {
                            KiroRetryAction::DownstreamWholeRequest
                        },
                    },
                );
            } else if guard.stream_ctx.terminal_response_observed() {
                break;
            } else {
                let attempt_content_chars = guard
                    .stream_ctx
                    .upstream_assistant_content_chars()
                    .saturating_sub(content_chars_before);
                let attempt_tool_use_count = guard
                    .stream_ctx
                    .upstream_tool_use_count()
                    .saturating_sub(tool_use_count_before);
                let attempt_reasoning_seen = guard
                    .stream_ctx
                    .upstream_reasoning_event_count()
                    > reasoning_event_count_before;
                let empty_response = attempt_content_chars == 0
                    && attempt_tool_use_count == 0
                    && !attempt_reasoning_seen;
                let truncated_response = guard.stream_ctx.upstream_assistant_content_chars() > 0
                    && guard.stream_ctx.upstream_tool_use_count() == 0
                    && (attempt_content_chars > 0 || !attempt_reasoning_seen);
                retry_reason = if empty_response
                    && !output_committed
                    && empty_response_retry_enabled
                    && attempt_number < 3
                    && guard.usage_meta.kiro_same_account_retry_available()
                {
                    Some(SameAccountRetryReason::EmptyStream)
                } else if truncated_response
                    && !output_committed
                    && retry_budget.try_truncated_response_retry(
                        truncated_response_retry_enabled
                            && guard.usage_meta.kiro_same_account_retry_available(),
                        attempt_number,
                    )
                {
                    Some(SameAccountRetryReason::TruncatedResponse)
                } else {
                    None
                };
                if retry_reason.is_none() {
                    let message = if empty_response {
                        "AWS Bedrock Runtime returned an empty response after retries"
                    } else if truncated_response {
                        "AWS Bedrock Runtime truncated the response and exhausted retries"
                    } else {
                        "AWS Bedrock Runtime response ended without a terminal event"
                    };
                    terminal_failure = Some((
                        StatusCode::BAD_GATEWAY,
                        "api_error",
                        message.to_string(),
                    ));
                }
            }
            if let Some((status, error_type, message)) = terminal_failure {
                guard.status = status;
                capture_error_message(&mut guard.usage_meta, &message);
                capture_error_body(
                    &mut guard.usage_meta,
                    &anthropic_json_error_body(error_type, &message),
                );
                let error_event = if stream_token_idle_timeout {
                    kiro_retryable_stream_timeout_sse_error(
                        &message,
                        guard.stream_ctx.received_output_tokens(),
                    )
                } else if let Some(failure) = terminal_retryable_failure.as_ref() {
                    kiro_retryable_runtime_failure_sse_error(
                        &message,
                        failure,
                        guard.stream_ctx.received_output_tokens(),
                    )
                } else {
                    kiro_sse_error(error_type, &message)
                };
                yield Ok(guard.emit_event(error_event));
                let usage = guard.current_usage_summary();
                guard.finish_failure(usage).await;
                return;
            }
            if let Some(reason) = retry_reason {
                let delay = runtime_retry_delay
                    .unwrap_or_else(|| randomized_same_account_retry_delay(reason));
                guard.usage_meta.record_kiro_same_account_retry(reason, delay);
                let retry_wait = tokio::time::sleep(delay);
                tokio::pin!(retry_wait);
                loop {
                    tokio::select! {
                        _ = &mut retry_wait => break,
                        _ = &mut keepalive_timer => {
                            guard.observe_keepalive(&keepalive_comment);
                            yield Ok(KiroTurnFrame::KeepAlive(keepalive_comment.clone()));
                            keepalive_timer.as_mut().reset(
                                tokio::time::Instant::now() + KIRO_DOWNSTREAM_KEEPALIVE_INTERVAL,
                            );
                        }
                    }
                }
            }
            let retry_response = match call_kiro_generate_for_route_with_usage(
                &guard.route,
                route_store.as_ref(),
                rpm_limiter.as_ref(),
                upstream_url.clone(),
                &retry_request_body,
                &mut guard.usage_meta,
            )
            .await
            {
                Ok(response) => response,
                Err(failure) => {
                    let message = "AWS Bedrock Runtime response retry failed";
                    guard.status = StatusCode::BAD_GATEWAY;
                    capture_error_message(&mut guard.usage_meta, message);
                    capture_error_bytes(&mut guard.usage_meta, &failure.body);
                    let error_event = kiro_sse_error("api_error", message);
                    yield Ok(guard.emit_event(error_event));
                    let usage = guard.current_usage_summary();
                    guard.finish_failure(usage).await;
                    return;
                },
            };
            upstream_response = match prepare_kiro_stream_response_for_route(
                retry_response,
                &guard.route,
                KiroStreamPrepareContext {
                    route_store: route_store.as_ref(),
                    rpm_limiter: rpm_limiter.as_ref(),
                    upstream_url: &upstream_url,
                    request_body: &retry_request_body,
                    usage_meta: &mut guard.usage_meta,
                    model: &guard.model,
                    request_input_tokens,
                    empty_response_retry_enabled,
                    stream_error_retry_enabled,
                },
            )
            .await
            {
                Ok(response) => Some(response),
                Err(failure) => {
                    let runtime_failure = capture_deferred_kiro_runtime_failover(
                        &failure,
                        &guard.route,
                        &kiro_request_scheduler,
                        &mut guard.usage_meta,
                        &guard.model,
                    )
                    .cloned();
                    let runtime_message = runtime_failure.as_ref().map(|error| {
                        kiro_runtime_failure_message(&error.code, &error.message)
                    });
                    let message = runtime_message
                        .as_deref()
                        .unwrap_or("AWS Bedrock Runtime response retry returned no usable stream");
                    guard.status = StatusCode::BAD_GATEWAY;
                    capture_error_message(&mut guard.usage_meta, message);
                    capture_error_bytes(&mut guard.usage_meta, &failure.body);
                    let error_event = runtime_failure
                        .as_ref()
                        .map(|error| {
                            kiro_retryable_runtime_failure_sse_error(
                                message,
                                error,
                                guard.stream_ctx.received_output_tokens(),
                            )
                        })
                        .unwrap_or_else(|| kiro_sse_error("api_error", message));
                    yield Ok(guard.emit_event(error_event));
                    let usage = guard.current_usage_summary();
                    guard.finish_failure(usage).await;
                    return;
                },
            };
        }
        if policy_fallback_attempted && !refused {
            finish_kiro_policy_fallback_diagnostics(
                &mut guard.usage_meta,
                "succeeded",
                None,
            );
        }
        if refused {
            guard.status = StatusCode::FORBIDDEN;
            // A graph successor can drop these frames. The provider attempt
            // already ended and its usage must retain that outcome.
            guard.mark_completed();
        }
        if !initial_events_sent {
            for mut initial_event in guard.stream_ctx.generate_initial_events() {
                super::response_model::restore_value(&mut initial_event.data, &response_model);
                yield Ok(guard.emit_event(initial_event));
            }
        }
        guard.usage_meta.mark_post_headers_body();
        // Finalization can flush buffered thinking/structured output and update
        // token counts. Both normal recording and Drop use this same final state.
        let mut final_events = if refused {
            guard.stream_ctx.generate_refusal_events()
        } else {
            guard.stream_ctx.generate_final_events()
        };
        let usage_fn = if refused { build_kiro_usage_summary } else { build_successful_kiro_usage_summary };
        let usage = usage_fn(
            &guard.model,
            KiroUsageInputs {
                request_input_tokens: guard.stream_ctx.request_input_tokens(),
                context_input_tokens: guard.stream_ctx.context_input_tokens(),
                context_usage_min_request_tokens: guard.route.context_usage_min_request_tokens,
                output_tokens: guard.stream_ctx.final_usage().1,
                credit_usage: guard.stream_ctx.final_credit_usage().0,
                credit_usage_missing: guard.stream_ctx.final_credit_usage().1,
                cache_estimation_enabled: guard.route.cache_estimation_enabled,
                upstream_token_usage: guard.stream_ctx.upstream_token_usage(),
            },
            &guard.cache_ctx,
        );
        let assistant_message = guard.stream_ctx.final_assistant_message();
        let review_tools: Vec<_> = assistant_message.tool_uses.iter().flatten()
            .filter(|tool| !hosted || tool.name != "web_search")
            .map(|tool| serde_json::json!({
            "type":"tool_use","id":tool.tool_use_id,"name":tool.name,"input":tool.input,
        })).collect();
        let safeguards = if refused {
            None
        } else {
            let review = super::kiro_safeguards::review(super::kiro_safeguards::ReviewInput {
                body: &client_request_body, tools: &review_tools, route: &guard.route,
                route_store: &route_store, pool: Some(&decision_pool),
                auto_approve: guard.key.kiro_claude_auto_approve_enabled,
                request_input_tokens: guard.stream_ctx.request_input_tokens(),
            }, &mut guard.usage_meta);
            tokio::pin!(review);
            let mut ping = tokio::time::interval(KIRO_DOWNSTREAM_KEEPALIVE_INTERVAL);
            ping.tick().await;
            loop {
                tokio::select! {
                    result = &mut review => break result,
                    _ = ping.tick() => yield Ok(KiroTurnFrame::KeepAlive(Bytes::from_static(KIRO_DOWNSTREAM_KEEPALIVE_COMMENT))),
                }
            }
        };
        let mut anthropic_usage = anthropic_usage_json_from_summary_with_policy(usage, &guard.cache_ctx);
        super::kiro_safeguards::add_response_usage(&mut anthropic_usage, &guard.usage_meta);
        for event in &mut final_events {
            if event.event == "message_delta" {
                if let Some(safeguards) = &safeguards {
                    event.data["delta"]["safeguard_results"] = safeguards.clone();
                }
                if let Some(value) = event.data.get_mut("usage") {
                    *value = anthropic_usage.clone();
                }
            }
        }
        if !refused {
            let (real_input_tokens, _) = resolve_input_tokens_with_threshold(
                request_input_tokens,
                guard.stream_ctx.context_input_tokens(),
                guard.route.context_usage_min_request_tokens,
            );
            kiro_cache_simulator.record_success_from_runtime_projection(
                &guard.cache_ctx.projection,
                &assistant_message,
                &guard.cache_ctx.conversation_id,
                Some(AnchorTokenCounts {
                    real_input_tokens,
                    local_input_tokens: request_input_tokens,
                }),
                true,
                guard.cache_ctx.simulation_config,
                Instant::now(),
            );
            if let Some(affinity_update) = &affinity_update {
                super::kiro_session_affinity::identity::record_completed(
                    &affinity_update.affinity, &guard.key.key_id, &affinity_update.identity,
                    &guard.cache_ctx.projection, &assistant_message, &mut guard.usage_meta,
                ).await;
            }
        }
        for event in final_events {
            if hosted
                && deferred_tool_event(&event, &mut deferred_tool_blocks)
            {
                continue;
            }
            guard.usage_meta.observe_kiro_sse_content(&event);
            let is_stop = event.event == "message_stop";
            let frame = guard.emit_event(event);
            if is_stop {
                guard.mark_completed();
            }
            yield Ok(frame);
        }
        let completion = if let Some((tool_name_map, structured_output_tool_name)) = hosted_tool_names {
            Some(KiroTurnFrame::Completed {
                context: Box::new(KiroResponseContext {
                    decision_pool,
                    key: guard.key.clone(),
                    route: guard.route.clone(),
                    public_path: guard.endpoint.clone(),
                    model: guard.model.clone(),
                    response_model,
                    request_input_tokens: guard.stream_ctx.request_input_tokens(),
                    thinking_enabled,
                    hidden_thinking_enabled,
                    tool_name_map,
                    structured_output_tool_name,
                    empty_response_retry_enabled,
                    truncated_response_retry_enabled,
                    stream_error_retry_enabled,
                    refusal_attempt,
                    client_request_body,
                    route_store,
                    rpm_limiter,
                    upstream_url,
                    upstream_request_body: retry_request_body,
                    cache_ctx: guard.cache_ctx.clone(),
                    // The initial fallback plan predates the appended search results.
                    policy_fallback: None,
                    control_store: guard.control_store.clone(),
                    kiro_cache_simulator,
                    usage_meta: guard.usage_meta.clone(),
                    affinity_update,
                    kiro_request_scheduler,
                    _key_permit,
                    _account_permit,
                }),
                assistant: if refused { Vec::new() } else { guard.stream_ctx.final_assistant_messages() },
            })
        } else {
            None
        };
        guard.finish_success(usage).await;
        if let Some(completion) = completion {
            yield Ok(completion);
        }
    };
    Ok((status, body_stream.boxed()))
}
pub async fn non_stream_kiro_response(
    response: BufferedTurn,
    mut ctx: KiroResponseContext,
) -> Response {
    non_stream_kiro_turn(response, &mut ctx, &mut None, false).await
}

// Keep account/key permits with the caller across hosted-tool continuations.
pub(super) async fn non_stream_kiro_turn(
    response: BufferedTurn,
    ctx: &mut KiroResponseContext,
    assistant: &mut Option<Vec<llm_access_kiro::wire::AssistantMessage>>,
    hosted_search: bool,
) -> Response {
    let recovery_features = super::kiro_capabilities::resolve_kiro_runtime_features(
        &ctx.route,
        ctx.route_store.as_ref(),
    )
    .await;
    let mut usage_meta = ctx.usage_meta.clone();
    // Previous hosted turns have already been recorded by their collector.
    usage_meta.kiro_safeguard_usage.clear();
    usage_meta.kiro_safeguard_synthetic_usage = None;
    let mut response = response;
    let mut retry_request_body = ctx.upstream_request_body.clone();
    let mut retry_budget = KiroStreamRetryBudget::default();
    let mut invalid_signature_retried = false;
    let mut total_content_chars = 0usize;
    let mut total_tool_use_events = 0usize;
    let mut attempt = 0usize;
    let mut policy_fallback = ctx.policy_fallback.take();
    let mut policy_fallback_attempted = false;
    let mut policy_fallback_refused = false;
    let (status, events) = loop {
        attempt += 1;
        let status = response.status();
        let events = match super::kiro_timeout::read_response_body(
            response,
            retry_request_body.plan().protocol,
            ctx.route.stream_idle_timeout_ms,
            &mut usage_meta,
            attempt,
            ctx.stream_error_retry_enabled,
            recovery_features.stall_tool_continuation_enabled,
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(err)
                if retry_budget.try_body_retry(
                    &err,
                    ctx.stream_error_retry_enabled
                        && usage_meta.kiro_same_account_retry_available(),
                    recovery_features.stall_reasoning_retry_enabled,
                    attempt,
                ) =>
            {
                capture_kiro_runtime_error_diagnostic(
                    &mut usage_meta,
                    KiroRuntimeErrorDiagnostic {
                        attempt,
                        model: &ctx.model,
                        source: "transport",
                        code: "ResponseBodyTransportError",
                        message: &err.to_string(),
                        retryable: true,
                        retried: true,
                        retry_after_milliseconds: None,
                        timeout_ms: None,
                        received_output_tokens: None,
                        attempt_received_output_tokens: None,
                        retry_reason: Some(SameAccountRetryReason::StreamError.as_str()),
                        failure_class: Some("transport"),
                        disposition: Some("same_account_then_failover"),
                        retry_action: KiroRetryAction::SameAccount,
                    },
                );
                let delay =
                    randomized_same_account_retry_delay(SameAccountRetryReason::StreamError);
                usage_meta
                    .record_kiro_same_account_retry(SameAccountRetryReason::StreamError, delay);
                tracing::warn!(
                    model = %ctx.model,
                    attempt,
                    stream_error_retries = retry_budget.stream_error_retries_used(),
                    error = %err,
                    "retrying buffered Kiro request after response-body transport error"
                );
                tokio::time::sleep(delay).await;
                response = match call_kiro_generate_for_route_with_usage(
                    &ctx.route,
                    ctx.route_store.as_ref(),
                    ctx.rpm_limiter.as_ref(),
                    ctx.upstream_url.clone(),
                    &retry_request_body,
                    &mut usage_meta,
                )
                .await
                {
                    Ok(response) => BufferedTurn::Pending(response),
                    Err(failure) => {
                        capture_error_bytes(&mut usage_meta, &failure.body);
                        return kiro_json_error(
                            StatusCode::BAD_GATEWAY,
                            "api_error",
                            "AWS Bedrock Runtime response retry failed",
                        );
                    },
                };
                continue;
            },
            Err(err) => {
                capture_kiro_runtime_error_diagnostic(
                    &mut usage_meta,
                    KiroRuntimeErrorDiagnostic {
                        attempt,
                        model: &ctx.model,
                        source: "transport",
                        code: "ResponseBodyTransportError",
                        message: &err.to_string(),
                        retryable: true,
                        retried: false,
                        retry_after_milliseconds: None,
                        timeout_ms: None,
                        received_output_tokens: None,
                        attempt_received_output_tokens: None,
                        retry_reason: None,
                        failure_class: Some("transport"),
                        disposition: Some("same_account_then_failover"),
                        retry_action: KiroRetryAction::ReturnToClient,
                    },
                );
                return kiro_json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    "failed to read kiro upstream response",
                );
            },
        };
        let content_chars = events
            .iter()
            .filter_map(|event| match event {
                Event::AssistantResponse(response) => Some(response.content.chars().count()),
                _ => None,
            })
            .sum::<usize>();
        let tool_use_events = events
            .iter()
            .filter(|event| matches!(event, Event::ToolUse(_)))
            .count();
        let reasoning_seen = events
            .iter()
            .any(|event| matches!(event, Event::ReasoningContent(_)));
        total_content_chars = total_content_chars.saturating_add(content_chars);
        total_tool_use_events = total_tool_use_events.saturating_add(tool_use_events);
        let terminal_event_observed = events.iter().any(|event| {
            matches!(event, Event::Metering(_))
                || matches!(event, Event::Metadata(metadata) if metadata.stop_reason.is_some())
        });
        let failure = events.iter().find_map(KiroRuntimeFailure::from_event);
        let failure_text = failure
            .as_ref()
            .map(|failure| kiro_runtime_failure_message(&failure.code, &failure.message));
        let mut refusal = None;
        for event in &events {
            if let Event::Metadata(metadata) = event {
                capture_kiro_refusal(&mut usage_meta, metadata, &ctx.model, false);
                super::kiro_policy::protection::observe(&ctx.kiro_request_scheduler.refusals,
                    &mut usage_meta,&ctx.route,&ctx.model,metadata,false,Some(&ctx.client_request_body)).await;
                refusal = refusal.or_else(|| metadata.refusal());
            }
        }
        if let Some(refusal) = &refusal {
            if let Some(plan) = policy_fallback.as_mut().filter(|_| total_tool_use_events == 0) {
                let fallback = match prepare_kiro_policy_fallback_request(
                    plan,
                    refusal,
                    &ctx.route,
                    ctx.route_store.as_ref(),
                    ctx.rpm_limiter.as_ref(),
                    ctx.kiro_cache_simulator.as_ref(),
                    &mut usage_meta,
                )
                .await
                {
                    Ok(fallback) => fallback,
                    Err(message) => {
                        let status = if message.starts_with("Prompt is too long:") {
                            StatusCode::PAYLOAD_TOO_LARGE
                        } else {
                            StatusCode::BAD_GATEWAY
                        };
                        let error_type = if status == StatusCode::PAYLOAD_TOO_LARGE {
                            "invalid_request_error"
                        } else {
                            "api_error"
                        };
                        record_kiro_policy_fallback_prepare_failure(
                            &mut usage_meta,
                            plan,
                            refusal,
                            &message,
                        );
                        capture_client_request_body_json(&mut usage_meta, &ctx.client_request_body);
                        capture_upstream_request_body_json(
                            &mut usage_meta,
                            &ctx.upstream_request_body,
                        );
                        capture_error_message(&mut usage_meta, &message);
                        capture_error_body(
                            &mut usage_meta,
                            &anthropic_json_error_body(error_type, &message),
                        );
                        usage_meta.mark_stream_finish();
                        let usage = build_kiro_usage_summary(
                            &ctx.model,
                            KiroUsageInputs {
                                request_input_tokens: ctx.request_input_tokens,
                                context_input_tokens: None,
                                context_usage_min_request_tokens: ctx
                                    .route
                                    .context_usage_min_request_tokens,
                                output_tokens: 0,
                                credit_usage: None,
                                credit_usage_missing: true,
                                cache_estimation_enabled: false,
                                upstream_token_usage: None,
                            },
                            &ctx.cache_ctx,
                        );
                        if let Err(err) = record_kiro_usage(KiroUsageRecord {
                            control_store: ctx.control_store.as_ref(),
                            key: &ctx.key,
                            route: &ctx.route,
                            endpoint: &ctx.public_path,
                            model: &ctx.model,
                            status,
                            usage,
                            cache_ctx: &ctx.cache_ctx,
                            meta: &usage_meta,
                        })
                        .await
                        {
                            tracing::error!(
                                error = %err,
                                "failed to record Kiro policy fallback preparation failure"
                            );
                        }
                        return anthropic_json_error(
                            status,
                            error_type,
                            &rebrand_kiro_for_user(&message),
                        );
                    },
                };
                if let Some(fallback) = fallback {
                    record_kiro_policy_fallback_attempt(&mut usage_meta, &fallback, refusal);
                    if ctx.route.full_request_logging_enabled {
                        capture_upstream_request_body_json(
                            &mut usage_meta,
                            &fallback.upstream_request_body,
                        );
                    }
                    retry_request_body = fallback.upstream_request_body.clone();
                    ctx.model = fallback.model;
                    ctx.upstream_request_body = fallback.upstream_request_body;
                    ctx.request_input_tokens = fallback
                        .compacted_input_tokens
                        .unwrap_or(ctx.request_input_tokens);
                    ctx.cache_ctx = fallback.cache_ctx;
                    ctx.thinking_enabled = fallback.thinking_enabled;
                    ctx.hidden_thinking_enabled = fallback.hidden_thinking_enabled;
                    ctx.tool_name_map = fallback.tool_name_map;
                    ctx.structured_output_tool_name = fallback.structured_output_tool_name;
                    ctx.empty_response_retry_enabled = fallback.empty_response_retry_enabled;
                    ctx.truncated_response_retry_enabled =
                        fallback.truncated_response_retry_enabled;
                    ctx.stream_error_retry_enabled = fallback.stream_error_retry_enabled;
                    policy_fallback_attempted = true;
                    attempt = 0;
                    retry_budget.reset();
                    invalid_signature_retried = false;
                    total_content_chars = 0;
                    total_tool_use_events = 0;
                    response = match call_policy_alternate(
                        &ctx.route,
                        ctx.route_store.as_ref(),
                        ctx.rpm_limiter.as_ref(),
                        ctx.upstream_url.clone(),
                        &retry_request_body,
                        &mut usage_meta,
                    )
                    .await
                    {
                        Ok(response) => BufferedTurn::Pending(response),
                        Err(failure) => {
                            let status = policy_fallback_failure_status(&failure);
                            let message = "AWS Bedrock Runtime policy fallback request failed";
                            finish_kiro_policy_fallback_diagnostics(
                                &mut usage_meta,
                                "failed",
                                Some(status),
                            );
                            capture_error_message(&mut usage_meta, message);
                            capture_error_bytes(&mut usage_meta, &failure.body);
                            usage_meta.mark_stream_finish();
                            let usage = build_kiro_usage_summary(
                                &ctx.model,
                                KiroUsageInputs {
                                    request_input_tokens: ctx.request_input_tokens,
                                    context_input_tokens: None,
                                    context_usage_min_request_tokens: ctx
                                        .route
                                        .context_usage_min_request_tokens,
                                    output_tokens: 0,
                                    credit_usage: None,
                                    credit_usage_missing: true,
                                    cache_estimation_enabled: false,
                                    upstream_token_usage: None,
                                },
                                &ctx.cache_ctx,
                            );
                            if let Err(err) = record_kiro_usage(KiroUsageRecord {
                                control_store: ctx.control_store.as_ref(),
                                key: &ctx.key,
                                route: &ctx.route,
                                endpoint: &ctx.public_path,
                                model: &ctx.model,
                                status,
                                usage,
                                cache_ctx: &ctx.cache_ctx,
                                meta: &usage_meta,
                            })
                            .await
                            {
                                tracing::error!(
                                    error = %err,
                                    "failed to record Kiro policy fallback failure"
                                );
                            }
                            return failure.into_public_response(status, message);
                        },
                    };
                    continue;
                }
            }
            if policy_fallback_attempted {
                policy_fallback_refused = true;
                finish_kiro_policy_fallback_diagnostics(
                    &mut usage_meta,
                    "refused",
                    Some(StatusCode::FORBIDDEN),
                );
            }
        }
        let empty_response = failure.is_none()
            && !terminal_event_observed
            && content_chars == 0
            && tool_use_events == 0
            && !reasoning_seen;
        let truncated_response = failure.is_none()
            && !terminal_event_observed
            && total_content_chars > 0
            && total_tool_use_events == 0
            && (content_chars > 0 || !reasoning_seen);
        let reference_seen = events
            .iter()
            .any(|event| matches!(event, Event::CodeReference(_)));
        let mut runtime_retry_delay = None;
        let retry_reason = if !invalid_signature_retried
            && content_chars == 0
            && tool_use_events == 0
            && !reasoning_seen
            && attempt < 3
            && usage_meta.kiro_same_account_retry_available()
            && failure_text
                .as_deref()
                .is_some_and(is_invalid_kiro_thinking_signature)
            && retry_request_body.without_reasoning()
        {
            invalid_signature_retried = true;
            Some(SameAccountRetryReason::InvalidThinkingSignature)
        } else if empty_response
            && ctx.empty_response_retry_enabled
            && attempt < 3
            && usage_meta.kiro_same_account_retry_available()
        {
            Some(SameAccountRetryReason::EmptyStream)
        } else if truncated_response
            && retry_budget.try_truncated_response_retry(
                ctx.truncated_response_retry_enabled
                    && usage_meta.kiro_same_account_retry_available(),
                attempt,
            )
        {
            Some(SameAccountRetryReason::TruncatedResponse)
        } else {
            failure.as_ref().and_then(|failure| {
                let delay = try_kiro_runtime_failure_retry(
                    &mut retry_budget,
                    failure,
                    StreamErrorRetryInput {
                        feature_enabled: ctx.stream_error_retry_enabled
                            && usage_meta.kiro_same_account_retry_available(),
                        retryable_error: false,
                        attempt_number: attempt,
                        text_emitted: total_content_chars > 0,
                        reasoning_emitted: reasoning_seen,
                        tool_emitted: total_tool_use_events > 0,
                        reference_emitted: reference_seen,
                        stop_emitted: terminal_event_observed,
                    },
                    ctx.route.rate_limit_cooldown_seconds,
                )?;
                runtime_retry_delay = Some(delay);
                Some(SameAccountRetryReason::StreamError)
            })
        };
        if let Some(failure) = failure.as_ref() {
            let disposition =
                kiro_generation_error_disposition(failure, ctx.route.rate_limit_cooldown_seconds);
            capture_kiro_runtime_error_diagnostic(&mut usage_meta, KiroRuntimeErrorDiagnostic {
                attempt,
                model: &ctx.model,
                source: failure.source.as_str(),
                code: &failure.code,
                message: &failure.message,
                retryable: disposition.retryable(),
                retried: retry_reason.is_some(),
                retry_after_milliseconds: failure.retry_after_milliseconds,
                timeout_ms: None,
                received_output_tokens: None,
                attempt_received_output_tokens: None,
                retry_reason: retry_reason.map(SameAccountRetryReason::as_str),
                failure_class: Some(failure.class.as_str()),
                disposition: Some(disposition.as_str()),
                retry_action: if retry_reason.is_some() {
                    KiroRetryAction::SameAccount
                } else if disposition.retryable() {
                    KiroRetryAction::DownstreamWholeRequest
                } else {
                    KiroRetryAction::ReturnToClient
                },
            });
        }
        let Some(retry_reason) = retry_reason else {
            break (status, events);
        };
        let delay = runtime_retry_delay
            .unwrap_or_else(|| randomized_same_account_retry_delay(retry_reason));
        usage_meta.record_kiro_same_account_retry(retry_reason, delay);
        tokio::time::sleep(delay).await;
        response = match call_kiro_generate_for_route_with_usage(
            &ctx.route,
            ctx.route_store.as_ref(),
            ctx.rpm_limiter.as_ref(),
            ctx.upstream_url.clone(),
            &retry_request_body,
            &mut usage_meta,
        )
        .await
        {
            Ok(response) => BufferedTurn::Pending(response),
            Err(failure) => {
                capture_error_bytes(&mut usage_meta, &failure.body);
                return kiro_json_error(
                    StatusCode::BAD_GATEWAY,
                    "api_error",
                    "AWS Bedrock Runtime response retry failed",
                );
            },
        };
    };
    usage_meta.mark_post_headers_body();
    usage_meta.mark_stream_finish();
    if kiro_events_contain_content_length_exceeded(&events) {
        let status = StatusCode::PAYLOAD_TOO_LARGE;
        if policy_fallback_attempted {
            finish_kiro_policy_fallback_diagnostics(&mut usage_meta, "failed", Some(status));
        }
        let message = kiro_prompt_too_long_message(&ctx.model, ctx.request_input_tokens);
        let response = anthropic_json_error(status, "invalid_request_error", &message);
        capture_error_message(&mut usage_meta, &message);
        capture_error_body(
            &mut usage_meta,
            &anthropic_json_error_body("invalid_request_error", &message),
        );
        let usage = build_kiro_usage_summary(
            &ctx.model,
            KiroUsageInputs {
                request_input_tokens: ctx.request_input_tokens,
                context_input_tokens: None,
                context_usage_min_request_tokens: ctx.route.context_usage_min_request_tokens,
                output_tokens: 0,
                credit_usage: None,
                credit_usage_missing: true,
                cache_estimation_enabled: false,
                upstream_token_usage: None,
            },
            &ctx.cache_ctx,
        );
        if let Err(err) = record_kiro_usage(KiroUsageRecord {
            control_store: ctx.control_store.as_ref(),
            key: &ctx.key,
            route: &ctx.route,
            endpoint: &ctx.public_path,
            model: &ctx.model,
            status,
            usage,
            cache_ctx: &ctx.cache_ctx,
            meta: &usage_meta,
        })
        .await
        {
            tracing::error!(
                error = %err,
                "Failed to record gateway usage for non-stream content length exception"
            );
            return kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "failed to record usage",
            );
        }
        return response;
    }
    let mut stream_ctx = StreamContext::new_with_thinking_visibility(
        &ctx.model,
        ctx.request_input_tokens,
        ctx.thinking_enabled,
        ctx.hidden_thinking_enabled,
        ctx.tool_name_map.clone(),
        ctx.structured_output_tool_name.clone(),
    )
    .with_native_tools(&ctx.upstream_request_body.plan().conversation.tool_bridge)
    .with_context_usage_min_request_tokens(ctx.route.context_usage_min_request_tokens)
    .with_system_prompt_token_offset(ctx.cache_ctx.system_prompt_token_offset);
    stream_ctx.begin_kiro_batch(ctx.upstream_request_body.plan().protocol, &events);
    let mut batch = events.iter();
    while let Some(event) = batch.next() {
        let _ = stream_ctx.process_kiro_event(event);
        if stream_ctx.upstream_failure().is_some() {
            stream_ctx.settle_client_tool_failure(batch.as_slice());
            break;
        }
    }
    stream_ctx.finish_native_tools();
    capture_kiro_runtime_response_diagnostics(&mut usage_meta, &stream_ctx);
    if let Some(failure) = stream_ctx.upstream_failure() {
        let status = StatusCode::BAD_GATEWAY;
        if policy_fallback_attempted {
            finish_kiro_policy_fallback_diagnostics(&mut usage_meta, "failed", Some(status));
        }
        let message = kiro_runtime_failure_message(&failure.code, &failure.message);
        let disposition =
            kiro_generation_error_disposition(failure, ctx.route.rate_limit_cooldown_seconds);
        let retry_response = disposition
            .fallback_cooldown(ctx.route.rate_limit_cooldown_seconds)
            .map(|cooldown| {
                ctx.kiro_request_scheduler.mark_account_cooldown(
                    &ctx.route.routing_identity,
                    cooldown,
                    message.clone(),
                );
                KiroRouteFailure::retryable_runtime(
                    failure,
                    &message,
                    KiroRouteFailureKind::RetryNextWithCooldown {
                        cooldown,
                    },
                    cooldown,
                )
            });
        capture_error_message(&mut usage_meta, &message);
        if let Some(retry_response) = retry_response.as_ref() {
            capture_error_bytes(&mut usage_meta, &retry_response.body);
        } else {
            capture_error_body(&mut usage_meta, &anthropic_json_error_body("api_error", &message));
        }
        let usage = build_kiro_usage_summary(
            &ctx.model,
            KiroUsageInputs {
                request_input_tokens: ctx.request_input_tokens,
                context_input_tokens: stream_ctx.context_input_tokens(),
                context_usage_min_request_tokens: ctx.route.context_usage_min_request_tokens,
                output_tokens: stream_ctx.final_usage().1,
                credit_usage: stream_ctx.final_credit_usage().0,
                credit_usage_missing: stream_ctx.final_credit_usage().1,
                cache_estimation_enabled: false,
                upstream_token_usage: stream_ctx.upstream_token_usage(),
            },
            &ctx.cache_ctx,
        );
        if let Err(err) = record_kiro_usage(KiroUsageRecord {
            control_store: ctx.control_store.as_ref(),
            key: &ctx.key,
            route: &ctx.route,
            endpoint: &ctx.public_path,
            model: &ctx.model,
            status,
            usage,
            cache_ctx: &ctx.cache_ctx,
            meta: &usage_meta,
        })
        .await
        {
            tracing::error!(error = %err, "failed to record Kiro Runtime stream failure");
        }
        return retry_response
            .map(KiroRouteFailure::into_response)
            .unwrap_or_else(|| anthropic_json_error(status, "api_error", &message));
    }
    if stream_ctx.refusal_details().is_some() {
        mark_kiro_turn_refused(&mut usage_meta, ctx.refusal_attempt.as_ref());
        usage_meta.mark_stream_finish();
        let usage = build_kiro_usage_summary(
            &ctx.model,
            KiroUsageInputs {
                request_input_tokens: ctx.request_input_tokens,
                context_input_tokens: stream_ctx.context_input_tokens(),
                context_usage_min_request_tokens: ctx.route.context_usage_min_request_tokens,
                output_tokens: stream_ctx.final_usage().1,
                credit_usage: stream_ctx.final_credit_usage().0,
                credit_usage_missing: stream_ctx.final_credit_usage().1,
                cache_estimation_enabled: ctx.route.cache_estimation_enabled,
                upstream_token_usage: stream_ctx.upstream_token_usage(),
            },
            &ctx.cache_ctx,
        );
        if let Err(err) = record_kiro_usage(KiroUsageRecord {
            control_store: ctx.control_store.as_ref(),
            key: &ctx.key,
            route: &ctx.route,
            endpoint: &ctx.public_path,
            model: &ctx.model,
            status: StatusCode::FORBIDDEN,
            usage,
            cache_ctx: &ctx.cache_ctx,
            meta: &usage_meta,
        })
        .await
        {
            tracing::error!(error = %err, "failed to record Kiro refusal usage");
        }
        *assistant = Some(Vec::new());
        let response_usage = anthropic_usage_json_from_summary_with_policy(usage, &ctx.cache_ctx);
        let body = serde_json::json!({
            "id": format!("msg_{}", uuid::Uuid::new_v4().simple()),
            "type": "message",
            "role": "assistant",
            "content": stream_ctx.final_content_blocks(),
            "model": ctx.response_model,
            "stop_reason": "refusal",
            "stop_sequence": null,
            "usage": response_usage,
        });
        return Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CACHE_CONTROL, "no-store")
            .extension(KiroTurnRefused)
            .body(Body::from(body.to_string()))
            .expect("valid Messages refusal");
    }
    if !stream_ctx.terminal_response_observed() {
        if policy_fallback_attempted {
            finish_kiro_policy_fallback_diagnostics(
                &mut usage_meta,
                "failed",
                Some(StatusCode::BAD_GATEWAY),
            );
        }
        let message = "AWS Bedrock Runtime response ended without a terminal event";
        capture_error_message(&mut usage_meta, message);
        capture_error_body(&mut usage_meta, &anthropic_json_error_body("api_error", message));
        let usage = build_kiro_usage_summary(
            &ctx.model,
            KiroUsageInputs {
                request_input_tokens: ctx.request_input_tokens,
                context_input_tokens: stream_ctx.context_input_tokens(),
                context_usage_min_request_tokens: ctx.route.context_usage_min_request_tokens,
                output_tokens: stream_ctx.final_usage().1,
                credit_usage: stream_ctx.final_credit_usage().0,
                credit_usage_missing: stream_ctx.final_credit_usage().1,
                cache_estimation_enabled: false,
                upstream_token_usage: stream_ctx.upstream_token_usage(),
            },
            &ctx.cache_ctx,
        );
        if let Err(err) = record_kiro_usage(KiroUsageRecord {
            control_store: ctx.control_store.as_ref(),
            key: &ctx.key,
            route: &ctx.route,
            endpoint: &ctx.public_path,
            model: &ctx.model,
            status: StatusCode::BAD_GATEWAY,
            usage,
            cache_ctx: &ctx.cache_ctx,
            meta: &usage_meta,
        })
        .await
        {
            tracing::error!(error = %err, "failed to record truncated Kiro response usage");
        }
        return anthropic_json_error(StatusCode::BAD_GATEWAY, "api_error", message);
    }
    if policy_fallback_attempted && !policy_fallback_refused {
        finish_kiro_policy_fallback_diagnostics(&mut usage_meta, "succeeded", None);
    }
    let _ = stream_ctx.generate_final_events();
    let (_resolved_input_tokens, output_tokens) = stream_ctx.final_usage();
    let (credit_usage, credit_usage_missing) = stream_ctx.final_credit_usage();
    let usage = build_successful_kiro_usage_summary(
        &ctx.model,
        KiroUsageInputs {
            request_input_tokens: ctx.request_input_tokens,
            context_input_tokens: stream_ctx.context_input_tokens(),
            context_usage_min_request_tokens: ctx.route.context_usage_min_request_tokens,
            output_tokens,
            credit_usage,
            credit_usage_missing,
            cache_estimation_enabled: ctx.route.cache_estimation_enabled,
            upstream_token_usage: stream_ctx.upstream_token_usage(),
        },
        &ctx.cache_ctx,
    );
    let assistant_message = stream_ctx.final_assistant_message();
    *assistant = Some(stream_ctx.final_assistant_messages());
    let mut content = stream_ctx.final_content_blocks();
    if let Some(tool_uses) = assistant_message.tool_uses.clone() {
        content.extend(tool_uses.into_iter().map(|tool_use| {
            serde_json::json!({
                "type": "tool_use",
                "id": tool_use.tool_use_id,
                "name": tool_use.name,
                "input": tool_use.input,
            })
        }));
    }
    let review_tools: Vec<_> = content
        .iter()
        .filter(|block| {
            block["type"] == "tool_use" && !(hosted_search && block["name"] == "web_search")
        })
        .cloned()
        .collect();
    let safeguards = super::kiro_safeguards::review(
        super::kiro_safeguards::ReviewInput {
            body: &ctx.client_request_body,
            tools: &review_tools,
            route: &ctx.route,
            route_store: &ctx.route_store,
            pool: Some(&ctx.decision_pool),
            auto_approve: ctx.key.kiro_claude_auto_approve_enabled,
            request_input_tokens: ctx.request_input_tokens,
        },
        &mut usage_meta,
    )
    .await;
    usage_meta.mark_stream_finish();
    let stop_reason = stream_ctx.state_manager.get_stop_reason();
    let (real_input_tokens, _) = resolve_input_tokens_with_threshold(
        ctx.request_input_tokens,
        stream_ctx.context_input_tokens(),
        ctx.route.context_usage_min_request_tokens,
    );
    ctx.kiro_cache_simulator
        .record_success_from_runtime_projection(
            &ctx.cache_ctx.projection,
            &assistant_message,
            &ctx.cache_ctx.conversation_id,
            Some(AnchorTokenCounts {
                real_input_tokens,
                local_input_tokens: ctx.request_input_tokens,
            }),
            true,
            ctx.cache_ctx.simulation_config,
            Instant::now(),
        );
    if let Some(affinity_update) = &ctx.affinity_update {
        super::kiro_session_affinity::identity::record_completed(
            &affinity_update.affinity,
            &ctx.key.key_id,
            &affinity_update.identity,
            &ctx.cache_ctx.projection,
            &assistant_message,
            &mut usage_meta,
        )
        .await;
    }
    if let Err(err) = record_kiro_usage(KiroUsageRecord {
        control_store: ctx.control_store.as_ref(),
        key: &ctx.key,
        route: &ctx.route,
        endpoint: &ctx.public_path,
        model: &ctx.model,
        status,
        usage,
        cache_ctx: &ctx.cache_ctx,
        meta: &usage_meta,
    })
    .await
    {
        tracing::error!(error = %err, "Failed to record gateway usage for non-stream response");
        return kiro_json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "api_error",
            "failed to record usage",
        );
    }
    ctx.usage_meta = usage_meta;
    let mut response_usage = anthropic_usage_json_from_summary_with_policy(usage, &ctx.cache_ctx);
    super::kiro_safeguards::add_response_usage(&mut response_usage, &ctx.usage_meta);
    let mut body = serde_json::json!({
        "id": format!("msg_{}", uuid::Uuid::new_v4().simple()),
        "type": "message",
        "role": "assistant",
        "content": content,
        "model": ctx.response_model,
        "stop_reason": stop_reason,
        "stop_sequence": null,
        "usage": response_usage,
    });
    if let Some(safeguards) = safeguards {
        body["safeguard_results"] = safeguards;
    }
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(body.to_string()))
        .unwrap_or_else(|_| {
            kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "failed to build response",
            )
        })
}

#[cfg(test)]
mod tests {
    use super::kiro_sse_error;

    #[test]
    fn sse_errors_never_expose_internal_provider_branding() {
        let body = kiro_sse_error("api_error", "Kiro Runtime request failed").to_sse_string();

        assert!(body.contains("AWS Bedrock Runtime request failed"));
        assert!(!body.to_ascii_lowercase().contains("kiro"));
    }
}
