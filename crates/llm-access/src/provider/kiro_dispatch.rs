//! Kiro proxy dispatch, websearch, generate/MCP calls, and failover.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, HeaderMap, Method, Request, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use llm_access_core::{
    headers::external_origin,
    provider::ProviderType,
    store::{AuthenticatedKey, ProviderKiroRoute, ProviderRouteStore},
};
use llm_access_kiro::{
    anthropic::{
        converter::{
            decimal_claude_alias, lower_kiro_request, map_model, model_effort_alias,
            validate_messages_request, ConversionError, KiroRequestProfile, NormalizedRequest,
        },
        stream::{anthropic_usage_json, KiroRuntimeFailure},
        types::{CountTokensRequest, MessagesRequest, SystemMessage},
        websearch::{self, McpResponse},
    },
    budget_compaction::{sol as sol_context, Budget},
    cache_sim::AnchorTokenCounts,
    canonical::{generate, Compiled, Conversation, EffectiveRequest, Protocol},
    mcp::MCP_INVOKE_PATH,
    request_limits::{input_content_chars, MAX_INPUT_CONTENT_CHARS},
    scheduler::KiroRequestScheduler,
    token,
};

use super::{
    anthropic_upstream_dispatch::{
        dispatch_anthropic_upstream_after_unsupported_kiro_model,
        maybe_dispatch_anthropic_upstream_pool, AnthropicUpstreamDispatchOutcome,
    },
    client::provider_client,
    content_review::ContentGate,
    errors::{
        anthropic_json_error_body, kiro_events_contain_content_length_exceeded,
        kiro_input_content_too_long_message, kiro_proactive_compact_message,
        kiro_proactive_compact_response, kiro_prompt_too_long_message,
        kiro_prompt_too_long_response_for_body, kiro_rate_limit_cooldown,
        kiro_retry_after_unclamped_duration, proxy_cooldown_key_for_route,
        randomized_same_account_retry_delay, same_account_retry_delay,
        transient_invalid_model_cooldown, SameAccountRetryReason,
    },
    kiro_cache_routing::{annotate_selection, CacheRouteInput, CacheRouter},
    kiro_capabilities::{
        model_available, resolve_kiro_runtime_capabilities, resolve_kiro_runtime_features,
    },
    kiro_error::{
        kiro_conversion_error_response, kiro_json_error, kiro_upstream_error_response,
        rebrand_kiro_for_user, KiroRouteFailure, KiroRouteFailureKind,
        AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE, AWS_BEDROCK_ROUTE_SELECTION_FAILED_MESSAGE,
    },
    kiro_error_disposition::{
        capture_kiro_runtime_failure_diagnostic, kiro_generation_error_disposition,
        kiro_runtime_failure_message, kiro_runtime_failure_retry_delay, KiroErrorDisposition,
        KiroRetryAction,
    },
    kiro_media::{resolve_kiro_remote_media_sources, strip_kiro_remote_media_sources},
    kiro_model::{
        apply_kiro_model_mapping, apply_kiro_session_envelope, build_kiro_cache_context,
        kiro_affinity_session_id, resolve_kiro_request_thinking,
    },
    kiro_protocol::{
        add_kiro_mcp_headers, add_kiro_upstream_headers, normalized_kiro_messages_path,
    },
    kiro_summary::extract_last_message_from_kiro_messages,
    kiro_timeout::{
        record_kiro_headers_timeout, record_kiro_timeout, KiroTimeoutDiagnostic,
        KIRO_FIRST_OUTPUT_TIMEOUT_MESSAGE, KIRO_FIRST_OUTPUT_TIMEOUT_REASON,
        KIRO_HEADERS_TIMEOUT_REASON, KIRO_NATIVE_FIRST_OUTPUT_BUDGET,
        KIRO_STREAM_IDLE_TIMEOUT_REASON,
    },
    kiro_usage::{
        build_kiro_usage_summary, record_kiro_preflight_failure, record_kiro_selection_failure,
        record_kiro_usage, record_kiro_websearch_usage,
    },
    limiter::{kiro_key_limit_response, try_acquire_key_permit},
    moderation_fallback::{
        dispatch_moderation_fallback, is_moderation_fallback_hop, ModerationFallbackConfig,
        ModerationFallbackInput,
    },
    route_selection::hydrate_kiro_route_for_dispatch,
    stream_guards::{non_stream_kiro_response, stream_kiro_upstream_response},
    usage_meta::{
        capture_client_request_body_json, capture_error_body, capture_error_bytes,
        capture_error_message, capture_response_body, capture_upstream_request_body_json,
        merge_routing_diagnostics_json, send_upstream_request,
    },
    util::{clamp_duration_ms, now_millis},
    KiroPeekedStream, KiroPolicyFallbackPlan, KiroPolicyFallbackRequest,
    KiroPreflightFailureRecord, KiroResponseAffinityUpdate, KiroResponseContext,
    KiroSelectionFailureRecord, KiroStreamPeekError, KiroUsageInputs, KiroUsageRecord,
    KiroUsageSummary, KiroWebsearchDispatch, KiroWebsearchUsageRecord, ProviderDispatchDeps,
    ProviderUsageMetadata, RpmLimitRejection, RpmLimiter, WebsearchResponseInput,
    KIRO_EMPTY_STREAM_MAX_RETRIES, MAX_PROVIDER_PROXY_BODY_BYTES,
};
use crate::{
    kiro_refresh,
    moderation::{
        moderation_text_for_kiro, screen_kiro_moderation, ModerationRequest,
        MODERATION_PROVIDER_KIRO,
    },
};

mod oversize;

/// A native level shares nine retry slots across same-account retries and
/// account changes. Per-account allowances reset when another account is
/// selected; stream recovery and metadata clones share the request ceiling.
const KIRO_LEVEL_RETRY_LIMIT: u64 = 9;

#[derive(Debug, Default)]
pub(super) struct KiroLevelRetries {
    pub(super) scheduler: std::sync::OnceLock<Arc<KiroRequestScheduler>>,
    credit_floor_burst: std::sync::OnceLock<Arc<super::kiro_credit_floor_burst::BurstRequest>>,
    used: AtomicU64,
    accounts_attempted: AtomicU64,
    first_output_deadline: std::sync::OnceLock<tokio::time::Instant>,
    account_rate_limit_retries: AtomicU64,
    account_same_retries: AtomicU64,
}

impl KiroLevelRetries {
    pub(super) fn track_quota(&self, scheduler: &Arc<KiroRequestScheduler>) {
        self.scheduler.get_or_init(|| scheduler.clone());
    }

    pub(super) fn first_output_deadline(&self) -> Option<tokio::time::Instant> {
        self.first_output_deadline.get().copied()
    }

    fn try_rate_limit_retry(&self) -> Option<u64> {
        // Retry decisions are sequential on the Kiro request path. Preserve
        // three 429 retries per account while charging each actual retry
        // against the shared request-wide ceiling.
        let used = self.account_rate_limit_retries.load(Ordering::Relaxed);
        if used >= 3 || !self.try_retry() {
            return None;
        }
        self.account_rate_limit_retries
            .fetch_add(1, Ordering::Relaxed);
        Some(used + 1)
    }

    pub fn available(&self) -> bool {
        self.used.load(Ordering::Relaxed) < KIRO_LEVEL_RETRY_LIMIT
    }

    pub fn same_account_retry_available(&self) -> bool {
        self.account_same_retries.load(Ordering::Relaxed) < super::KIRO_SAME_ACCOUNT_RETRY_LIMIT
            && self.available()
    }

    pub fn try_retry(&self) -> bool {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used < KIRO_LEVEL_RETRY_LIMIT).then_some(used + 1)
            })
            .is_ok()
    }

    pub fn account_retry_available(&self, limit: usize) -> bool {
        self.accounts_attempted.load(Ordering::Relaxed) < limit as u64
    }

    fn record_account_attempt(&self) {
        self.accounts_attempted.fetch_add(1, Ordering::Relaxed);
        self.account_rate_limit_retries.store(0, Ordering::Relaxed);
        self.account_same_retries.store(0, Ordering::Relaxed);
    }

    fn ignore_pre_dispatch_attempt(&self) {
        // Pre-dispatch skips are not upstream account failures. Dispatch is sequential.
        self.accounts_attempted.fetch_sub(1, Ordering::Relaxed);
    }

    pub(super) fn record_retry(&self) {
        // Same-account decisions and execution are sequential, including MCP.
        // Metadata clones share this counter with native stream re-dispatch.
        let used = self.used.fetch_add(1, Ordering::Relaxed);
        debug_assert!(used < KIRO_LEVEL_RETRY_LIMIT, "Kiro same-level retry budget exhausted");
        self.account_same_retries.fetch_add(1, Ordering::Relaxed);
    }
}

const MAX_CATALOG_MISSES: usize = 10;
const KIRO_SAME_ACCOUNT_MAX_ATTEMPTS: usize = 4;
const KIRO_FIRST_EVENT_IDLE_MAX_RETRIES: usize = 2;

pub(super) enum PreparedKiroMessagesResponse {
    Stream(KiroPeekedStream),
    NonStream(super::kiro_responses::BufferedTurn),
}

struct KiroReviewFallbackInput<'a> {
    key: &'a AuthenticatedKey,
    route: &'a ProviderKiroRoute,
    endpoint: &'a str,
    query: Option<&'a str>,
    headers: &'a HeaderMap,
    body: &'a Bytes,
    original_model: &'a str,
    review_id: &'a str,
    review_diagnostics: Option<&'a serde_json::Value>,
    fallback_config: ModerationFallbackConfig,
    usage_meta: ProviderUsageMetadata,
    deps: &'a ProviderDispatchDeps,
}

async fn dispatch_kiro_review_fallback(input: KiroReviewFallbackInput<'_>) -> Response {
    let KiroReviewFallbackInput {
        key,
        route,
        endpoint,
        query,
        headers,
        body,
        original_model,
        review_id,
        review_diagnostics,
        fallback_config,
        mut usage_meta,
        deps,
    } = input;
    let permit = match try_acquire_key_permit(
        &deps.request_limiter,
        key,
        route.request_max_concurrency,
        route.request_min_start_interval_ms,
    ) {
        Ok(permit) => permit,
        Err(rejection) => {
            let response = kiro_key_limit_response(&rejection);
            if let Some(diagnostics) = review_diagnostics {
                merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            }
            capture_client_request_body_json(&mut usage_meta, body);
            capture_error_message(&mut usage_meta, "Kiro key request limit reached");
            usage_meta.capture_error_class("key_concurrency");
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: deps.control_store.as_ref(),
                key,
                route,
                endpoint,
                model: original_model,
                status: StatusCode::TOO_MANY_REQUESTS,
                meta: &mut usage_meta,
                cache_simulator: deps.kiro_cache_simulator.as_ref(),
            })
            .await;
            return response;
        },
    };
    dispatch_moderation_fallback(ModerationFallbackInput {
        liftgate: None,
        key: key.clone(),
        provider_type: ProviderType::Kiro,
        endpoint: endpoint.to_string(),
        query: query.map(ToString::to_string),
        original_model: Some(original_model.to_string()),
        request_headers: headers.clone(),
        client_body: body.clone(),
        body: body.clone(),
        config: fallback_config,
        capture_success_details: true,
        permit: Arc::new(permit),
        usage_meta,
        control_store: Arc::clone(&deps.control_store),
        review_id: review_id.to_string(),
        review_diagnostics: review_diagnostics.map(ToString::to_string),
    })
    .await
}

#[derive(Debug)]
struct KiroUpstreamHeadersTimeout {
    timeout_ms: u64,
}

impl std::fmt::Display for KiroUpstreamHeadersTimeout {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "timed out waiting for upstream HTTP response headers after {}ms",
            self.timeout_ms
        )
    }
}

impl std::error::Error for KiroUpstreamHeadersTimeout {}

fn is_kiro_upstream_headers_timeout(error: &anyhow::Error) -> bool {
    error.downcast_ref::<KiroUpstreamHeadersTimeout>().is_some()
}

async fn normalize_and_validate_kiro_request(
    payload: &MessagesRequest,
    request_validation_enabled: bool,
    upstream_model: Option<&str>,
) -> Result<NormalizedRequest, ConversionError> {
    let normalized = llm_access_kiro::anthropic::image_preprocessing::normalize_kiro_request_async(
        payload,
        &upstream_model
            .map(str::to_string)
            .or_else(|| map_model(&payload.model))
            .unwrap_or_else(|| payload.model.clone()),
    )
    .await?;
    if request_validation_enabled {
        validate_messages_request(&normalized.request)?;
    }
    Ok(normalized)
}

fn kiro_model_group_preferred_account_names_for_model(
    routes: &[ProviderKiroRoute],
    requested_model: &str,
) -> Option<HashSet<String>> {
    let requested_model = requested_model.trim();
    if requested_model.is_empty() {
        return None;
    }
    routes
        .first()
        .and_then(|route| {
            route
                .model_group_preferred_account_names
                .get(requested_model)
        })
        .map(|account_names| account_names.iter().cloned().collect())
}

pub(super) fn record_budget_compaction(
    meta: &mut ProviderUsageMetadata,
    report: serde_json::Value,
) {
    let mut attempts = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .and_then(|value| {
            value["kiro_context_compaction_attempts"]
                .as_array()
                .cloned()
        })
        .unwrap_or_default();
    if attempts.len() < 32 {
        attempts.push(report.clone());
    }
    merge_routing_diagnostics_json(
        meta,
        &serde_json::json!({
            "kiro_context_compaction": report,
            "kiro_context_compaction_attempts": attempts,
        })
        .to_string(),
    );
}

fn compact_native_kiro_request(
    state: &mut llm_access_kiro::wire::ConversationState,
    payload: &MessagesRequest,
    capabilities: &super::kiro_capabilities::KiroRuntimeCapabilities,
    compact_trigger: u64,
    execution: &mut EffectiveRequest,
) -> Result<(serde_json::Value, Budget), String> {
    use llm_access_kiro::budget_compaction::compact_plan;
    let model = execution.conversation.model.clone();
    let started = Instant::now();
    let catalog_limit = capabilities
        .model
        .as_ref()
        .and_then(|model| model.token_limits.as_ref())
        .and_then(|limits| limits.max_input_tokens)
        .filter(|value| *value > 0);
    let window = catalog_limit.unwrap_or_else(|| {
        if sol_context::applies(&model) {
            1_000_000
        } else {
            llm_access_kiro::anthropic::converter::get_context_window_size(&model) as u64
        }
    });
    // Native generation does not forward Anthropic max_tokens, so reserve the
    // model's catalog output allowance rather than trusting a smaller client
    // cap.
    let output_reserve = capabilities
        .model
        .as_ref()
        .and_then(|model| model.token_limits.as_ref())
        .and_then(|limits| limits.max_output_tokens)
        .filter(|value| *value > 0)
        .unwrap_or_else(|| u64::try_from(payload._max_tokens).unwrap_or(0));
    let safety_reserve = (window / 20).min(8192);
    let mut input_tokens = window
        .saturating_sub(output_reserve)
        .saturating_sub(safety_reserve);
    if compact_trigger > 0 && !request_is_compaction_summary(payload) {
        input_tokens = input_tokens.min(compact_trigger.saturating_sub(1));
    }
    let report = compact_plan(execution, state, Budget {
        input_tokens,
        content_chars: MAX_INPUT_CONTENT_CHARS,
    })?;
    let budget = report.budget;
    let mut value = serde_json::to_value(report).expect("compaction diagnostics serialize");
    value["model"] = model.into();
    value["context_window_tokens"] = window.into();
    value["output_reserve_tokens"] = output_reserve.into();
    value["safety_reserve_tokens"] = safety_reserve.into();
    value["budget_source"] =
        if catalog_limit.is_some() { "upstream_catalog" } else { "model_default" }.into();
    value["duration_ms"] = clamp_duration_ms(started.elapsed()).into();
    Ok((value, budget))
}

pub(super) async fn prepare_kiro_policy_fallback_request(
    plan: &mut KiroPolicyFallbackPlan,
    refusal: &llm_access_kiro::wire::RefusalDetails,
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm_limiter: &RpmLimiter,
    cache_simulator: &llm_access_kiro::cache_sim::KiroCacheSimulator,
    usage_meta: &mut ProviderUsageMetadata,
) -> Result<Option<KiroPolicyFallbackRequest>, String> {
    let switch_limit = super::kiro_policy::alternates::limit(&plan.source_upstream_model);
    if plan.tried.len() >= switch_limit {
        return Ok(None);
    }
    let mut payload = plan.payload.clone();
    payload.model.clone_from(&plan.configured_model);
    if let Some(model) = plan.model_registry.resolve(&plan.configured_model) {
        if !model.enabled {
            return Err(format!(
                "configured Kiro policy fallback model `{}` is disabled",
                plan.configured_model
            ));
        }
        if model.authoritative_target {
            payload.model.clone_from(&model.target_model_id);
        } else {
            apply_kiro_model_mapping(&route.model_name_map_json, &mut payload)
                .map_err(|err| format!("Kiro model mapping configuration is invalid: {err}"))?;
        }
    } else {
        apply_kiro_model_mapping(&route.model_name_map_json, &mut payload)
            .map_err(|err| format!("Kiro model mapping configuration is invalid: {err}"))?;
    }
    let configured = plan
        .model_registry
        .upstream_model_id(&payload.model)
        .unwrap_or_else(|| payload.model.clone());
    let Some(choice) = super::kiro_policy::alternates::choose(plan, route, &configured, refusal)?
    else {
        super::kiro_cache_routing::annotate_selection(
            usage_meta,
            serde_json::json!({
                "refusal_switch_skipped":"no_distinct_eligible_model"
            }),
        );
        return Ok(None);
    };
    if choice.reason != "configured" {
        payload.model.clone_from(&choice.native);
    }
    let model = payload.model.clone();

    // The source payload already contains the authenticated key effort.
    let normalized = llm_access_kiro::anthropic::image_preprocessing::normalize_kiro_request_async(
        &payload,
        &choice.native,
    )
    .await
    .map_err(|err| format!("configured Kiro policy fallback request is invalid: {err}"))?;
    // A pinned upstream id names the source model, never the fallback model.
    let mut request_profile = plan.request_profile.clone();
    if let Some(profile) = request_profile.as_mut() {
        profile.upstream_model_id = None;
    }
    if choice.reason != "configured"
        || choice.native != configured
        || plan.model_registry.is_upstream_model(&model)
    {
        request_profile
            .get_or_insert_with(KiroRequestProfile::default)
            .upstream_model_id = Some(choice.native.clone());
    }
    let mut conversion = lower_kiro_request(
        normalized,
        route.request_validation_enabled,
        plan.resolved_session.clone(),
        request_profile.as_ref(),
    )
    .map_err(|err| format!("configured Kiro policy fallback model cannot be converted: {err}"))?;

    plan.tool_bridge
        .apply_again(Arc::make_mut(&mut conversion.canonical))
        .map_err(str::to_owned)?;
    conversion.align_bound_tool_hints();
    let upstream_model_id = &conversion.canonical.model;
    if upstream_model_id == &plan.source_upstream_model || plan.tried.contains(upstream_model_id) {
        return Ok(None);
    }
    let capabilities =
        resolve_kiro_runtime_capabilities(route, route_store, upstream_model_id, rpm_limiter)
            .await?;
    if capabilities.suspension.is_some()
        || (capabilities.catalog_available
            && capabilities
                .model
                .as_ref()
                .is_none_or(|m| !super::kiro_capabilities::consent_granted(m)))
    {
        return Err(format!(
            "configured Kiro policy fallback model `{upstream_model_id}` unavailable on this \
             account"
        ));
    }
    let (payload, mut execution) = capabilities
        .prepare_reasoning(
            &payload,
            plan.implicit_model_effort.as_deref(),
            conversion.canonical.clone(),
        )
        .map_err(|message| {
            format!("configured Kiro policy fallback effort is invalid: {message}")
        })?;
    let mut conversation_state = generate::project(
        &execution.conversation,
        execution.system_field,
        execution.thinking_prefix.as_deref(),
    );
    let system_prompt = execution
        .system_field
        .then_some(conversion.canonical.instructions.as_deref())
        .flatten();
    let compacted_input_tokens = if plan.context_compaction_enabled || sol_context::applies(&execution.conversation.model) {
        let (report, _) = compact_native_kiro_request(
            &mut conversation_state,
            &payload,
            &capabilities,
            route.compact_trigger_tokens,
            &mut execution,
        )?;
        let failed = report["outcome"] == "cannot_fit";
        let count = report["after"]["estimated_input_tokens"]
            .as_u64()
            .unwrap_or(0)
            .min(i32::MAX as u64) as i32;
        record_budget_compaction(usage_meta, report);
        if failed {
            usage_meta.capture_error_class("kiro_context_compaction_cannot_fit");
            return Err("Prompt is too long: protected content cannot fit the fallback model \
                        context window after automatic budget compaction. Please compact the \
                        conversation."
                .into());
        }
        Some(count)
    } else {
        None
    };
    let mut cache_ctx = build_kiro_cache_context(
        route,
        &conversation_state,
        cache_simulator,
        system_prompt,
    )
    .map_err(|err| format!("Kiro cache configuration is invalid: {err}"))?;
    cache_ctx.credit_floor_burst = usage_meta
        .kiro_level_retries
        .credit_floor_burst
        .get()
        .cloned();
    cache_ctx.system_prompt_token_offset = plan
        .model_registry
        .resolve(if choice.reason == "configured" {&plan.configured_model} else {&model})
        .map(|model| model.system_prompt_token_offset_policy())
        .unwrap_or_default();

    let client_tool_result_count = conversation_state
        .current_message
        .user_input_message
        .user_input_message_context
        .tool_results
        .len();
    super::kiro_model::record_kiro_reasoning_fields(
        &payload,
        &execution,
        usage_meta,
    );
    let request_body = execution.compile(route.profile_arn.as_deref())
    .map_err(|_| "failed to encode Kiro policy fallback request".to_string())?;
    let thinking_enabled = payload
        .thinking
        .as_ref()
        .is_some_and(|thinking| thinking.exposes_anthropic_thinking());
    let hidden_thinking_enabled = payload
        .thinking
        .as_ref()
        .is_some_and(|thinking| thinking.is_enabled() && !thinking.exposes_anthropic_thinking());
    let previous = plan
        .tried
        .last()
        .unwrap_or(&plan.source_upstream_model)
        .clone();
    plan.tried.push(upstream_model_id.clone());
    Ok(Some(KiroPolicyFallbackRequest {
        switch_index:plan.tried.len(),
        switch_limit,
        selection:choice.reason,
        configured_skip:choice.skipped,
        compacted_input_tokens,
        client_tool_result_count,
        source_model: plan.source_model.clone(),
        source_upstream_model: previous,
        configured_model: plan.configured_model.clone(),
        model,
        upstream_request_body: request_body,
        cache_ctx,
        thinking_enabled,
        hidden_thinking_enabled,
        tool_name_map: conversion.tool_name_map,
        structured_output_tool_name: conversion.structured_output_tool_name,
        empty_response_retry_enabled: capabilities.empty_response_retry_enabled,
        truncated_response_retry_enabled: capabilities.truncated_response_retry_enabled,
        stream_error_retry_enabled: capabilities.stream_error_retry_enabled,
    }))
}

enum KiroDispatchOutcome {
    Response(Response),
    Admitted(Box<Request<Body>>),
}

pub async fn dispatch_kiro_proxy(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
    if llm_access_core::routes::canonical_kiro_path(request.uri().path()) == "/v1/models" {
        if request.method() == Method::GET {
            return match super::kiro_capabilities::public_models(&key, &deps).await {
                Ok(models) => axum::Json(models).into_response(),
                Err(error) => {
                    tracing::warn!(error = %error, "Kiro model discovery failed");
                    kiro_json_error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "api_error",
                        "model discovery failed",
                    )
                },
            };
        }
        return kiro_json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "invalid_request_error",
            "unsupported method",
        );
    }
    let graph_entry = request
        .extensions()
        .get::<super::request_fallback::kiro::GraphEntry>()
        .is_some();
    // Detect the client side query before either the native or direct channel
    // can forward it. Authentication has already happened in provider_entry;
    // the inner path still applies gateway moderation and source-key limits.
    let request = if request.method() == Method::POST
        && normalized_kiro_messages_path(request.uri().path()).is_some()
    {
        let (mut parts, body) = request.into_parts();
        let body = match to_bytes(body, MAX_PROVIDER_PROXY_BODY_BYTES).await {
            Ok(body) => body,
            Err(_) => {
                return kiro_json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "request body is too large",
                );
            },
        };
        let marker = b"You are a security monitor for autonomous AI coding agents.";
        if body.windows(marker.len()).any(|window| window == marker) {
            if let Ok(payload) = serde_json::from_slice::<MessagesRequest>(&body) {
                if let Some(reply) = super::kiro_claude_auto::detect(&parts.headers, &payload) {
                    parts.extensions.insert(reply);
                }
            }
        }
        Request::from_parts(parts, Body::from(body))
    } else {
        request
    };
    let claude_auto = request
        .extensions()
        .get::<super::kiro_claude_auto::AutoModeProtocol>()
        .is_some();
    // Direct channels can invoke nested moderation. Keep their futures outside
    // the native preprocessing state, as with the admitted graph handoff below.
    let sol_attempt = request
        .extensions()
        .get::<super::request_fallback::AutomaticRequest>()
        .is_some_and(|attempt| attempt.sol.is_some());
    let (request, snapshot_preamble) = if graph_entry || claude_auto || sol_attempt {
        (request, Default::default())
    } else {
        match Box::pin(maybe_dispatch_anthropic_upstream_pool(key.clone(), request, deps.clone()))
            .await
        {
            AnthropicUpstreamDispatchOutcome::Handled(response) => return response,
            AnthropicUpstreamDispatchOutcome::Fallback(fallback) => {
                (fallback.request, fallback.kiro_snapshot_timing)
            },
        }
    };
    let outcome =
        Box::pin(dispatch_kiro_inner(key.clone(), request, deps.clone(), snapshot_preamble)).await;
    match outcome {
        KiroDispatchOutcome::Response(response) => response,
        KiroDispatchOutcome::Admitted(request) => {
            Box::pin(super::request_fallback::dispatch_kiro_proxy(key, *request, deps)).await
        },
    }
}

async fn dispatch_kiro_inner(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
    snapshot_preamble: llm_access_core::store::KiroRouteResolveTiming,
) -> KiroDispatchOutcome {
    let graph_entry = request
        .extensions()
        .get::<super::request_fallback::kiro::GraphEntry>()
        .is_some();
    let automatic = request
        .extensions()
        .get::<super::request_fallback::AutomaticRequest>()
        .cloned();
    let claude_auto = request
        .extensions()
        .get::<super::kiro_claude_auto::AutoModeProtocol>()
        .copied();
    if let Some(automatic) = &automatic {
        automatic
            .stopped
            .store(true, std::sync::atomic::Ordering::Release);
    }
    let guard_deps = deps.clone();
    let ProviderDispatchDeps {
        route_store,
        control_store,
        geoip,
        admin_config_store,
        kiro_cache_simulator,
        kiro_credit_floor_bursts,
        rpm_limiter,
        kiro_request_scheduler,
        kiro_session_affinity,
        kiro_latency_ranker,
        request_activity,
        moderation_gate,
        kiro_model_registry,
        ..
    } = deps;
    let runtime_config = match admin_config_store.get_admin_runtime_config().await {
        Ok(config) => {
            kiro_refresh::configure_refresh_concurrency(
                config.kiro_auth_refresh_max_concurrency,
                config.kiro_auth_refresh_per_proxy_max_concurrency,
            );
            config
        },
        Err(_) => {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "runtime config store error",
            ));
        },
    };
    let account_attempt_limit = usize::try_from(runtime_config.account_failure_retry_limit)
        .unwrap_or(usize::MAX)
        .max(1);
    let mut usage_meta = ProviderUsageMetadata::from_request_parts(
        request.method(),
        request.uri(),
        request.headers(),
        &geoip,
    )
    .await
    .with_request_activity(Arc::clone(&request_activity), &key.key_id);
    if let Some(automatic) = &automatic {
        usage_meta.protocol_trace = automatic.protocol_trace.at(automatic.chain.attempt);
        usage_meta.kiro_level_retries = automatic.kiro_level_retries.clone();
        merge_routing_diagnostics_json(&mut usage_meta, &automatic.diagnostics.to_string());
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "request_chain":automatic.chain,
                "kiro_key_route":{"mode":"native_pool", "fallback_enabled":automatic.next_layer_available},
                "pool_retry":{"next_layer_available":automatic.next_layer_available},
            })
            .to_string(),
        );
    }
    usage_meta
        .kiro_level_retries
        .credit_floor_burst
        .get_or_init(|| kiro_credit_floor_bursts.request(key.key_id.clone()));
    usage_meta
        .kiro_level_retries
        .track_quota(&kiro_request_scheduler);
    let mut thinking_guard_diagnostics = request
        .extensions()
        .get::<super::KiroThinkingGuardDiagnostics>()
        .cloned();
    if let Some(diagnostics) = thinking_guard_diagnostics.as_ref() {
        merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.json);
    }
    // Candidate load only. Permit wait is
    // `select_kiro_route_with_account_permit`.
    let (mut routes, admission_only) = match route_store.resolve_kiro_route_candidates(&key).await {
        Ok(mut report) => {
            let mut timing = report.timing;
            // Another request may have received a 402 since the snapshot.
            let before = report.routes.len();
            let mut skipped = None;
            report.routes.retain(|route| {
                if super::route_selection::credit_available(route, &kiro_request_scheduler) {
                    return true;
                }
                skipped.get_or_insert_with(|| route.clone().into_admission_policy());
                false
            });
            timing.credit_skipped_count += (before - report.routes.len()) as u64;
            timing.candidate_count = report.routes.len() as u64;
            timing.merge_snapshot_preamble(&snapshot_preamble);
            usage_meta.record_route_resolve(&timing);
            (report.routes, report.admission_only.or(skipped))
        },
        Err(_) => {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "route resolution failed",
            ));
        },
    };
    let sol_pool = automatic
        .as_ref()
        .and_then(|request| request.sol.as_deref());
    if let Some(pool) = sol_pool {
        routes.retain(|route| pool.permits(route));
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "sol_authorized_accounts": routes.len(),
                "effective_model": super::review_pool::SOL_MODEL,
            })
            .to_string(),
        );
        if routes.is_empty() {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "No eligible Sol account for this key",
            ));
        }
    }
    if let Some(automatic) = &automatic {
        let mut candidates = automatic.pool.candidates.lock();
        if candidates.is_empty() {
            candidates.extend(routes.iter().map(|route| route.routing_identity.clone()));
        }
        let visited = automatic.pool.visited.lock();
        routes.retain(|route| {
            candidates.contains(&route.routing_identity)
                && !visited.contains(&route.routing_identity)
        });
    }
    let rpm_started = Instant::now();
    normalize_kiro_limits(&mut routes);
    usage_meta.rpm_normalize_ms = Some(clamp_duration_ms(rpm_started.elapsed()));
    let Some(key_policy) = routes.first().or(admission_only.as_deref()) else {
        return KiroDispatchOutcome::Response(kiro_json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "route is not configured",
        ));
    };
    if let Some(automatic) = &automatic {
        merge_routing_diagnostics_json(&mut usage_meta, &serde_json::json!({
            "kiro_key_route":{"mode":"native_pool", "fallback_enabled":automatic.next_layer_available, "capture_success_details":key_policy.full_request_logging_enabled},
        }).to_string());
    }
    let Some(public_path) = normalized_kiro_messages_path(request.uri().path()) else {
        return KiroDispatchOutcome::Response(kiro_json_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "unsupported endpoint",
        ));
    };
    usage_meta.request_url = external_origin(request.headers())
        .map(|origin| format!("{origin}/api/kiro-gateway{public_path}"))
        .unwrap_or_else(|| format!("/api/kiro-gateway{public_path}"));
    if request.method() != Method::POST {
        return KiroDispatchOutcome::Response(kiro_json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "invalid_request_error",
            "unsupported method",
        ));
    }
    let request_method = request.method().clone();
    let request_uri = request.uri().clone();
    let request_version = request.version();
    let mut request_headers = request.headers().clone();
    let moderation_fallback_hop = is_moderation_fallback_hop(&request_headers);
    let (parts, request_body) = request.into_parts();
    let graph_parts = graph_entry.then(|| parts.clone());
    let request = Request::from_parts(parts, request_body);
    let body_read_started = Instant::now();
    let body = match to_bytes(request.into_body(), MAX_PROVIDER_PROXY_BODY_BYTES).await {
        Ok(body) => body,
        Err(_) => {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "request body is too large",
            ));
        },
    };
    usage_meta =
        usage_meta.with_request_body(&body, clamp_duration_ms(body_read_started.elapsed()));
    let parse_started = Instant::now();
    let mut payload = match serde_json::from_slice::<MessagesRequest>(&body) {
        Ok(payload) => payload,
        Err(err) => {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &format!("failed to parse request JSON: {err}"),
            ));
        },
    };
    apply_kiro_session_envelope(&mut payload, &body);
    usage_meta.mark_pre_handler_done(clamp_duration_ms(parse_started.elapsed()));
    usage_meta.last_message_content = extract_last_message_from_kiro_messages(&payload);
    let requested_model = payload.model.clone();
    // Keep the client payload for Thinking Guard before model mapping, media
    // rewriting, role normalization, or request-profile prompt injection. In
    // particular, Anthropic-compatible clients may append a dynamic `system`
    // message after the latest user turn; normalization converts that message
    // into a user turn and must not make it the text inspected by the guard.
    let thinking_guard_payload =
        super::kiro_thinking_guard::public_guard_payload(&payload, &requested_model);
    let sol = sol_pool.is_some();
    let managed_model = kiro_model_registry.resolve(if sol {
        super::review_pool::SOL_MODEL
    } else {
        &requested_model
    });
    if managed_model.as_ref().is_some_and(|model| !model.enabled) {
        return KiroDispatchOutcome::Response(kiro_json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            &format!("model `{requested_model}` is disabled"),
        ));
    }
    let authoritative_model_profile = sol || managed_model
        .as_ref()
        .is_some_and(|model| model.authoritative_target);
    if sol {
        // This terminal pool is authorized for exactly one concrete ID. No
        // public aliases or per-key mappings can redirect this attempt.
        payload.model = super::review_pool::SOL_MODEL.to_owned();
    } else if let Some(model) = managed_model
        .as_ref()
        .filter(|_| authoritative_model_profile)
    {
        payload.model.clone_from(&model.target_model_id);
    } else if let Err(err) = apply_kiro_model_mapping(&key_policy.model_name_map_json, &mut payload)
    {
        return KiroDispatchOutcome::Response(kiro_json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "api_error",
            &format!("Kiro model mapping configuration is invalid: {err}"),
        ));
    }
    let explicit_key_mapping = payload.model != requested_model;
    // Only normalize the lookup. Usage, review, family routing and responses
    // retain the client's spelling. Explicit model mappings retain priority.
    if !authoritative_model_profile && payload.model == requested_model {
        if let Some(model) = managed_model.as_ref().filter(|m| m.upstream) {
            payload.model.clone_from(&model.model_id);
        } else if let Some(id) = decimal_claude_alias(&payload.model) {
            payload.model = id;
        }
    }
    let implicit_model_effort = resolve_kiro_request_thinking(
        &mut payload,
        &requested_model,
        key.reasoning_mode,
        key.reasoning_effort,
    );
    let mut effective_model = payload.model.clone();
    let mut request_profile = managed_model.as_ref().and_then(|model| {
        (model.overridden || !model.builtin).then(|| KiroRequestProfile {
            upstream_model_id: None,
            system_prompt: model.system_prompt.clone(),
            public_model_id: Some(model.model_id.clone()),
            public_model_name: Some(model.display_name.clone()),
        })
    });
    if let Some(model) = managed_model
        .as_ref()
        .filter(|model| model.overridden || !model.builtin)
    {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "requested_model": requested_model,
                "effective_model": effective_model,
                "model_profile": model.model_id,
                "model_profile_prompt_sha256": model.system_prompt_sha256(),
            })
            .to_string(),
        );
    }
    let preference_model = if authoritative_model_profile {
        effective_model.as_str()
    } else {
        requested_model.as_str()
    };
    let mut model_group_preferred_account_names =
        kiro_model_group_preferred_account_names_for_model(&routes, preference_model);
    let route_mcp_web_search = !sol && websearch::should_route_mcp_web_search(&payload);
    let continued_session = automatic
        .as_ref()
        .and_then(|automatic| automatic.kiro_session.lock().clone());
    let resolved_session = if let Some(continued) = continued_session {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({"kiro_session":continued.diagnostics}).to_string(),
        );
        continued.identity
    } else {
        let identity = super::kiro_session_affinity::identity::resolve(
            &kiro_session_affinity,
            &key.key_id,
            &request_headers,
            &payload,
            request_profile.as_ref(),
            &mut usage_meta,
        )
        .await;
        if let Some(automatic) = &automatic {
            let diagnostics = usage_meta
                .routing_diagnostics_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                .and_then(|mut value| value.as_object_mut()?.remove("kiro_session"))
                .unwrap_or_else(|| serde_json::json!({}));
            *automatic.kiro_session.lock() = Some(super::request_fallback::KiroRequestSession {
                identity: identity.clone(),
                diagnostics,
            });
        }
        identity
    };
    // Carry identity through internal stream retries and graph adapters. Body
    // metadata also covers IDs that HTTP header values cannot represent.
    if let Ok(value) = header::HeaderValue::from_str(&resolved_session.conversation_id) {
        request_headers.insert("x-kiro-conversation-id", value);
    }
    if let Ok(value) = header::HeaderValue::from_str(&resolved_session.root_conversation_id) {
        request_headers.insert("x-kiro-root-conversation-id", value);
    }
    {
        let metadata = payload.metadata.get_or_insert_default();
        metadata.kiro_conversation_id = Some(resolved_session.conversation_id.clone());
        metadata.kiro_root_conversation_id = Some(resolved_session.root_conversation_id.clone());
    }
    let moderation_session_id = super::kiro_model::kiro_moderation_session_id(&resolved_session);
    let affinity_session_id = kiro_affinity_session_id(&resolved_session).map(str::to_string);
    // Route-selected flow:
    //   authenticated key -> Kiro route -> per-key moderation switch
    //                                \-> global keyword/session gate
    // The switch stays on the route; the global gate keeps only keyword/session
    // snapshot state.
    let moderation_screening = screen_kiro_moderation(
        key_policy.moderation_enabled,
        &moderation_gate,
        ModerationRequest {
            provider: MODERATION_PROVIDER_KIRO,
            key: &key,
            session_id: moderation_session_id,
            endpoint: public_path,
            model: &effective_model,
            headers: &request_headers,
            body: &body,
            client_ip: &usage_meta.client_ip,
        },
        super::request_usage::original_for_moderation().as_deref(),
        || moderation_text_for_kiro(&payload),
    ).await;
    if !moderation_fallback_hop {
        let audit = moderation_screening.kiro_audit(key_policy.moderation_enabled, &moderation_gate, moderation_session_id);
        merge_routing_diagnostics_json(&mut usage_meta, &audit.to_string());
    }
    let liftgate = automatic
        .as_ref()
        .map(|a| a.liftgate.clone())
        .unwrap_or_default();
    match liftgate.review_entry(moderation_screening, &key, &body, &guard_deps).await
    {
        ContentGate::Allow { diagnostics, approval } => {
            liftgate.screened(key_policy.moderation_enabled && !moderation_fallback_hop,
                approval, diagnostics.as_ref());
            if let Some(diagnostics) = diagnostics {
                merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            }
        },
        ContentGate::Block {
            review_id,
            diagnostics,
            source,
        } => {
            let mut diagnostics = diagnostics;
            let config = if sol {
                Err("sol_pool")
            } else if moderation_fallback_hop {
                Err("nested_hop")
            } else {
                Ok(&runtime_config)
            };
            if let Some(fallback_config) = ModerationFallbackConfig::for_block(
                config, &key, &requested_model, source, &mut diagnostics,
            ) {
                return KiroDispatchOutcome::Response(
                    dispatch_kiro_review_fallback(KiroReviewFallbackInput {
                        key: &key,
                        route: key_policy,
                        endpoint: public_path,
                        query: request_uri.query(),
                        headers: &request_headers,
                        body: &body,
                        original_model: &requested_model,
                        review_id: &review_id,
                        review_diagnostics: diagnostics.as_ref(),
                        fallback_config,
                        usage_meta,
                        deps: &guard_deps,
                    })
                    .await,
                );
            }
            if let Some(diagnostics) = diagnostics.as_ref() {
                merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            }
            let message = source.capture_rejection(&review_id, moderation_session_id, &mut usage_meta);
            capture_client_request_body_json(&mut usage_meta, &body);
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: key_policy,
                endpoint: public_path,
                model: &requested_model,
                status: StatusCode::FORBIDDEN,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::FORBIDDEN,
                "permission_error",
                &message,
            ));
        },
        ContentGate::ReviewFailed {
            review_id,
            failure,
            diagnostics,
        } => {
            let status = failure.status();
            merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            let message = format!("moderation review {review_id} failed: {}", failure.message);
            capture_client_request_body_json(&mut usage_meta, &body);
            capture_error_message(&mut usage_meta, &message);
            usage_meta.capture_error_class(failure.kind);
            if let Some(response) = &failure.terminal_response {
                capture_response_body(&mut usage_meta, &response.public_body());
            }
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: key_policy,
                endpoint: public_path,
                model: &requested_model,
                status,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(failure.terminal_response.map_or_else(
                || {
                    kiro_json_error(
                        status,
                        "api_error",
                        super::structured_review::PUBLIC_REVIEW_ERROR_MESSAGE,
                    )
                },
                |response| response.into_response(),
            ));
        },
    }
    if let Some(reply) = claude_auto.filter(|_| key.kiro_claude_auto_approve_enabled) {
        let _permit = match super::request_fallback::kiro::acquire_permit(
            &key,
            key_policy,
            automatic.as_ref(),
            &guard_deps,
        ) {
            Ok(permit) => permit,
            Err(response) => return KiroDispatchOutcome::Response(response),
        };
        let input_tokens =
            match crate::kiro::count_request_tokens(&kiro_model_registry, CountTokensRequest {
                model: requested_model.clone(),
                messages: payload.messages.clone(),
                system: payload.system.clone(),
                tools: payload.tools.clone(),
            }) {
                Ok(tokens) => tokens,
                Err(message) => {
                    return KiroDispatchOutcome::Response(kiro_json_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        &message,
                    ));
                },
            };
        let output_tokens = token::count_tokens(reply.text()).min(i32::MAX as u64) as i32;
        let (usage, response_usage) = match super::kiro_usage::build_local_kiro_usage(
            key_policy,
            &effective_model,
            input_tokens,
            output_tokens,
        ) {
            Ok(usage) => usage,
            Err(_) => {
                return KiroDispatchOutcome::Response(kiro_json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    "Kiro cache policy configuration is invalid",
                ));
            },
        };
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "special_request_type":"claude_code_auto_mode",
                "claude_code_auto_mode":{
                    "action":"allow", "protocol":reply.protocol(),
                    "synthetic_response":true, "upstream_called":false,
                    "usage_source":"local_token_estimate",
                    "estimated_input_tokens":input_tokens,
                    "estimated_output_tokens":output_tokens,
                    "cache_estimation_enabled":key_policy.cache_estimation_enabled,
                    "cache_hit_source":"key_policy"
                }
            })
            .to_string(),
        );
        let event = llm_access_core::usage::UsageEvent {
            input_uncached_tokens: i64::from(usage.input_uncached_tokens),
            input_cached_tokens: i64::from(usage.input_cached_tokens),
            output_tokens: i64::from(usage.output_tokens),
            credit_usage: Some("0".into()),
            usage_missing: false,
            credit_usage_missing: false,
            ..super::kiro_usage::kiro_usage_event_from_meta(
                &key,
                None,
                public_path,
                Some(requested_model.clone()),
                StatusCode::OK,
                &usage_meta,
            )
        };
        if let Err(err) = control_store.apply_usage_rollup_owned(event).await {
            tracing::warn!(key_id = %key.key_id, error = %err,
                "failed to record local Claude Code auto-mode usage");
        }
        return KiroDispatchOutcome::Response(reply.response(
            &requested_model,
            payload.stream,
            response_usage,
        ));
    }
    if let Some(protocol) = claude_auto {
        usage_meta.kiro_classifier_request = true;
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "special_request_type":"claude_code_auto_mode",
                "claude_code_auto_mode":{
                    "protocol":protocol.protocol(), "synthetic_response":false,
                    "usage_source":"upstream_or_local_estimate", "action":"request_real_judgment"
                }
            })
            .to_string(),
        );
    }
    let hosted_search =
        match super::kiro_hosted_search::prepare(&mut payload, &body, route_mcp_web_search) {
            Ok(plan) => plan,
            Err(message) => {
                let status = StatusCode::SERVICE_UNAVAILABLE;
                capture_client_request_body_json(&mut usage_meta, &body);
                record_kiro_pre_dispatch_failure_response(
                    KiroPreDispatchFailureRecord {
                        control_store: control_store.as_ref(),
                        key: &key,
                        endpoint: public_path,
                        model: Some(&requested_model),
                        status,
                        meta: &mut usage_meta,
                    },
                    "kiro_hosted_web_search_unsupported",
                    &message,
                )
                .await;
                return KiroDispatchOutcome::Response(kiro_json_error(
                    status,
                    "api_error",
                    &message,
                ));
            },
        };
    super::kiro_media::normalize_network_image_aliases(&mut payload);
    if key_policy.remote_media_resolution_enabled {
        if let Err(err) = resolve_kiro_remote_media_sources(&mut payload).await {
            let message = err.to_string();
            let response =
                kiro_json_error(StatusCode::BAD_REQUEST, "invalid_request_error", &message);
            capture_error_message(&mut usage_meta, &message);
            capture_error_body(
                &mut usage_meta,
                &anthropic_json_error_body("invalid_request_error", &message),
            );
            capture_client_request_body_json(&mut usage_meta, &body);
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: key_policy,
                endpoint: public_path,
                model: &effective_model,
                status: StatusCode::BAD_REQUEST,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(response);
        }
    } else {
        let removed_sources = strip_kiro_remote_media_sources(&mut payload);
        if !removed_sources.is_empty() {
            tracing::warn!(
                key_id = %key.key_id,
                key_name = %key.key_name,
                endpoint = %public_path,
                request_url = %usage_meta.request_url,
                model = %effective_model,
                removed_remote_media_sources = removed_sources.len(),
                removed_remote_media_details = ?removed_sources,
                "kiro remote media sources were stripped because key remote media resolution is disabled"
            );
        }
    }
    let pinned_upstream = if sol {
        Some(super::review_pool::SOL_MODEL.to_owned())
    } else {
        kiro_model_registry.upstream_model_id(&effective_model)
    };
    let mut normalized = match normalize_and_validate_kiro_request(
        &payload,
        key_policy.request_validation_enabled,
        pinned_upstream.as_deref(),
    )
    .await
    {
        Ok(normalized) => normalized,
        Err(err) => {
            let message = err.to_string();
            let response = kiro_conversion_error_response(err);
            capture_error_message(&mut usage_meta, &message);
            capture_error_body(
                &mut usage_meta,
                &anthropic_json_error_body("invalid_request_error", &message),
            );
            capture_client_request_body_json(&mut usage_meta, &body);
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: key_policy,
                endpoint: public_path,
                model: &effective_model,
                status: StatusCode::BAD_REQUEST,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(response);
        },
    };
    if let Some(mut parts) = graph_parts {
        let permit = match super::request_fallback::kiro::admit(
            &key,
            key_policy,
            automatic.as_ref(),
            super::kiro_thinking_guard::KiroThinkingGuardInput {
                payload: &thinking_guard_payload,
                meta: &usage_meta,
                uri: &request_uri,
                headers: &request_headers,
                body: &body,
            },
            &mut thinking_guard_diagnostics,
            &guard_deps,
        )
        .await
        {
            Ok(permit) => permit,
            Err(response) => return KiroDispatchOutcome::Response(response),
        };
        parts
            .extensions
            .remove::<super::request_fallback::kiro::GraphEntry>();
        if let Some(diagnostics) = thinking_guard_diagnostics {
            parts.extensions.insert(diagnostics);
        }
        let mut diagnostics = usage_meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .unwrap_or_else(|| serde_json::json!({}));
        diagnostics["kiro_key_route"] =
            serde_json::json!({"capture_success_details":key_policy.full_request_logging_enabled});
        parts
            .extensions
            .insert(super::request_fallback::kiro::GraphAdmitted {
                liftgate: liftgate.clone(),
                session: super::request_fallback::KiroRequestSession {
                    identity: resolved_session.clone(),
                    diagnostics: diagnostics["kiro_session"].clone(),
                },
                permit,
                diagnostics,
            });
        if parts.extensions.get::<super::liftgate::Continuation>().is_some()
            || parts.extensions.get::<super::request_fallback::Hint>().is_some() {
            // Preserve the same service scope, request and approval digest
            // used by the original implicit Kiro -> Liftgate handoff.
            return KiroDispatchOutcome::Admitted(Box::new(Request::from_parts(parts,Body::from(body))));
        }
        parts.headers = request_headers.clone();
        let mut graph_body: serde_json::Value =
            serde_json::from_slice(&body).expect("validated request JSON");
        let metadata = graph_body
            .as_object_mut()
            .expect("request object")
            .entry("metadata")
            .or_insert_with(|| serde_json::json!({}));
        if !metadata.is_object() {
            *metadata = serde_json::json!({});
        }
        metadata["kiro:conversation_id"] = serde_json::json!(resolved_session.conversation_id);
        metadata["kiro:root_conversation_id"] =
            serde_json::json!(resolved_session.root_conversation_id);
        let admitted = graph_body.to_string();
        liftgate.graph_envelope(&body, admitted.as_bytes());
        return KiroDispatchOutcome::Admitted(Box::new(Request::from_parts(
            parts,
            Body::from(admitted),
        )));
    }
    if normalized.image_preprocessing.image_count > 0 {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "kiro_image_preprocessing": normalized.image_preprocessing
            })
            .to_string(),
        );
    }
    if !normalized.tool_use_id_rewrites.is_empty() {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "kiro_tool_use_id_normalization": {
                    "rewrite_count": normalized.tool_use_id_rewrites.len(),
                    "rewritten_tool_result_count": normalized.tool_use_id_rewrites.iter()
                        .map(|rewrite| rewrite.rewritten_tool_result_count).sum::<usize>(),
                    "original_max_id_bytes": normalized.tool_use_id_rewrites.iter()
                        .map(|rewrite| rewrite.original_tool_use_id.len()).max(),
                    "rewritten_max_id_bytes": normalized.tool_use_id_rewrites.iter()
                        .map(|rewrite| rewrite.rewritten_tool_use_id.len()).max(),
                }
            })
            .to_string(),
        );
    }
    if !normalized.normalization_events.is_empty() {
        merge_routing_diagnostics_json(&mut usage_meta, &serde_json::json!({
            "kiro_request_normalization": {
                "input_message_count": payload.messages.len(),
                "retained_message_count": normalized.request.messages.len(),
                "event_count": normalized.normalization_events.len(),
                "events": normalized.normalization_events.iter().take(128).map(|event| serde_json::json!({
                    "message_index": event.message_index, "role": event.role,
                    "content_block_index": event.content_block_index, "block_type": event.block_type,
                    "action": event.action, "reason": event.reason,
                })).collect::<Vec<_>>(),
                "events_truncated": normalized.normalization_events.len() > 128,
            }
        }).to_string());
    }
    payload.clone_from(&normalized.request);
    let mut token_system = payload.system.clone().unwrap_or_default();
    if let Some(prompt) = request_profile
        .as_ref()
        .and_then(|profile| profile.system_prompt.as_ref())
    {
        token_system.push(SystemMessage {
            text: prompt.clone(),
        });
    }
    let request_input_tokens = token::count_all_tokens(
        &payload.model,
        (!token_system.is_empty()).then_some(token_system.as_slice()),
        &payload.messages,
        payload.tools.as_deref(),
    ) as i32;
    if route_mcp_web_search {
        if key.kiro_context_compaction_enabled {
            merge_routing_diagnostics_json(&mut usage_meta, &serde_json::json!({
                "kiro_context_compaction": {"version": 1, "outcome": "not_applicable", "reason": "search_only_mcp", "summary_model_calls": 0}
            }).to_string());
        }
        if let Some(prompt) = request_profile
            .as_ref()
            .and_then(|profile| profile.system_prompt.as_ref())
        {
            payload
                .system
                .get_or_insert_with(Vec::new)
                .push(SystemMessage {
                    text: prompt.clone(),
                });
        }
        // Proactive auto-compaction gate (websearch path): this branch performs
        // no anchor-based recovery, so it gates on the local request estimate
        // only. The main path below uses the contextUsage-accurate gate.
        // Trigger comes from PG runtime config (route.compact_trigger_tokens; 0
        // = off).
        let trigger = key_policy.compact_trigger_tokens;
        if trigger > 0
            && (request_input_tokens as u64) >= trigger
            && !request_is_compaction_summary(&payload)
        {
            let trigger_i32 = trigger.min(i32::MAX as u64) as i32;
            let message = kiro_proactive_compact_message(request_input_tokens, trigger_i32);
            tracing::info!(
                key_id = %key.key_id,
                key_name = %key.key_name,
                endpoint = %public_path,
                model = %effective_model,
                request_input_tokens,
                trigger,
                "proactively returning prompt-too-long to trigger client compaction (websearch)"
            );
            capture_error_message(&mut usage_meta, &message);
            capture_error_body(
                &mut usage_meta,
                &anthropic_json_error_body("invalid_request_error", &message),
            );
            capture_client_request_body_json(&mut usage_meta, &body);
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: key_policy,
                endpoint: public_path,
                model: &effective_model,
                status: StatusCode::PAYLOAD_TOO_LARGE,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(kiro_proactive_compact_response(
                request_input_tokens,
                trigger_i32,
            ));
        }
        if key_policy.full_request_logging_enabled {
            capture_client_request_body_json(&mut usage_meta, &body);
        }
        let Some(query) = websearch::extract_search_query(&payload) else {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "Unable to extract web search query from messages.",
            ));
        };
        let key_permit = match super::request_fallback::kiro::admit(
            &key,
            key_policy,
            automatic.as_ref(),
            super::kiro_thinking_guard::KiroThinkingGuardInput {
                payload: &thinking_guard_payload,
                meta: &usage_meta,
                uri: &request_uri,
                headers: &request_headers,
                body: &body,
            },
            &mut thinking_guard_diagnostics,
            &guard_deps,
        )
        .await
        {
            Ok(permit) => permit,
            Err(response) => return KiroDispatchOutcome::Response(response),
        };
        if let Some(diagnostics) = &thinking_guard_diagnostics {
            merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.json);
        }
        if routes.is_empty() {
            return no_credit_failure(control_store.as_ref(), &key, public_path, &effective_model, &mut usage_meta).await;
        }
        return KiroDispatchOutcome::Response(
            dispatch_kiro_websearch(KiroWebsearchDispatch {
                key,
                payload,
                query,
                routes,
                control_store,
                route_store,
                rpm_limiter,
                kiro_request_scheduler,
                kiro_session_affinity,
                kiro_latency_ranker,
                affinity_session_id,
                model_group_preferred_account_names,
                request_input_tokens,
                account_attempt_limit,
                usage_meta,
                key_permit,
            })
            .await,
        );
    }
    // Synced models normally route by exact ID. The global catalog can
    // outlive the last eligible account, so consult the key's own pool for
    // supported Opus/Fable aliases with opt-in model fallback as well.
    let synced_model = sol || kiro_model_registry.is_upstream_model(&effective_model);
    let native_model = synced_model || map_model(&effective_model).is_none();
    let decimal = decimal_claude_alias(&effective_model);
    let base = decimal.as_deref().map_or(effective_model.as_str(), |id| {
        model_effort_alias(id)
            .map_or_else(|| id.strip_suffix("-thinking").unwrap_or(id), |(base, _)| base)
    });
    let business_pool = key.fallback.review_pool.is_none()
        && runtime_config.kiro_review_key_id.as_deref().map(str::trim) != Some(key.key_id.as_str())
        && !sol
        && !moderation_fallback_hop
        && !usage_meta.kiro_classifier_request;
    let prefer_opus = key_policy.policy_fallback_enabled
        && business_pool
        && !authoritative_model_profile
        && managed_model.as_ref().is_none_or(|m| !m.overridden)
        && (base.starts_with("claude-opus-") || base.starts_with("claude-fable-"))
        && decimal.is_some()
        && decimal_claude_alias(&requested_model)
            .is_some_and(|id| id == base || id.starts_with(&format!("{base}-")))
        && !explicit_key_mapping;
    let discovery = native_model && (!synced_model || prefer_opus);
    let mut unlisted_alias = None;
    if discovery {
        let alternative = decimal.as_ref().map(|_| base.replace('.', "-"));
        let report = super::kiro_capabilities::discovery::Search {
            routes: &routes,
            store: route_store.as_ref(),
            scheduler: &kiro_request_scheduler,
            rpm: &rpm_limiter,
            limit: account_attempt_limit,
            registry: &kiro_model_registry,
        }
        .run(base, alternative.as_deref(), prefer_opus)
        .await;
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({
                "kiro_catalog_discovery":report.diagnostics(&effective_model)
            })
            .to_string(),
        );
        if let Some(choice) = report.substitute {
            // This is a selection, not a retry. Keep the client-facing model
            // and session identity, but use the actual ID for IR, accounting,
            // cache hints, capabilities and all subsequent account checks.
            effective_model = choice.model;
            payload.model.clone_from(&effective_model);
            request_profile
                .get_or_insert_with(KiroRequestProfile::default)
                .upstream_model_id = Some(effective_model.clone());
            model_group_preferred_account_names =
                kiro_model_group_preferred_account_names_for_model(&routes, &effective_model)
                    .or(model_group_preferred_account_names);
            merge_routing_diagnostics_json(
                &mut usage_meta,
                &serde_json::json!({
                    "requested_model":requested_model,"effective_model":effective_model,
                })
                .to_string(),
            );
        } else if let Some(id) = report.native_model {
            request_profile
                .get_or_insert_with(KiroRequestProfile::default)
                .upstream_model_id = Some(id);
        } else if synced_model {
            request_profile
                .get_or_insert_with(KiroRequestProfile::default)
                .upstream_model_id = pinned_upstream;
        } else if decimal.is_some()
            && automatic
                .as_ref()
                .is_some_and(|request| request.next_layer_available)
        {
            // Validate the complete IR before allowing the next layer. Never
            // dispatch the unlisted placeholder to Kiro.
            unlisted_alias = Some(KiroRequestProfile {
                upstream_model_id: Some(base.to_owned()),
                ..request_profile.clone().unwrap_or_default()
            });
        }
    } else if synced_model {
        request_profile
            .get_or_insert_with(KiroRequestProfile::default)
            .upstream_model_id = pinned_upstream;
    }
    normalized.request.clone_from(&payload);
    let conversion = lower_kiro_request(
        normalized,
        key_policy.request_validation_enabled,
        resolved_session.clone(),
        unlisted_alias.as_ref().or(request_profile.as_ref()),
    );
    if !sol
        && (matches!(&conversion, Err(ConversionError::UnsupportedModel(_)))
            || (unlisted_alias.is_some() && conversion.is_ok()))
    {
        let mut replay = Request::builder()
            .method(request_method)
            .uri(request_uri.clone())
            .version(request_version)
            .body(Body::from(body.clone()))
            .expect("replayable Kiro request should build");
        *replay.headers_mut() = request_headers.clone();
        if let Some(automatic) = &automatic {
            replay.extensions_mut().insert(automatic.clone());
        }
        if let Some(diagnostics) = &thinking_guard_diagnostics {
            replay.extensions_mut().insert(diagnostics.clone());
        }
        if let Some(response) = dispatch_anthropic_upstream_after_unsupported_kiro_model(
            key.clone(),
            replay,
            guard_deps.clone(),
        )
        .await
        {
            return KiroDispatchOutcome::Response(response);
        }
    }
    let claude_catalog = business_pool
        && conversion.as_ref().is_ok_and(|input| {
            !input.canonical.tools.is_empty()
                && llm_access_core::store::kiro_review::is_claude(&input.canonical.model)
        });
    let conversion = conversion.and_then(|mut input| {
        if let Some(native) = guard_deps.native_tools.as_ref().filter(|_| !claude_catalog) {
            native.bind(&mut input, &payload).map_err(|reason| {
                ConversionError::InvalidRequest(format!(
                    "Kiro tool mapping changed during normalization ({reason})"
                ))
            })?;
        }
        Ok(input)
    });
    let mut conversion = match conversion {
        Ok(conversion) => conversion,
        Err(err) => {
            let message = err.to_string();
            let response = kiro_conversion_error_response(err);
            capture_error_message(&mut usage_meta, &message);
            capture_error_body(
                &mut usage_meta,
                &anthropic_json_error_body("invalid_request_error", &message),
            );
            capture_client_request_body_json(&mut usage_meta, &body);
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: key_policy,
                endpoint: public_path,
                model: &effective_model,
                status: StatusCode::BAD_REQUEST,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(response);
        },
    };
    let upstream_model_id = conversion.canonical.model.clone();
    if sol && upstream_model_id != super::review_pool::SOL_MODEL {
        return KiroDispatchOutcome::Response(kiro_json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "Sol model binding changed",
        ));
    }
    let key_permit = match super::request_fallback::kiro::admit(
        &key,
        key_policy,
        automatic.as_ref(),
        super::kiro_thinking_guard::KiroThinkingGuardInput {
            payload: &thinking_guard_payload,
            meta: &usage_meta,
            uri: &request_uri,
            headers: &request_headers,
            body: &body,
        },
        &mut thinking_guard_diagnostics,
        &guard_deps,
    )
    .await
    {
        Ok(permit) => permit,
        Err(response) => return KiroDispatchOutcome::Response(response),
    };
    if let Some(diagnostics) = &thinking_guard_diagnostics {
        merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.json);
    }
    let can_use_external_refusal_fallback =
        super::kiro_policy::protection::transferable(&thinking_guard_payload);
    if kiro_request_scheduler.refusals.enabled {
        let eligible = can_use_external_refusal_fallback
            && automatic
                .as_ref()
                .is_some_and(|request| request.next_layer_available);
        let Ok((turn, held)) = super::kiro_policy::protection::Turn::prepare(
            &kiro_request_scheduler.refusals,
            &key,
            &resolved_session,
            &thinking_guard_payload,
            eligible,
        ) else {
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "Could not validate Kiro conversation history",
            ));
        };
        if let Some(hit) = held {
            let attempt = automatic.as_ref().filter(|_| eligible).map(|request| {
                super::kiro_policy::KiroRefusalAttempt {
                    id: request.planned_ids.lock()[request.chain.attempt].clone(),
                    attempts: request.kiro_refusals.clone(),
                }
            });
            merge_routing_diagnostics_json(
                &mut usage_meta,
                &serde_json::json!({"kiro_refusal_guard":{
                    "action":"history_skip","prior":hit.hold,"sent":false,"fallback_eligible":eligible,
                    "history_match":{"source":hit.source,"matched_messages":hit.matched,
                        "messages":thinking_guard_payload.messages.len()}
                }})
                .to_string(),
            );
            super::kiro_policy::mark_kiro_turn_refused(&mut usage_meta, attempt.as_ref());
            let message = "Kiro previously refused this history. Revise the request or start a \
                           new conversation.";
            record_kiro_pre_dispatch_failure_response(
                KiroPreDispatchFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    endpoint: public_path,
                    model: Some(&effective_model),
                    status: StatusCode::FORBIDDEN,
                    meta: &mut usage_meta,
                },
                "kiro_refusal_history_held",
                message,
            )
            .await;
            let mut response = kiro_json_error(StatusCode::FORBIDDEN, "permission_error", message);
            response
                .extensions_mut()
                .insert(super::kiro_policy::KiroTurnRefused);
            return KiroDispatchOutcome::Response(response);
        }
        usage_meta.kiro_refusal_turn = Some(turn);
    }
    // A local tool incompatibility must never override an admission, review
    // or history decision. Compile before selecting an account and before
    // hashing the context. The outer fallback still owns the original body.
    if let Some(native) = guard_deps.native_tools.as_ref().filter(|_| claude_catalog) {
        let policy = native.bind_claude(&mut conversion, &payload, hosted_search.is_some());
        let decision = match &policy {
            Ok(receipt) => receipt.clone(),
            Err(reason) => serde_json::json!({
                "version":1, "action":"skip", "sent":false, "reason":reason,
                "declared":payload.tools.as_ref().map_or(0, Vec::len)
            }),
        };
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({"kiro_tool_policy":decision}).to_string(),
        );
        if policy.is_err() {
            let message = "The Kiro Claude pool cannot represent this tool catalog without \
                           changing its contract.";
            let status = StatusCode::SERVICE_UNAVAILABLE;
            record_kiro_pre_dispatch_failure_response(
                KiroPreDispatchFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    endpoint: public_path,
                    model: Some(&effective_model),
                    status,
                    meta: &mut usage_meta,
                },
                "kiro_tool_incompatible",
                message,
            )
            .await;
            return KiroDispatchOutcome::Response(kiro_json_error(status, "api_error", message));
        }
    }
    if routes.is_empty() {
        return no_credit_failure(
            control_store.as_ref(),
            &key,
            public_path,
            &effective_model,
            &mut usage_meta,
        )
        .await;
    }
    if unlisted_alias.is_some() {
        capture_client_request_body_json(&mut usage_meta, &body);
        return unlisted_model_failure(KiroPreDispatchFailureRecord {
            control_store: control_store.as_ref(),
            key: &key,
            endpoint: public_path,
            model: Some(&effective_model),
            status: StatusCode::BAD_REQUEST,
            meta: &mut usage_meta,
        })
        .await;
    }
    // An authoritative refusal closes this native identity immediately.
    // The authorized external chain consumes paired client results as data.
    let policy_fallback = (!kiro_request_scheduler.refusals.enabled && !sol && routes[0].policy_fallback_enabled)
        .then(|| KiroPolicyFallbackPlan {
            tried: Vec::new(),
            tool_bridge: conversion.canonical.tool_bridge.clone(),
            context_compaction_enabled: key.kiro_context_compaction_enabled,
            implicit_model_effort: implicit_model_effort.clone(),
            source_model: effective_model.clone(),
            source_upstream_model: conversion.canonical.model
                .clone(),
            configured_model: routes[0].policy_fallback_model.trim().to_string(),
            payload: payload.clone(),
            resolved_session: resolved_session.clone(),
            request_profile: request_profile.clone(),
            model_registry: kiro_model_registry.clone(),
        });
    usage_meta.kiro_model_fallback_header = policy_fallback.as_ref().map(|plan| {
        format!("0;max={}", super::kiro_policy::alternates::limit(&plan.source_upstream_model))
    });
    let thinking_enabled = payload
        .thinking
        .as_ref()
        .is_some_and(|thinking| thinking.exposes_anthropic_thinking());
    let hidden_thinking_enabled = payload
        .thinking
        .as_ref()
        .is_some_and(|thinking| thinking.is_enabled() && !thinking.exposes_anthropic_thinking());
    if payload.stream
        && hosted_search.is_none()
        // Some managed fallback models require reasoning. An explicit opt-out
        // keeps the native stream under its ordinary upstream deadlines.
        && payload.thinking.as_ref().is_none_or(|thinking| thinking.thinking_type != "disabled")
        && automatic
            .as_ref()
            .is_some_and(|request| request.next_layer_available)
        && key
            .fallback
            .graph
            .as_ref()
            .is_none_or(|graph| graph.continue_after_stream_failure)
    {
        // One budget covers native selection, generation retries, and the
        // stream prelude. Admission and moderation have already succeeded.
        usage_meta
            .kiro_level_retries
            .first_output_deadline
            .get_or_init(|| tokio::time::Instant::now() + KIRO_NATIVE_FIRST_OUTPUT_BUDGET);
    }
    let mut key_permit = Some(key_permit);
    let mut failed_accounts = HashSet::new();
    let cache_hints = super::kiro_cache_routing::CacheHints::from_canonical(&conversion.canonical);
    let mut tried_sol_alternate = false;
    let mut capability_failures = Vec::new();
    let mut last_upstream_rate_limit = None::<Bytes>;
    if kiro_session_affinity
        .remember_root(
            &key.key_id,
            &resolved_session.conversation_id,
            &resolved_session.root_conversation_id,
        )
        .await
        .is_err()
    {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &serde_json::json!({"kiro_session_lineage":{"error":"write_failed"}}).to_string(),
        );
    }
    // A catalog miss spends no generation retry. Bound cold discovery
    // separately so an unknown model cannot trigger an unbounded walk of the
    // account pool.
    let mut catalog_misses = 0;
    let mut skipped_count = 0usize;
    let mut skipped_sample = Vec::new();
    let mut captured_catalog = false;
    // Restore the current route set on demand if startup warming is disabled
    // or incomplete. A historical match ranks candidates only. The selected
    // route still resolves its real catalog, schema, consent and live limits.
    if !discovery {
        super::kiro_capabilities::pool_catalog::restore(&routes, route_store.as_ref()).await;
    }
    loop {
        let mut advertised = HashSet::new();
        let mut selection = super::kiro_capabilities::pool_catalog::Selection::default();
        for candidate in &routes {
            if failed_accounts.contains(&candidate.account_name) {
                continue;
            }
            match selection.classify(candidate, &upstream_model_id) {
                Some(false) => {
                    skipped_count += 1;
                    if skipped_sample.len() < 12 {
                        skipped_sample.push(candidate.account_name.clone());
                    }
                    failed_accounts.insert(candidate.account_name.clone());
                },
                Some(true) => {
                    advertised.insert(candidate.account_name.clone());
                },
                None => {},
            }
        }
        if !captured_catalog {
            merge_routing_diagnostics_json(
                &mut usage_meta,
                &serde_json::json!({
                    "kiro_cache_routing": {"catalog_selection":selection}
                })
                .to_string(),
            );
            captured_catalog = true;
        }
        if skipped_count > 0 {
            merge_routing_diagnostics_json(&mut usage_meta,&serde_json::json!({
                "kiro_model_cooldown":{"model":upstream_model_id,"accounts":skipped_sample,"skipped_count":skipped_count,
                    "advertised":advertised.len(),"candidates":routes.len()}
            }).to_string());
            if !has_remaining_kiro_candidate(&routes, &failed_accounts, "") {
                return unlisted_model_failure(KiroPreDispatchFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    endpoint: public_path,
                    model: Some(&effective_model),
                    status: StatusCode::BAD_REQUEST,
                    meta: &mut usage_meta,
                }).await;
            }
        }
        let preferred = model_group_preferred_account_names
            .as_ref()
            .filter(|group| group.iter().any(|name| !failed_accounts.contains(name)))
            .unwrap_or(&advertised);
        let route_started = Instant::now();
        let selected = (CacheRouter {
            affinity: &kiro_session_affinity,
            scheduler: &kiro_request_scheduler,
            ranker: &kiro_latency_ranker,
            simulator: Some(&kiro_cache_simulator),
            rpm: dispatch_rpm(&rpm_limiter, usage_meta.kiro_classifier_request),
        })
        .select(
            CacheRouteInput {
                low_load: key.kiro_low_load_routing_enabled,
                key_id: &key.key_id,
                root: &resolved_session.root_conversation_id,
                model: &effective_model,
                routes: &routes,
                failed: &failed_accounts,
                groups: Some(preferred),
                conversion: Some(&cache_hints),
                auxiliary: false,
            },
            &mut usage_meta,
        )
        .await;
        if let Some(pool) = sol_pool {
            super::kiro_cache_routing::annotate_sol_exclusion(&mut usage_meta, pool);
        }
        let (route, mut account_permit) = match selected {
            Ok(value) => value,
            Err(response) => {
                let response = last_upstream_rate_limit
                    .clone()
                    .map(kiro_saved_upstream_rate_limit_failure)
                    .map(KiroRouteFailure::into_response)
                    .unwrap_or(response);
                record_kiro_route_selection_failure_response(
                    control_store.as_ref(),
                    &key,
                    public_path,
                    Some(&effective_model),
                    &mut usage_meta,
                    response.status(),
                )
                .await;
                return KiroDispatchOutcome::Response(response);
            },
        };
        usage_meta.add_routing_wait(clamp_duration_ms(route_started.elapsed()));
        usage_meta.kiro_level_retries.record_account_attempt();
        if let Some(automatic) = &automatic {
            automatic
                .pool
                .visited
                .lock()
                .insert(route.routing_identity.clone());
            automatic.reserve_primary_successor();
        }
        let selected_routing_identity = route.routing_identity.clone();
        let mut route = match hydrate_kiro_route_for_dispatch(route, route_store.as_ref()).await {
            Ok(route) => route,
            Err(response) => {
                annotate_selection(
                    &mut usage_meta,
                    serde_json::json!({"capability":"not_checked","exit_reason":"route_hydration_failed","status_code":response.status().as_u16()}),
                );
                usage_meta.mark_failover();
                exclude_kiro_routing_identity(
                    &routes,
                    &mut failed_accounts,
                    &selected_routing_identity,
                );
                if usage_meta
                    .kiro_level_retries
                    .account_retry_available(account_attempt_limit)
                    && has_remaining_kiro_candidate(&routes, &failed_accounts, "")
                    && usage_meta.kiro_level_retries.try_retry()
                {
                    continue;
                }
                let response = last_upstream_rate_limit
                    .clone()
                    .map(kiro_saved_upstream_rate_limit_failure)
                    .map(KiroRouteFailure::into_response)
                    .unwrap_or(response);
                record_kiro_pre_dispatch_failure_response(
                    KiroPreDispatchFailureRecord {
                        control_store: control_store.as_ref(),
                        key: &key,
                        endpoint: public_path,
                        model: Some(&effective_model),
                        status: response.status(),
                        meta: &mut usage_meta,
                    },
                    "route_hydration_failed",
                    "Failed to load selected account",
                )
                .await;
                return KiroDispatchOutcome::Response(response);
            },
        };
        if !super::route_selection::credit_available(&route, &kiro_request_scheduler) {
            annotate_selection(
                &mut usage_meta,
                serde_json::json!({"capability":"not_checked","exit_reason":"no_credit","upstream_called":false}),
            );
            exclude_kiro_routing_identity(
                &routes,
                &mut failed_accounts,
                &selected_routing_identity,
            );
            continue;
        }
        let mut catalog_trace =
            super::kiro_capabilities::pool_catalog::Trace::start(&route, &upstream_model_id);
        let capabilities = {
            let result = resolve_kiro_runtime_capabilities(
                &route,
                route_store.as_ref(),
                &upstream_model_id,
                &rpm_limiter,
            )
            .await;
            catalog_trace.finish(&route);
            match result {
                Ok(capabilities) => capabilities,
                Err(message) => {
                    annotate_selection(
                        &mut usage_meta,
                        serde_json::json!({"upstream_model":upstream_model_id,"capability":"discovery_failed","exit_reason":"discovery_failed","catalog":catalog_trace}),
                    );
                    capability_failures.push(serde_json::json!({
                        "account_name": &route.account_name,
                        "egress": kiro_refresh::refresh_egress_diagnostic(&route),
                        "reason": &message,
                    }));
                    merge_routing_diagnostics_json(
                        &mut usage_meta,
                        &serde_json::json!({
                            "aws_bedrock_capability_failures": &capability_failures,
                        })
                        .to_string(),
                    );
                    usage_meta.mark_failover();
                    exclude_kiro_routing_identity(
                        &routes,
                        &mut failed_accounts,
                        &selected_routing_identity,
                    );
                    if usage_meta
                        .kiro_level_retries
                        .account_retry_available(account_attempt_limit)
                        && has_remaining_kiro_candidate(&routes, &failed_accounts, "")
                        && usage_meta.kiro_level_retries.try_retry()
                    {
                        tracing::warn!(
                            account = %route.account_name,
                            error = %message,
                            "AWS Bedrock capability discovery failed; retrying with another account"
                        );
                        continue;
                    }
                    let status = StatusCode::SERVICE_UNAVAILABLE;
                    record_kiro_pre_dispatch_failure_response(
                        KiroPreDispatchFailureRecord {
                            control_store: control_store.as_ref(),
                            key: &key,
                            endpoint: public_path,
                            model: Some(&effective_model),
                            status,
                            meta: &mut usage_meta,
                        },
                        "aws_bedrock_capability_discovery_failed",
                        &message,
                    )
                    .await;
                    let mut response = kiro_json_error(status, "api_error", &message);
                    response
                        .headers_mut()
                        .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
                    return KiroDispatchOutcome::Response(response);
                },
            }
        };
        if let Some(outcome) = capabilities.suspension {
            super::kiro_suspension::record(&mut usage_meta, &route, outcome);
            annotate_selection(
                &mut usage_meta,
                serde_json::json!({"upstream_model":upstream_model_id,"capability":"discovery_failed","exit_reason":"account_suspended","status_code":403}),
            );
            let status = StatusCode::FORBIDDEN;
            let message = "TEMPORARILY_SUSPENDED";
            record_kiro_pre_dispatch_failure_response(
                KiroPreDispatchFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    endpoint: public_path,
                    model: Some(&effective_model),
                    status,
                    meta: &mut usage_meta,
                },
                "kiro_account_suspended",
                message,
            )
            .await;
            return KiroDispatchOutcome::Response(kiro_json_error(
                status,
                "permission_error",
                message,
            ));
        }
        // Bundled aliases also resolve to an exact upstream ID. The selected
        // account must advertise it before inference, just like a synced model.
        let excluded =
            sol_pool.is_some_and(|pool| !capabilities.catalog_available || !pool.permits(&route));
        let unavailable =
            excluded || (capabilities.catalog_available && capabilities.model.is_none());
        annotate_selection(
            &mut usage_meta,
            serde_json::json!({
             "upstream_model":upstream_model_id,
             "catalog":catalog_trace,
             "capability":if excluded {"sol_pool_ineligible"} else if unavailable {"not_listed"} else if capabilities.catalog_available {"listed"} else {"not_checked"}
            }),
        );
        if unavailable {
            annotate_selection(
                &mut usage_meta,
                if excluded { serde_json::json!({"exit_reason":"sol_pool_ineligible"}) }
                else {serde_json::json!({"exit_reason":"model_not_listed"})},
            );
            exclude_kiro_routing_identity(
                &routes,
                &mut failed_accounts,
                &selected_routing_identity,
            );
            usage_meta.kiro_level_retries.ignore_pre_dispatch_attempt();
            catalog_misses += 1;
            if catalog_misses < MAX_CATALOG_MISSES && has_remaining_kiro_candidate(&routes,&failed_accounts,"")
                && usage_meta.kiro_level_retries.first_output_deadline().is_none_or(|deadline| tokio::time::Instant::now()<deadline) {
                continue;
            }
            let message = "model is not available for the routed accounts";
            record_kiro_pre_dispatch_failure_response(
                KiroPreDispatchFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    endpoint: public_path,
                    model: Some(&effective_model),
                    status: StatusCode::BAD_REQUEST,
                    meta: &mut usage_meta,
                },
                "kiro_model_not_listed",
                message,
            )
            .await;
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                message,
            ));
        }
        route.stream_idle_timeout_ms = super::kiro_timeout::watchdog_timeout_ms(
            route.stream_idle_timeout_ms,
            capabilities.stream_idle_watchdog_enabled,
        );
        let (prepared_payload, mut execution) = match capabilities
            .prepare_reasoning(
                &payload,
                implicit_model_effort.as_deref(),
                conversion.canonical.clone(),
            ) {
            Ok(effort) => effort,
            Err(message) => {
                let status = StatusCode::BAD_REQUEST;
                record_kiro_pre_dispatch_failure_response(
                    KiroPreDispatchFailureRecord {
                        control_store: control_store.as_ref(),
                        key: &key,
                        endpoint: public_path,
                        model: Some(&effective_model),
                        status,
                        meta: &mut usage_meta,
                    },
                    "kiro_adaptive_effort_invalid",
                    &message,
                )
                .await;
                return KiroDispatchOutcome::Response(kiro_json_error(
                    status,
                    "invalid_request_error",
                    &message,
                ));
            },
        };
        // The native service has a text-character ceiling independent of its
        // advertised token window. Check the final converted request, including
        // tool results, before cache projection or any generation/auth-refresh
        // call. Unlike proactive compaction this also applies to summary calls.
        let mut conversation_state = generate::project(
            &execution.conversation,
            execution.system_field,
            execution.thinking_prefix.as_deref(),
        );
        let system_prompt = execution
            .system_field
            .then_some(conversion.canonical.instructions.as_deref())
            .flatten();
        let sol_guard = sol_context::applies(&execution.conversation.model);
        let mut sol_budget = None;
        let mut request_input_tokens = if key.kiro_context_compaction_enabled || sol_guard {
            let report = match compact_native_kiro_request(
                &mut conversation_state,
                &payload,
                &capabilities,
                route.compact_trigger_tokens,
                &mut execution,
            ) {
                Ok((report, budget)) => {
                    sol_budget = sol_guard.then_some(budget);
                    report
                },
                Err(message) => {
                    let status = StatusCode::BAD_REQUEST;
                    record_kiro_pre_dispatch_failure_response(
                        KiroPreDispatchFailureRecord {
                            control_store: control_store.as_ref(),
                            key: &key,
                            endpoint: public_path,
                            model: Some(&effective_model),
                            status,
                            meta: &mut usage_meta,
                        },
                        if sol_guard && message.contains("Sol context") {
                            "kiro_context_compaction_invalid_history"
                        } else {
                            "kiro_context_compaction_invalid_image"
                        },
                        &message,
                    )
                    .await;
                    return KiroDispatchOutcome::Response(kiro_json_error(
                        status,
                        "invalid_request_error",
                        &message,
                    ));
                },
            };
            let message = (report["outcome"] == "cannot_fit").then(|| {
                "Prompt is too long: protected instructions, user content, media or pending tool \
                 calls cannot fit the model context window after automatic budget compaction. \
                 Please compact the conversation or reduce the current input."
                    .to_string()
            });
            let input_tokens = report["after"]["estimated_input_tokens"]
                .as_u64()
                .unwrap_or(0)
                .min(i32::MAX as u64) as i32;
            record_budget_compaction(&mut usage_meta, report);
            if let Some(message) = message {
                usage_meta.capture_error_class("kiro_context_compaction_cannot_fit");
                capture_error_message(&mut usage_meta, &message);
                capture_error_body(
                    &mut usage_meta,
                    &anthropic_json_error_body("invalid_request_error", &message),
                );
                capture_client_request_body_json(&mut usage_meta, &body);
                record_kiro_preflight_failure(KiroPreflightFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    route: &route,
                    endpoint: public_path,
                    model: &effective_model,
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    meta: &mut usage_meta,
                    cache_simulator: kiro_cache_simulator.as_ref(),
                })
                .await;
                return KiroDispatchOutcome::Response(kiro_json_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_request_error",
                    &message,
                ));
            }
            input_tokens
        } else {
            request_input_tokens
        };
        let content_chars = input_content_chars(&conversation_state, system_prompt);
        if content_chars > MAX_INPUT_CONTENT_CHARS {
            let message = kiro_input_content_too_long_message(content_chars);
            usage_meta.capture_error_class("kiro_input_content_length_exceeded");
            capture_error_message(&mut usage_meta, &message);
            capture_error_body(
                &mut usage_meta,
                &anthropic_json_error_body("invalid_request_error", &message),
            );
            capture_client_request_body_json(&mut usage_meta, &body);
            merge_routing_diagnostics_json(
                &mut usage_meta,
                &serde_json::json!({
                    "kiro_input_content_preflight": {
                        "phase": "preflight",
                        "input_content_chars_lower_bound": content_chars,
                        "limit_chars": MAX_INPUT_CONTENT_CHARS,
                        "generation_dispatched": false,
                    }
                })
                .to_string(),
            );
            record_kiro_preflight_failure(KiroPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: &route,
                endpoint: public_path,
                model: &effective_model,
                status: StatusCode::PAYLOAD_TOO_LARGE,
                meta: &mut usage_meta,
                cache_simulator: kiro_cache_simulator.as_ref(),
            })
            .await;
            return KiroDispatchOutcome::Response(kiro_json_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_request_error",
                &message,
            ));
        }
        let mut cache_ctx = match build_kiro_cache_context(
            &route,
            &conversation_state,
            &kiro_cache_simulator,
            system_prompt,
        ) {
            Ok(mut context) => {
                context.credit_floor_burst = usage_meta
                    .kiro_level_retries
                    .credit_floor_burst
                    .get()
                    .cloned();
                context.system_prompt_token_offset = managed_model
                    .as_ref()
                    .map(|model| model.system_prompt_token_offset_policy())
                    .unwrap_or_default();
                context
            },
            Err(err) => {
                record_kiro_pre_dispatch_failure_response(
                    KiroPreDispatchFailureRecord {
                        control_store: control_store.as_ref(),
                        key: &key,
                        endpoint: public_path,
                        model: Some(&effective_model),
                        status: StatusCode::INTERNAL_SERVER_ERROR,
                        meta: &mut usage_meta,
                    },
                    "kiro_cache_configuration",
                    "Invalid cache configuration",
                )
                .await;
                return KiroDispatchOutcome::Response(kiro_json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    &format!("Kiro cache configuration is invalid: {err}"),
                ));
            },
        };

        // Proactive auto-compaction gate (main path): recover the previous
        // turn's cached token counts (real + local) for this conversation
        // prefix and estimate the current turn's real consumption as
        // `real_prev + max(0, local_now - local_prev)`, gated against
        // max(local_now, estimated_real). The recovered real value is accurate
        // where the local estimate drifts (large context + bridge scaffolding +
        // the 15k/ratio rule), while the delta keeps the newest turn in play
        // (so a large follow-up paste still fires the gate). After a compaction
        // the prefix changes so recovery misses and the gate falls back to the
        // (now small) local count — no deadlock. Compaction-summary requests
        // are always exempt. Trigger comes from PG runtime config
        // (route.compact_trigger_tokens; 0 = off).
        let compact_trigger = route.compact_trigger_tokens;
        if compact_trigger > 0 && !key.kiro_context_compaction_enabled && !sol_guard {
            let recovered = kiro_cache_simulator.recover_token_counts_from_runtime_projection(
                &cache_ctx.projection,
                cache_ctx.simulation_config,
                Instant::now(),
            );
            let effective_input_tokens =
                estimate_effective_input_tokens(request_input_tokens, recovered);
            if (effective_input_tokens as u64) >= compact_trigger
                && !request_is_compaction_summary(&payload)
            {
                let trigger_i32 = compact_trigger.min(i32::MAX as u64) as i32;
                let message = kiro_proactive_compact_message(effective_input_tokens, trigger_i32);
                tracing::info!(
                    key_id = %key.key_id,
                    key_name = %key.key_name,
                    endpoint = %public_path,
                    model = %effective_model,
                    request_input_tokens,
                    recovered_real_tokens = recovered.map(|c| c.real_input_tokens).unwrap_or(0),
                    effective_input_tokens,
                    trigger = compact_trigger,
                    "proactively returning prompt-too-long to trigger client compaction"
                );
                capture_error_message(&mut usage_meta, &message);
                capture_error_body(
                    &mut usage_meta,
                    &anthropic_json_error_body("invalid_request_error", &message),
                );
                capture_client_request_body_json(&mut usage_meta, &body);
                record_kiro_preflight_failure(KiroPreflightFailureRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    route: &route,
                    endpoint: public_path,
                    model: &effective_model,
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    meta: &mut usage_meta,
                    cache_simulator: kiro_cache_simulator.as_ref(),
                })
                .await;
                return KiroDispatchOutcome::Response(kiro_proactive_compact_response(
                    effective_input_tokens,
                    trigger_i32,
                ));
            }
        }
        super::kiro_model::record_kiro_reasoning_fields(
            &prepared_payload,
            &execution,
            &mut usage_meta,
        );
        let mut request_body = match execution.compile(route.profile_arn.as_deref()) {
            Ok(body) => body,
            Err(_) => {
                record_kiro_pre_dispatch_failure_response(
                    KiroPreDispatchFailureRecord {
                        control_store: control_store.as_ref(),
                        key: &key,
                        endpoint: public_path,
                        model: Some(&effective_model),
                        status: StatusCode::INTERNAL_SERVER_ERROR,
                        meta: &mut usage_meta,
                    },
                    "kiro_encode_failure",
                    "failed to encode kiro request",
                )
                .await;
                return KiroDispatchOutcome::Response(kiro_json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    "failed to encode kiro request",
                ));
            },
        };
        if route.zero_cache_debug_enabled || route.full_request_logging_enabled {
            capture_client_request_body_json(&mut usage_meta, &body);
            capture_upstream_request_body_json(&mut usage_meta, &request_body);
        }
        let upstream_url = format!(
            "{}/generateAssistantResponse",
            kiro_refresh::runtime_upstream_base_url(&route.api_region)
        );
        // Retry only a definitive pre-generation size rejection. Use the
        // same admission, identity, deadline and RPM reservation path. Keep
        // the smaller plan for stream recovery and cache projection as well.
        let generation = loop {
            let result = call_kiro_generate_for_route_with_usage(
                &route,
                route_store.as_ref(),
                rpm_limiter.as_ref(),
                upstream_url.clone(),
                &request_body,
                &mut usage_meta,
            )
            .await;
            let Err(failure) = &result else { break result };
            if !oversize::rejected(failure, &request_body) {
                break result;
            }
            let Some(retry) = oversize::recover(
                key.kiro_image_pruning_enabled,
                &mut usage_meta,
                &route,
                &kiro_cache_simulator,
                &request_body,
                &cache_ctx,
            ) else {
                break result;
            };
            request_body = retry.body;
            cache_ctx = retry.cache;
            request_input_tokens = retry.tokens;
            if route.zero_cache_debug_enabled || route.full_request_logging_enabled {
                usage_meta.upstream_request_body_json = None;
                capture_upstream_request_body_json(&mut usage_meta, &request_body);
            }
        };
        let response = match generation {
            Ok(response) => {
                usage_meta.mark_upstream_headers();
                response
            },
            Err(mut failure) => {
                let rejected = super::kiro_responses::sol_input_rejected(&failure, &request_body);
                // Only the existing, admitted terminal Sol segment may try
                // another authorized identity. Never widen the route set or
                // move a reviewer, issue a same-account replay or edit input.
                let trial = rejected && !tried_sol_alternate
                    && sol_pool.is_some_and(|pool| pool.summary.ready > 1)
                    && super::kiro_responses::paired_continuation(&request_body.plan().conversation);
                if trial {
                    failure.kind = KiroRouteFailureKind::RetryNext;
                }
                record_kiro_failure_diagnostics(&mut usage_meta, &route, &failure);
                if matches!(failure.kind, KiroRouteFailureKind::LocalRpmLimited(_)) {
                    usage_meta.kiro_level_retries.ignore_pre_dispatch_attempt();
                }
                if failure.status == StatusCode::TOO_MANY_REQUESTS
                    && matches!(failure.kind, KiroRouteFailureKind::RateLimited { .. })
                {
                    last_upstream_rate_limit = Some(failure.body.clone());
                }
                let should_failover = should_failover_after_kiro_route_failure(
                    &failure,
                    &route,
                    &routes,
                    &mut failed_accounts,
                    route_store.as_ref(),
                    &kiro_request_scheduler,
                )
                .await;
                let will_failover = should_failover
                    && usage_meta
                        .kiro_level_retries
                        .account_retry_available(account_attempt_limit)
                    && usage_meta.kiro_level_retries.try_retry();
                if rejected {
                    tried_sol_alternate |= trial && will_failover;
                    annotate_selection(&mut usage_meta, serde_json::json!({
                        "exit_reason":"sol_validation_rejected",
                        "status_code":400,
                        "billing":"rejected_before_generation",
                        "retry_action":if will_failover {"different_account"} else {"stop"},
                    }));
                    merge_routing_diagnostics_json(
                        &mut usage_meta,
                        &serde_json::json!({"sol_validation":{
                            "reason":"request_body_invalid",
                            "alternate_requested":tried_sol_alternate,
                            "input_estimate":request_input_tokens,
                            "rejected_before_generation":true,
                        }}).to_string(),
                    );
                }
                if will_failover {
                    usage_meta.mark_failover();
                    continue;
                }
                let oversized = oversize::rejected(&failure, &request_body);
                let failure = if rejected || oversized {
                    failure
                } else {
                    prefer_saved_kiro_rate_limit(failure, &last_upstream_rate_limit)
                };
                let prompt_too_long_response = if oversized {
                    usage_meta.capture_error_class("kiro_inference_request_too_large");
                    Some(kiro_json_error(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "invalid_request_error",
                        "Prompt is too long: the model rejected the request size. Reduce the input, attachments or conversation history.",
                    ))
                } else {
                    kiro_prompt_too_long_response_for_body(
                        failure.status,
                        &failure.body,
                        &effective_model,
                        request_input_tokens,
                    )
                };
                let status = if prompt_too_long_response.is_some() {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    failure.status
                };
                capture_client_request_body_json(&mut usage_meta, &body);
                capture_upstream_request_body_json(&mut usage_meta, &request_body);
                capture_error_bytes(&mut usage_meta, &failure.body);
                usage_meta.mark_stream_finish();
                let error_response =
                    prompt_too_long_response.unwrap_or_else(|| failure.into_response());
                let usage = if rejected || oversized {
                    // Validation completed without generation. Preserve the
                    // estimate for debugging, never count it as observed usage.
                    super::kiro_usage::zero_kiro_usage_summary()
                } else {
                    build_kiro_usage_summary(
                        &effective_model,
                        KiroUsageInputs {
                            request_input_tokens,
                            context_input_tokens: None,
                            context_usage_min_request_tokens: route.context_usage_min_request_tokens,
                            output_tokens: 0,
                            credit_usage: None,
                            credit_usage_missing: true,
                            cache_estimation_enabled: false,
                            upstream_token_usage: None,
                        },
                        &cache_ctx,
                    )
                };
                if let Err(err) = record_kiro_usage(KiroUsageRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    route: &route,
                    endpoint: public_path,
                    model: &effective_model,
                    status,
                    usage,
                    cache_ctx: &cache_ctx,
                    meta: &usage_meta,
                })
                .await
                {
                    tracing::error!(
                        error = %err,
                        "Failed to record gateway usage for route establishment failure"
                    );
                    return KiroDispatchOutcome::Response(kiro_json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "api_error",
                        "failed to record usage",
                    ));
                }
                return KiroDispatchOutcome::Response(error_response);
            },
        };
        if !response.status().is_success() {
            let upstream_status = response.status();
            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("application/json")
                .to_string();
            let bytes = response.bytes().await.unwrap_or_else(|_| Bytes::new());
            capture_client_request_body_json(&mut usage_meta, &body);
            capture_upstream_request_body_json(&mut usage_meta, &request_body);
            capture_error_bytes(&mut usage_meta, &bytes);
            usage_meta.mark_stream_finish();
            let prompt_too_long_response = kiro_prompt_too_long_response_for_body(
                upstream_status,
                &bytes,
                &effective_model,
                request_input_tokens,
            );
            let status = if prompt_too_long_response.is_some() {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                upstream_status
            };
            let usage = build_kiro_usage_summary(
                &effective_model,
                KiroUsageInputs {
                    request_input_tokens,
                    context_input_tokens: None,
                    context_usage_min_request_tokens: route.context_usage_min_request_tokens,
                    output_tokens: 0,
                    credit_usage: None,
                    credit_usage_missing: true,
                    cache_estimation_enabled: false,
                    upstream_token_usage: None,
                },
                &cache_ctx,
            );
            if let Err(err) = record_kiro_usage(KiroUsageRecord {
                control_store: control_store.as_ref(),
                key: &key,
                route: &route,
                endpoint: public_path,
                model: &effective_model,
                status,
                usage,
                cache_ctx: &cache_ctx,
                meta: &usage_meta,
            })
            .await
            {
                tracing::error!(
                    error = %err,
                    "Failed to record gateway usage for upstream error response"
                );
                return KiroDispatchOutcome::Response(kiro_json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    "failed to record usage",
                ));
            }
            return KiroDispatchOutcome::Response(prompt_too_long_response.unwrap_or_else(|| {
                kiro_upstream_error_response(upstream_status, &content_type, bytes)
            }));
        }
        let prepared_response = prepare_kiro_messages_response_for_route(
            response,
            &route,
            payload.stream,
            KiroStreamPrepareContext {
                route_store: route_store.as_ref(),
                rpm_limiter: rpm_limiter.as_ref(),
                upstream_url: &upstream_url,
                request_body: &request_body,
                usage_meta: &mut usage_meta,
                model: &effective_model,
                request_input_tokens,
                empty_response_retry_enabled: capabilities.empty_response_retry_enabled,
                stream_error_retry_enabled: capabilities.stream_error_retry_enabled,
            },
        )
        .await;
        let prepared_response = match prepared_response {
            Ok(response) => response,
            Err(failure) => {
                record_kiro_failure_diagnostics(&mut usage_meta, &route, &failure);
                let runtime_failure = failure.runtime_failure.clone();
                let should_failover = should_failover_after_kiro_route_failure(
                    &failure,
                    &route,
                    &routes,
                    &mut failed_accounts,
                    route_store.as_ref(),
                    &kiro_request_scheduler,
                )
                .await;
                let will_failover = should_failover
                    && usage_meta
                        .kiro_level_retries
                        .account_retry_available(account_attempt_limit)
                    && usage_meta.kiro_level_retries.try_retry();
                if let Some(runtime_failure) = runtime_failure.as_ref() {
                    let runtime_attempt =
                        usize::try_from(usage_meta.retry.same_account_retry_count)
                            .unwrap_or(usize::MAX)
                            .saturating_add(1);
                    capture_kiro_runtime_failure_diagnostic(
                        &mut usage_meta,
                        runtime_attempt,
                        &effective_model,
                        runtime_failure,
                        will_failover,
                        if will_failover {
                            KiroRetryAction::DifferentAccount
                        } else {
                            KiroRetryAction::DownstreamWholeRequest
                        },
                        kiro_generation_error_disposition(
                            runtime_failure,
                            route.rate_limit_cooldown_seconds,
                        ),
                    );
                }
                if will_failover {
                    usage_meta.mark_failover();
                    continue;
                }
                let status = failure.status;
                capture_client_request_body_json(&mut usage_meta, &body);
                capture_upstream_request_body_json(&mut usage_meta, &request_body);
                capture_error_bytes(&mut usage_meta, &failure.body);
                usage_meta.mark_stream_finish();
                let usage = build_kiro_usage_summary(
                    &effective_model,
                    KiroUsageInputs {
                        request_input_tokens,
                        context_input_tokens: None,
                        context_usage_min_request_tokens: route.context_usage_min_request_tokens,
                        output_tokens: 0,
                        credit_usage: None,
                        credit_usage_missing: true,
                        cache_estimation_enabled: false,
                        upstream_token_usage: None,
                    },
                    &cache_ctx,
                );
                if let Err(err) = record_kiro_usage(KiroUsageRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    route: &route,
                    endpoint: public_path,
                    model: &effective_model,
                    status,
                    usage,
                    cache_ctx: &cache_ctx,
                    meta: &usage_meta,
                })
                .await
                {
                    tracing::error!(
                        error = %err,
                        "Failed to record gateway usage for prepared response failure"
                    );
                    return KiroDispatchOutcome::Response(kiro_json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "api_error",
                        "failed to record usage",
                    ));
                }
                return KiroDispatchOutcome::Response(failure.into_response());
            },
        };
        let affinity_update =
            affinity_session_id
                .clone()
                .map(|session_id| KiroResponseAffinityUpdate {
                    affinity: Arc::clone(&kiro_session_affinity),
                    identity: super::kiro_session_affinity::HistoryIdentity {
                        conversation_id: resolved_session.conversation_id.clone(),
                        root_conversation_id: session_id,
                    },
                });
        let decision_pool = super::kiro_decision::pool::DecisionPool {
            rpm: rpm_limiter.clone(),
            routes: routes
                .into_iter()
                .filter(|candidate| !failed_accounts.contains(&candidate.account_name))
                .collect(),
            scheduler: kiro_request_scheduler.clone(),
            ranker: kiro_latency_ranker.clone(),
            account_attempt_limit,
        };
        // Retain idle capacity only after preflight and upstream admission.
        // Until the stream exits the lease is pinned regardless of its age.
        // A one-shot request with no client identity, history or tool surface
        // has no known continuation. It still occupies a slot for its entire
        // stream. Don't strand an idle slot behind a randomly generated ID.
        // Exact-history affinity can independently recover a later turn.
        let one_shot = matches!(
            resolved_session.session_tracking.source,
            llm_access_kiro::anthropic::converter::SessionIdSource::GeneratedFallback(_)
        ) && resolved_session.root_conversation_id
            == resolved_session.conversation_id
            && payload.messages.len() == 1
            && payload.tools.as_ref().is_none_or(Vec::is_empty);
        if one_shot && account_permit.session().is_some() {
            super::kiro_cache_routing::annotate_selection(
                &mut usage_meta,
                serde_json::json!({"session_release":"after_response"}),
            );
        } else {
            account_permit.establish_session();
        }
        let response_ctx = KiroResponseContext {
            decision_pool,
            key,
            route,
            public_path: public_path.to_string(),
            model: effective_model,
            response_model: requested_model,
            request_input_tokens,
            thinking_enabled,
            hidden_thinking_enabled,
            tool_name_map: conversion.tool_name_map.clone(),
            structured_output_tool_name: conversion.structured_output_tool_name.clone(),
            empty_response_retry_enabled: capabilities.empty_response_retry_enabled,
            truncated_response_retry_enabled: capabilities.truncated_response_retry_enabled,
            stream_error_retry_enabled: capabilities.stream_error_retry_enabled,
            refusal_attempt: automatic
                .as_ref()
                .filter(|_| can_use_external_refusal_fallback)
                .map(|request| super::kiro_policy::KiroRefusalAttempt {
                    id: request.planned_ids.lock()[request.chain.attempt].clone(),
                    attempts: request.kiro_refusals.clone(),
                }),
            client_request_body: body,
            route_store,
            rpm_limiter,
            upstream_url,
            upstream_request_body: request_body,
            cache_ctx,
            policy_fallback: policy_fallback.clone(),
            control_store,
            kiro_cache_simulator,
            usage_meta,
            affinity_update,
            kiro_request_scheduler,
            _key_permit: key_permit
                .take()
                .expect("kiro key permit should be held until response is returned"),
            _account_permit: account_permit,
        };
        if let Some(mut plan) = hosted_search {
            plan.sol_budget = sol_budget;
            return KiroDispatchOutcome::Response(
                super::kiro_hosted_search::respond(prepared_response, response_ctx, plan).await,
            );
        }
        return KiroDispatchOutcome::Response(match prepared_response {
            PreparedKiroMessagesResponse::Stream(response) => {
                stream_kiro_upstream_response(response, response_ctx).await
            },
            PreparedKiroMessagesResponse::NonStream(response) => {
                non_stream_kiro_response(response, response_ctx).await
            },
        });
    }
}

async fn record_kiro_route_selection_failure_response(
    control_store: &dyn llm_access_core::store::ControlStore,
    key: &AuthenticatedKey,
    endpoint: &str,
    model: Option<&str>,
    usage_meta: &mut ProviderUsageMetadata,
    status: StatusCode,
) {
    let (class, message) = if status == StatusCode::TOO_MANY_REQUESTS {
        ("aws_bedrock_all_accounts_cooling_down", AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE)
    } else {
        ("aws_bedrock_route_selection_failed", AWS_BEDROCK_ROUTE_SELECTION_FAILED_MESSAGE)
    };
    record_kiro_pre_dispatch_failure_response(
        KiroPreDispatchFailureRecord {
            control_store,
            key,
            endpoint,
            model,
            status,
            meta: usage_meta,
        },
        class,
        message,
    )
    .await;
}

struct KiroPreDispatchFailureRecord<'a> {
    control_store: &'a dyn llm_access_core::store::ControlStore,
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    model: Option<&'a str>,
    status: StatusCode,
    meta: &'a mut ProviderUsageMetadata,
}

async fn no_credit_failure(
    control_store: &dyn llm_access_core::store::ControlStore,
    key: &AuthenticatedKey,
    endpoint: &str,
    model: &str,
    meta: &mut ProviderUsageMetadata,
) -> KiroDispatchOutcome {
    let status = StatusCode::SERVICE_UNAVAILABLE;
    let message = "No eligible Kiro account above the credit reserve";
    record_kiro_pre_dispatch_failure_response(
        KiroPreDispatchFailureRecord {
            control_store,
            key,
            endpoint,
            model: Some(model),
            status,
            meta,
        },
        "kiro_no_funded_account",
        message,
    )
    .await;
    KiroDispatchOutcome::Response(kiro_json_error(status, "api_error", message))
}

async fn unlisted_model_failure(record: KiroPreDispatchFailureRecord<'_>) -> KiroDispatchOutcome {
    let message = "model is not available for the routed accounts";
    record_kiro_pre_dispatch_failure_response(record, "kiro_model_not_listed", message).await;
    KiroDispatchOutcome::Response(kiro_json_error(
        StatusCode::BAD_REQUEST,
        "invalid_request_error",
        message,
    ))
}

async fn record_kiro_pre_dispatch_failure_response(
    record: KiroPreDispatchFailureRecord<'_>,
    class: &str,
    message: &str,
) {
    let KiroPreDispatchFailureRecord {
        control_store,
        key,
        endpoint,
        model,
        status,
        meta,
    } = record;
    capture_error_message(meta, message);
    capture_error_body(meta, &anthropic_json_error_body("api_error", message));
    meta.capture_error_class(class);
    meta.mark_stream_finish();
    if let Err(err) = record_kiro_selection_failure(KiroSelectionFailureRecord {
        control_store,
        key,
        endpoint,
        model,
        status,
        meta,
    })
    .await
    {
        tracing::warn!(
            key_id = %key.key_id,
            endpoint,
            status = %status,
            error = %err,
            "failed to record Kiro pre-dispatch failure usage"
        );
    }
}

async fn dispatch_kiro_websearch(input: KiroWebsearchDispatch) -> Response {
    let KiroWebsearchDispatch {
        key,
        payload,
        query,
        routes,
        control_store,
        route_store,
        rpm_limiter,
        kiro_request_scheduler,
        kiro_session_affinity,
        kiro_latency_ranker,
        affinity_session_id,
        model_group_preferred_account_names,
        request_input_tokens,
        account_attempt_limit,
        mut usage_meta,
        key_permit,
    } = input;
    let (tool_use_id, mcp_request) = websearch::create_mcp_request(&query);
    let request_body = match serde_json::to_string(&mcp_request) {
        Ok(body) => body,
        Err(err) => {
            return kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                &format!("failed to encode kiro mcp request: {err}"),
            );
        },
    };

    let mut key_permit = Some(key_permit);
    let mut failed_accounts = HashSet::new();
    let mut last_upstream_rate_limit = None::<Bytes>;
    loop {
        let route_started = Instant::now();
        let (route, account_permit) = match (CacheRouter {
            affinity: &kiro_session_affinity,
            scheduler: &kiro_request_scheduler,
            ranker: &kiro_latency_ranker,
            simulator: None,
            rpm: Some(&rpm_limiter),
        })
        .select(
            CacheRouteInput {
                low_load: key.kiro_low_load_routing_enabled,
                key_id: &key.key_id,
                root: affinity_session_id.as_deref().unwrap_or(""),
                model: &payload.model,
                routes: &routes,
                failed: &failed_accounts,
                groups: model_group_preferred_account_names.as_ref(),
                conversion: None,
                auxiliary: true,
            },
            &mut usage_meta,
        )
        .await
        {
            Ok(value) => value,
            Err(response) => {
                let response = last_upstream_rate_limit
                    .clone()
                    .map(kiro_saved_upstream_rate_limit_failure)
                    .map(KiroRouteFailure::into_response)
                    .unwrap_or(response);
                record_kiro_route_selection_failure_response(
                    control_store.as_ref(),
                    &key,
                    "/v1/messages",
                    Some(payload.model.as_str()),
                    &mut usage_meta,
                    response.status(),
                )
                .await;
                return response;
            },
        };
        usage_meta.add_routing_wait(clamp_duration_ms(route_started.elapsed()));
        usage_meta.kiro_level_retries.record_account_attempt();
        let selected_routing_identity = route.routing_identity.clone();
        let route = match hydrate_kiro_route_for_dispatch(route, route_store.as_ref()).await {
            Ok(route) => route,
            Err(response) => {
                annotate_selection(
                    &mut usage_meta,
                    serde_json::json!({"capability":"not_checked","exit_reason":"route_hydration_failed","status_code":response.status().as_u16()}),
                );
                usage_meta.mark_failover();
                exclude_kiro_routing_identity(
                    &routes,
                    &mut failed_accounts,
                    &selected_routing_identity,
                );
                if usage_meta
                    .kiro_level_retries
                    .account_retry_available(account_attempt_limit)
                    && has_remaining_kiro_candidate(&routes, &failed_accounts, "")
                    && usage_meta.kiro_level_retries.try_retry()
                {
                    continue;
                }
                let response = last_upstream_rate_limit
                    .clone()
                    .map(kiro_saved_upstream_rate_limit_failure)
                    .map(KiroRouteFailure::into_response)
                    .unwrap_or(response);
                record_kiro_pre_dispatch_failure_response(
                    KiroPreDispatchFailureRecord {
                        control_store: control_store.as_ref(),
                        key: &key,
                        endpoint: "/v1/messages",
                        model: Some(&payload.model),
                        status: response.status(),
                        meta: &mut usage_meta,
                    },
                    "route_hydration_failed",
                    "Failed to load selected account",
                )
                .await;
                return response;
            },
        };
        annotate_selection(&mut usage_meta, serde_json::json!({"capability":"not_applicable"}));
        let mut route_usage_meta = usage_meta.clone();
        match call_kiro_mcp_for_route(
            &route,
            route_store.as_ref(),
            rpm_limiter.as_ref(),
            &request_body,
            &mut route_usage_meta,
        )
        .await
        .and_then(|response| {
            websearch::parse_search_results(&response).ok_or_else(|| {
                let message = if response
                    .result
                    .as_ref()
                    .is_some_and(|result| result.is_error)
                {
                    "Kiro web search returned a tool error"
                } else {
                    "Kiro web search returned no valid search result payload"
                };
                KiroRouteFailure::synthetic(
                    StatusCode::BAD_GATEWAY,
                    message.to_string(),
                    KiroRouteFailureKind::Fatal,
                )
            })
        }) {
            Ok(search_results) => {
                let capture_request_details = route.full_request_logging_enabled;
                if capture_request_details {
                    capture_upstream_request_body_json(
                        &mut route_usage_meta,
                        request_body.as_bytes(),
                    );
                }
                route_usage_meta.mark_upstream_headers();
                route_usage_meta.mark_post_headers_body();
                route_usage_meta.mark_stream_finish();
                return build_kiro_websearch_response(WebsearchResponseInput {
                    key,
                    route,
                    payload,
                    query,
                    tool_use_id,
                    search_results: Some(search_results),
                    request_input_tokens,
                    status: StatusCode::OK,
                    control_store,
                    usage_meta: route_usage_meta,
                    capture_request_details,
                    _key_permit: key_permit
                        .take()
                        .expect("kiro key permit should be held until response is returned"),
                    _account_permit: account_permit,
                })
                .await;
            },
            Err(failure) => {
                record_kiro_failure_diagnostics(&mut route_usage_meta, &route, &failure);
                if matches!(failure.kind, KiroRouteFailureKind::LocalRpmLimited(_)) {
                    usage_meta.kiro_level_retries.ignore_pre_dispatch_attempt();
                }
                if failure.status == StatusCode::TOO_MANY_REQUESTS
                    && matches!(failure.kind, KiroRouteFailureKind::RateLimited { .. })
                {
                    last_upstream_rate_limit = Some(failure.body.clone());
                }
                let should_failover = should_failover_after_kiro_route_failure(
                    &failure,
                    &route,
                    &routes,
                    &mut failed_accounts,
                    route_store.as_ref(),
                    &kiro_request_scheduler,
                )
                .await;
                if should_failover
                    && usage_meta
                        .kiro_level_retries
                        .account_retry_available(account_attempt_limit)
                    && usage_meta.kiro_level_retries.try_retry()
                {
                    usage_meta.adopt_retry_from_route(&route_usage_meta.retry);
                    if let Some(diagnostics) = route_usage_meta.routing_diagnostics_json.as_deref()
                    {
                        merge_routing_diagnostics_json(&mut usage_meta, diagnostics);
                    }
                    usage_meta.mark_failover();
                    continue;
                }
                let failure = prefer_saved_kiro_rate_limit(failure, &last_upstream_rate_limit);
                capture_upstream_request_body_json(&mut route_usage_meta, request_body.as_bytes());
                capture_error_bytes(&mut route_usage_meta, &failure.body);
                route_usage_meta.mark_stream_finish();
                if let Err(err) = record_kiro_websearch_usage(KiroWebsearchUsageRecord {
                    control_store: control_store.as_ref(),
                    key: &key,
                    route: &route,
                    model: &payload.model,
                    status: failure.status,
                    usage: KiroUsageSummary {
                        input_uncached_tokens: 0,
                        input_cached_tokens: 0,
                        output_tokens: 0,
                        credit_usage: None,
                        credit_usage_missing: true,
                        credit_input_floor_adjustment: None,
                        cache_adjustment: None,
                        upstream_token_usage: None,
                    },
                    meta: &route_usage_meta,
                    capture_request_details: true,
                })
                .await
                {
                    tracing::error!(error = %err, "failed to record Kiro web search failure");
                    return kiro_json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "api_error",
                        "failed to record usage",
                    );
                }
                return failure.into_response();
            },
        }
    }
}
async fn build_kiro_websearch_response(input: WebsearchResponseInput) -> Response {
    let summary = websearch::generate_search_summary(&input.query, &input.search_results);
    let output_tokens = websearch::estimate_output_tokens(&summary);
    let usage = KiroUsageSummary {
        input_uncached_tokens: input.request_input_tokens,
        input_cached_tokens: 0,
        output_tokens,
        credit_usage: None,
        credit_usage_missing: true,
        credit_input_floor_adjustment: None,
        cache_adjustment: None,
        upstream_token_usage: None,
    };
    if let Err(err) = record_kiro_websearch_usage(KiroWebsearchUsageRecord {
        control_store: input.control_store.as_ref(),
        key: &input.key,
        route: &input.route,
        model: &input.payload.model,
        status: input.status,
        usage,
        meta: &input.usage_meta,
        capture_request_details: input.capture_request_details,
    })
    .await
    {
        tracing::error!(error = %err, "Failed to record gateway usage for web search response");
        return kiro_json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "api_error",
            "failed to record usage",
        );
    }

    if input.payload.stream {
        let body = websearch::generate_websearch_events(
            &input.payload.model,
            &input.query,
            &input.tool_use_id,
            input.search_results.as_ref(),
            input.request_input_tokens,
            &summary,
            output_tokens,
        )
        .into_iter()
        .map(|event| event.to_sse_string())
        .collect::<String>();
        return Response::builder()
            .status(input.status)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from(body))
            .unwrap_or_else(|_| {
                kiro_json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    "failed to build stream response",
                )
            });
    }

    let body = serde_json::json!({
        "id": format!("msg_{}", uuid::Uuid::new_v4().simple()),
        "type": "message",
        "role": "assistant",
        "content": websearch::create_non_stream_content_blocks(
            &input.query,
            &input.tool_use_id,
            &input.search_results,
            &summary,
        ),
        "model": input.payload.model,
        "stop_details": null,
        "stop_reason": "end_turn",
        "stop_sequence": null,
        "usage": anthropic_usage_json(input.request_input_tokens, output_tokens, 0),
    });
    Response::builder()
        .status(input.status)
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
async fn peek_kiro_stream(
    response: reqwest::Response,
    protocol: Protocol,
    stream_idle_timeout_ms: u64,
    usage_meta: &mut ProviderUsageMetadata,
) -> Result<KiroPeekedStream, KiroStreamPeekError> {
    let status = response.status();
    let mut body_stream = super::kiro_responses::events(response, protocol);
    let started_at = tokio::time::Instant::now();
    let watchdog_enabled = stream_idle_timeout_ms > 0;
    let stream_idle_timeout = if watchdog_enabled {
        Duration::from_millis(stream_idle_timeout_ms)
    } else {
        Duration::ZERO
    };
    // Do not hold the downstream HTTP response open while waiting for a
    // complete inference event. A short inspection window preserves
    // pre-response refusal/error handling for routes whose idle budget is at
    // most one second; normal 300-second routes hand the body to the relay
    // after at most one second so SSE keep-alives can reach the client.
    const PREFETCH_GRACE: Duration = Duration::from_secs(1);
    let prefetch_deadline = started_at
        + if watchdog_enabled { stream_idle_timeout.min(PREFETCH_GRACE) } else { PREFETCH_GRACE };
    let deadline = usage_meta
        .kiro_level_retries
        .first_output_deadline()
        .map_or(prefetch_deadline, |deadline| deadline.min(prefetch_deadline));
    let prefetched = match tokio::time::timeout_at(deadline, body_stream.next()).await {
        Ok(Some(Ok(batch))) => {
            usage_meta.mark_first_kiro_frame();
            batch
        },
        Ok(Some(Err(error))) => {
            return Err(match error.downcast::<reqwest::Error>() {
                Ok(error) => KiroStreamPeekError::Read(error),
                Err(error) => KiroStreamPeekError::Decode(error.to_string()),
            });
        },
        Ok(None) => return Err(KiroStreamPeekError::Empty),
        Err(_)
            if deadline < prefetch_deadline
                || !watchdog_enabled
                || stream_idle_timeout > PREFETCH_GRACE =>
        {
            Vec::new()
        },
        Err(_) => return Err(KiroStreamPeekError::TokenIdleTimeout),
    };
    Ok(KiroPeekedStream {
        status,
        idle_wait_remaining: if prefetched.is_empty() {
            stream_idle_timeout.saturating_sub(started_at.elapsed())
        } else {
            stream_idle_timeout
        },
        prefetched,
        remaining: body_stream,
    })
}
pub(super) struct KiroStreamPrepareContext<'a> {
    pub route_store: &'a dyn ProviderRouteStore,
    pub rpm_limiter: &'a RpmLimiter,
    pub upstream_url: &'a str,
    pub request_body: &'a Compiled,
    pub usage_meta: &'a mut ProviderUsageMetadata,
    pub model: &'a str,
    pub request_input_tokens: i32,
    pub empty_response_retry_enabled: bool,
    pub stream_error_retry_enabled: bool,
}

async fn prepare_kiro_messages_response_for_route(
    response: reqwest::Response,
    route: &ProviderKiroRoute,
    stream: bool,
    ctx: KiroStreamPrepareContext<'_>,
) -> Result<PreparedKiroMessagesResponse, KiroRouteFailure> {
    if stream {
        prepare_kiro_stream_response_for_route(response, route, ctx)
            .await
            .map(PreparedKiroMessagesResponse::Stream)
    } else {
        prepare_kiro_non_stream_response_for_route(response, route, ctx)
            .await
            .map(PreparedKiroMessagesResponse::NonStream)
    }
}

async fn retry_kiro_pre_response_for_route(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm_limiter: &RpmLimiter,
    upstream_url: &str,
    request_body: &Compiled,
    usage_meta: &mut ProviderUsageMetadata,
    retry: (SameAccountRetryReason, Option<Duration>),
) -> Result<reqwest::Response, KiroRouteFailure> {
    let (reason, retry_delay) = retry;
    let delay = retry_delay.unwrap_or_else(|| randomized_same_account_retry_delay(reason));
    usage_meta.record_kiro_same_account_retry(reason, delay);
    tokio::time::sleep(delay).await;
    call_kiro_generate_for_route_with_usage(
        route,
        route_store,
        rpm_limiter,
        upstream_url.to_string(),
        request_body,
        usage_meta,
    )
    .await
}

fn retryable_kiro_runtime_route_failure(
    failure: &KiroRuntimeFailure,
    disposition: KiroErrorDisposition,
    rate_limit_cooldown_seconds: u64,
) -> KiroRouteFailure {
    let cooldown = disposition
        .fallback_cooldown(rate_limit_cooldown_seconds)
        .expect("retryable Kiro Runtime dispositions include a fallback cooldown");
    let message = kiro_runtime_failure_message(&failure.code, &failure.message);
    KiroRouteFailure::retryable_runtime(
        failure,
        &message,
        KiroRouteFailureKind::RetryNextWithCooldown {
            cooldown,
        },
        cooldown,
    )
}

pub(super) async fn prepare_kiro_stream_response_for_route(
    initial_response: reqwest::Response,
    route: &ProviderKiroRoute,
    ctx: KiroStreamPrepareContext<'_>,
) -> Result<KiroPeekedStream, KiroRouteFailure> {
    let mut response = initial_response;
    let max_retries = KIRO_EMPTY_STREAM_MAX_RETRIES;
    let mut attempts = 0;
    loop {
        let retry = attempts;
        attempts += 1;
        match peek_kiro_stream(response, ctx.request_body.plan().protocol, route.stream_idle_timeout_ms, ctx.usage_meta).await {
            Ok(stream) => {
                if kiro_events_contain_content_length_exceeded(&stream.prefetched) {
                    return Err(KiroRouteFailure::synthetic(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        kiro_prompt_too_long_message(ctx.model, ctx.request_input_tokens),
                        KiroRouteFailureKind::Fatal,
                    ));
                }
                let failure = stream.prefetched.iter().find_map(KiroRuntimeFailure::from_event);
                if let Some(failure) = failure {
                    let disposition = kiro_generation_error_disposition(
                        &failure,
                        route.rate_limit_cooldown_seconds,
                    );
                    let retry_delay = kiro_runtime_failure_retry_delay(&failure);
                    match disposition {
                        // Deterministic errors stay on the normal response
                        // path. In particular, invalid thinking signatures
                        // need the existing request-repair retry below the
                        // dispatch boundary rather than account failover.
                        KiroErrorDisposition::ReturnToClient => return Ok(stream),
                        KiroErrorDisposition::RetrySameAccountThenFailover {
                            ..
                        } if ctx.stream_error_retry_enabled
                            && retry < max_retries
                            && retry_delay.is_some()
                            && ctx.usage_meta.kiro_same_account_retry_available() =>
                        {
                            capture_kiro_runtime_failure_diagnostic(
                                ctx.usage_meta,
                                retry + 1,
                                ctx.model,
                                &failure,
                                true,
                                KiroRetryAction::SameAccount,
                                disposition,
                            );
                            response = retry_kiro_pre_response_for_route(
                                route,
                                ctx.route_store,
                                ctx.rpm_limiter,
                                ctx.upstream_url,
                                ctx.request_body,
                                ctx.usage_meta,
                                (SameAccountRetryReason::StreamError, retry_delay),
                            )
                            .await?;
                            continue;
                        },
                        KiroErrorDisposition::RetrySameAccountThenFailover {
                            ..
                        }
                        | KiroErrorDisposition::FailoverWithCooldown {
                            ..
                        } => {
                            return Err(retryable_kiro_runtime_route_failure(
                                &failure,
                                disposition,
                                route.rate_limit_cooldown_seconds,
                            ));
                        },
                    }
                }
                if retry > 0 {
                    tracing::info!(
                        model = %ctx.model,
                        attempt = retry + 1,
                        "Kiro empty stream retry succeeded"
                    );
                }
                return Ok(stream);
            },
            Err(KiroStreamPeekError::Empty)
                if ctx.empty_response_retry_enabled
                    && retry < max_retries
                    && ctx.usage_meta.kiro_same_account_retry_available() =>
            {
                tracing::warn!(
                    model = %ctx.model,
                    attempt = retry + 1,
                    "Kiro returned an empty generateAssistantResponse stream; retrying"
                );
                response = retry_kiro_pre_response_for_route(
                    route,
                    ctx.route_store,
                    ctx.rpm_limiter,
                    ctx.upstream_url,
                    ctx.request_body,
                    ctx.usage_meta,
                    (SameAccountRetryReason::EmptyStream, None),
                )
                .await?;
            },
            Err(KiroStreamPeekError::Empty) => {
                tracing::error!(
                    model = %ctx.model,
                    attempts = max_retries + 1,
                    "Kiro returned an empty generateAssistantResponse stream after retries"
                );
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::BAD_GATEWAY,
                    "kiro upstream returned empty generateAssistantResponse stream after retries"
                        .to_string(),
                    KiroRouteFailureKind::RetryNext,
                ));
            },
            Err(KiroStreamPeekError::TokenIdleTimeout)
                if retry < max_retries
                    && retry < KIRO_FIRST_EVENT_IDLE_MAX_RETRIES
                    && ctx.usage_meta.kiro_same_account_retry_available() =>
            {
                record_kiro_timeout(ctx.usage_meta, KiroTimeoutDiagnostic {
                    phase: "response_first_event",
                    reason: KIRO_STREAM_IDLE_TIMEOUT_REASON,
                    attempt: retry + 1,
                    timeout_ms: route.stream_idle_timeout_ms,
                    received_output_tokens: 0,
                    attempt_received_output_tokens: 0,
                    retry_action: "same_account",
                });
                let delay = randomized_same_account_retry_delay(
                    SameAccountRetryReason::StreamTokenIdleTimeout,
                );
                ctx.usage_meta.record_kiro_same_account_retry(
                    SameAccountRetryReason::StreamTokenIdleTimeout,
                    delay,
                );
                tracing::warn!(
                    model = %ctx.model,
                    attempt = retry + 1,
                    timeout_ms = route.stream_idle_timeout_ms,
                    "Kiro stream produced no complete first event before the token-idle deadline; retrying"
                );
                tokio::time::sleep(delay).await;
                response = call_kiro_generate_for_route_with_usage(
                    route,
                    ctx.route_store,
                    ctx.rpm_limiter,
                    ctx.upstream_url.to_string(),
                    ctx.request_body,
                    ctx.usage_meta,
                )
                .await?;
            },
            Err(KiroStreamPeekError::TokenIdleTimeout) => {
                record_kiro_timeout(ctx.usage_meta, KiroTimeoutDiagnostic {
                    phase: "response_first_event",
                    reason: KIRO_STREAM_IDLE_TIMEOUT_REASON,
                    attempt: retry + 1,
                    timeout_ms: route.stream_idle_timeout_ms,
                    received_output_tokens: 0,
                    attempt_received_output_tokens: 0,
                    retry_action: "route_failure",
                });
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::GATEWAY_TIMEOUT,
                    "kiro upstream produced no complete event before the token-idle deadline"
                        .to_string(),
                    KiroRouteFailureKind::RetryNext,
                ));
            },
            Err(KiroStreamPeekError::Decode(err)) => {
                tracing::error!(
                    model = %ctx.model,
                    error = %err,
                    "Failed to decode Kiro upstream stream before sending any response bytes"
                );
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::BAD_GATEWAY,
                    format!("failed to decode kiro upstream stream: {err}"),
                    KiroRouteFailureKind::RetryNext,
                ));
            },
            Err(KiroStreamPeekError::Read(err)) => {
                tracing::error!(
                    model = %ctx.model,
                    error = %err,
                    "Failed to read Kiro upstream stream before sending any response bytes"
                );
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::BAD_GATEWAY,
                    format!("failed to read kiro upstream stream: {err}"),
                    KiroRouteFailureKind::RetryNext,
                ));
            },
        }
    }
}

async fn prepare_kiro_non_stream_response_for_route(
    initial_response: reqwest::Response,
    route: &ProviderKiroRoute,
    ctx: KiroStreamPrepareContext<'_>,
) -> Result<super::kiro_responses::BufferedTurn, KiroRouteFailure> {
    let recovery_features = resolve_kiro_runtime_features(route, ctx.route_store).await;
    let mut retry_budget = super::kiro_stream_retry::KiroStreamRetryBudget::default();
    let mut response = initial_response;
    let max_retries = KIRO_EMPTY_STREAM_MAX_RETRIES;
    let mut attempts = 0;
    loop {
        let retry = attempts;
        attempts += 1;
        let status = response.status();
        let events = match super::kiro_timeout::read_response_body(
            super::kiro_responses::BufferedTurn::Pending(response),
            ctx.request_body.plan().protocol,
            route.stream_idle_timeout_ms,
            ctx.usage_meta,
            retry + 1,
            ctx.stream_error_retry_enabled,
            recovery_features.stall_tool_continuation_enabled,
        )
        .await
        {
            Ok(bytes) => bytes,
            Err(error)
                if retry_budget.try_body_retry(
                    &error,
                    ctx.stream_error_retry_enabled
                        && retry < max_retries
                        && ctx.usage_meta.kiro_same_account_retry_available(),
                    recovery_features.stall_reasoning_retry_enabled,
                    retry + 1,
                ) =>
            {
                tracing::warn!(
                    model = %ctx.model,
                    attempt = retry + 1,
                    error = %error,
                    "retrying buffered Kiro request after response-body transport error"
                );
                response = retry_kiro_pre_response_for_route(
                    route,
                    ctx.route_store,
                    ctx.rpm_limiter,
                    ctx.upstream_url,
                    ctx.request_body,
                    ctx.usage_meta,
                    (SameAccountRetryReason::StreamError, None),
                )
                .await?;
                continue;
            },
            Err(error) => {
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::BAD_GATEWAY,
                    format!("failed to read kiro upstream response: {error}"),
                    KiroRouteFailureKind::RetryNext,
                ));
            },
        };
        let failure = events.iter().find_map(KiroRuntimeFailure::from_event);
        if let Some(failure) = failure {
            let disposition =
                kiro_generation_error_disposition(&failure, route.rate_limit_cooldown_seconds);
            let retry_delay = kiro_runtime_failure_retry_delay(&failure);
            match disposition {
                // Let the established non-stream translator preserve its
                // request-repair and user-facing error behavior.
                KiroErrorDisposition::ReturnToClient => {},
                KiroErrorDisposition::RetrySameAccountThenFailover {
                    ..
                } if ctx.stream_error_retry_enabled
                    && retry < max_retries
                    && retry_delay.is_some()
                    && ctx.usage_meta.kiro_same_account_retry_available() =>
                {
                    capture_kiro_runtime_failure_diagnostic(
                        ctx.usage_meta,
                        retry + 1,
                        ctx.model,
                        &failure,
                        true,
                        KiroRetryAction::SameAccount,
                        disposition,
                    );
                    response = retry_kiro_pre_response_for_route(
                        route,
                        ctx.route_store,
                        ctx.rpm_limiter,
                        ctx.upstream_url,
                        ctx.request_body,
                        ctx.usage_meta,
                        (SameAccountRetryReason::StreamError, retry_delay),
                    )
                    .await?;
                    continue;
                },
                KiroErrorDisposition::RetrySameAccountThenFailover {
                    ..
                }
                | KiroErrorDisposition::FailoverWithCooldown {
                    ..
                } => {
                    return Err(retryable_kiro_runtime_route_failure(
                        &failure,
                        disposition,
                        route.rate_limit_cooldown_seconds,
                    ));
                },
            }
        }
        return Ok(super::kiro_responses::BufferedTurn::Decoded(status, events));
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum KiroUpstreamFailureAction {
    QuotaExhausted,
    RateLimited { cooldown: Duration, mark_proxy: bool },
    Fatal,
    AuthRefresh,
    RetryNext,
    RetryableStatus { retry_after: Option<Duration> },
}

pub(super) fn classify_kiro_upstream_failure(
    status: StatusCode,
    headers: &HeaderMap,
    body: &str,
    force_refresh: bool,
    rate_limit_cooldown_seconds: u64,
) -> KiroUpstreamFailureAction {
    // Kiro Runtime uses HTTP 402 for account credit/quota exhaustion. The
    // response is not always the structured MONTHLY_REQUEST_COUNT payload;
    // some accounts return only "You have reached the limit.". Treat every
    // 402 as account-scoped quota failure so the route loop can mark that
    // account and continue with a fallback candidate.
    if status == StatusCode::PAYMENT_REQUIRED {
        return KiroUpstreamFailureAction::QuotaExhausted;
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        if let Some(cooldown) = kiro_rate_limit_cooldown(headers, body, rate_limit_cooldown_seconds)
        {
            return KiroUpstreamFailureAction::RateLimited {
                cooldown,
                mark_proxy: false,
            };
        }
    }
    if status == StatusCode::BAD_REQUEST {
        return transient_invalid_model_cooldown(body)
            .map(|_| KiroUpstreamFailureAction::RetryNext)
            .unwrap_or(KiroUpstreamFailureAction::Fatal);
    }
    if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        let lower = body.to_ascii_lowercase();
        if ["account is disabled", "account disabled", "account is suspended", "account suspended"]
            .iter()
            .any(|reason| lower.contains(reason))
        {
            return KiroUpstreamFailureAction::Fatal;
        }
        let reason = serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|body| {
                body.get("reason")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            });
        if matches!(reason.as_deref(), Some("FEATURE_NOT_SUPPORTED" | "TEMPORARILY_SUSPENDED")) {
            return KiroUpstreamFailureAction::Fatal;
        }
        return if force_refresh {
            KiroUpstreamFailureAction::RetryNext
        } else {
            KiroUpstreamFailureAction::AuthRefresh
        };
    }
    if status == StatusCode::REQUEST_TIMEOUT || status.is_server_error() {
        return KiroUpstreamFailureAction::RetryableStatus {
            retry_after: kiro_retry_after_unclamped_duration(headers, body),
        };
    }
    KiroUpstreamFailureAction::Fatal
}

pub(super) fn is_invalid_kiro_thinking_signature(body: &str) -> bool {
    let normalized = body.to_ascii_uppercase();
    normalized.contains("THINKING_SIGNATURE_INVALID")
        || normalized.contains("INVALID THINKING SIGNATURE")
}

async fn record_same_account_retry_and_sleep(
    usage_meta: &mut ProviderUsageMetadata,
    reason: SameAccountRetryReason,
    retry_after: Option<Duration>,
) -> bool {
    if !usage_meta.kiro_same_account_retry_available() {
        return false;
    }
    let Some(delay) = same_account_retry_delay(reason, retry_after) else {
        return false;
    };
    usage_meta.record_kiro_same_account_retry(reason, delay);
    tokio::time::sleep(delay).await;
    true
}

async fn retry_kiro_rate_limit(
    usage_meta: &mut ProviderUsageMetadata,
    status: StatusCode,
    headers: &HeaderMap,
    body: &str,
) -> bool {
    if status != StatusCode::TOO_MANY_REQUESTS
        || super::errors::daily_request_limit_cooldown(body).is_some()
    {
        return false;
    }
    let hint = kiro_retry_after_unclamped_duration(headers, body);
    let Some(delay) = same_account_retry_delay(SameAccountRetryReason::RateLimited, hint) else {
        return false;
    };
    let Some(retry) = usage_meta.kiro_level_retries.try_rate_limit_retry() else {
        return false;
    };
    let delay = if hint.is_some() { delay } else { delay * (1 << (retry - 1)) };
    usage_meta.record_same_account_retry(SameAccountRetryReason::RateLimited, delay);
    tokio::time::sleep(delay).await;
    true
}

pub(crate) async fn call_kiro_generate_for_route(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm_limiter: &RpmLimiter,
    upstream_url: String,
    conversation: Conversation,
) -> Result<(Protocol, reqwest::Response), KiroRouteFailure> {
    let mut usage_meta = ProviderUsageMetadata::synthetic_request("POST", upstream_url.clone());
    check_dispatch_credit(route, &usage_meta)?;
    check_model_cooldown(route, &conversation.model)?;
    let features = resolve_kiro_runtime_features(route, route_store).await;
    super::kiro_suspension::check_features(&features)?;
    let request_body = compile_single(conversation, features.create_response_enabled, route)?;
    call_kiro_generate_for_route_inner(
        route,
        route_store,
        rpm_limiter,
        upstream_url,
        &request_body,
        &mut usage_meta,
    )
    .await
    .map(|response| (request_body.plan().protocol, response))
}

fn compile_single(
    conversation: Conversation,
    create_response: bool,
    route: &ProviderKiroRoute,
) -> Result<Compiled, KiroRouteFailure> {
    EffectiveRequest::new(Arc::new(conversation), Protocol::select(create_response))
        .compile(route.profile_arn.as_deref())
        .map_err(|_| {
            KiroRouteFailure::synthetic(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Kiro request encoding failed".into(),
                KiroRouteFailureKind::Fatal,
            )
        })
}

pub(super) async fn call_kiro_generate_for_route_with_usage(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm_limiter: &RpmLimiter,
    upstream_url: String,
    request_body: &Compiled,
    usage_meta: &mut ProviderUsageMetadata,
) -> Result<reqwest::Response, KiroRouteFailure> {
    let deadline = usage_meta.kiro_level_retries.first_output_deadline();
    let generation = call_kiro_generate_for_route_inner(
        route,
        route_store,
        rpm_limiter,
        upstream_url,
        request_body,
        usage_meta,
    );
    let Some(deadline) = deadline else {
        return generation.await;
    };
    tokio::select! {
        biased;
        () = tokio::time::sleep_until(deadline) => {}
        result = generation => return result,
    }
    record_kiro_timeout(usage_meta, KiroTimeoutDiagnostic {
        phase: "native_dispatch",
        reason: KIRO_FIRST_OUTPUT_TIMEOUT_REASON,
        attempt: usize::try_from(
            usage_meta
                .kiro_level_retries
                .accounts_attempted
                .load(Ordering::Relaxed),
        )
        .unwrap_or(usize::MAX)
        .max(1),
        timeout_ms: KIRO_NATIVE_FIRST_OUTPUT_BUDGET.as_millis() as u64,
        received_output_tokens: 0,
        attempt_received_output_tokens: 0,
        retry_action: "next_layer",
    });
    usage_meta.capture_error_class(KIRO_FIRST_OUTPUT_TIMEOUT_REASON);
    Err(KiroRouteFailure::synthetic(
        StatusCode::GATEWAY_TIMEOUT,
        KIRO_FIRST_OUTPUT_TIMEOUT_MESSAGE.into(),
        KiroRouteFailureKind::NextLayer,
    ))
}

pub(super) async fn call_kiro_classifier_once(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    request: Conversation,
    usage_meta: &mut ProviderUsageMetadata,
    invocation_id: &str,
    attempt: usize,
    target: super::kiro_decision::Target<'_>,
) -> Result<(Protocol, reqwest::Response), KiroRouteFailure> {
    let hydrated = hydrate_kiro_route_for_dispatch(route.clone(), route_store)
        .await
        .map_err(|response| {
            KiroRouteFailure::synthetic(
                response.status(),
                "decision account credentials unavailable".into(),
                KiroRouteFailureKind::RetryNext,
            )
        })?;
    let route = &hydrated;
    use super::kiro_decision::Target;
    let check_pool = |route: &ProviderKiroRoute, usage_meta: &ProviderUsageMetadata| {
        check_dispatch_credit(route, usage_meta)?;
        check_model_cooldown(route, target.model())?;
        if let Target::Pool {
            model,
            policy,
            ..
        } = target
        {
            if !super::kiro_capabilities::review_membership(route, policy)
                .is_some_and(|(member, _)| member.models.iter().any(|id| id == model))
            {
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "review pool membership changed".into(),
                    KiroRouteFailureKind::RetryNext,
                ));
            }
        }
        Ok(())
    };
    check_pool(route, usage_meta)?;
    if let Target::Pool {
        model,
        rpm,
        ..
    } = target
    {
        // Older rows prove only catalog IDs, not profile or non-Claude consent.
        // Confirm just this account while holding its normal lease, before
        // sending review content. No scan on a cold start.
        if super::kiro_capabilities::pool_catalog::needs_confirmation(route, model) {
            let confirmed = super::kiro_capabilities::resolve_kiro_model_catalog(
                route,
                route_store,
                Some(model),
                rpm,
            )
            .await;
            if !matches!(confirmed, Ok(Some(_)))
                || super::kiro_capabilities::pool_catalog::needs_confirmation(route, model)
            {
                return Err(KiroRouteFailure::synthetic(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "review pool catalog could not be confirmed".into(),
                    KiroRouteFailureKind::RetryNext,
                ));
            }
            check_pool(route, usage_meta)?;
        }
    }
    let features = resolve_kiro_runtime_features(route, route_store).await;
    super::kiro_suspension::check_features(&features)?;
    let request_body = compile_single(
        request,
        match target {
            Target::Auxiliary(_) => features.auxiliary_create_response_enabled,
            Target::Classifier(_) => false,
            Target::Pool { .. } => features.create_response_enabled,
        },
        route,
    )?;
    let mut runtime =
        super::kiro_protocol::runtime_headers(&features, usage_meta, Some(&request_body));
    runtime.invocation_id = invocation_id.to_owned();
    runtime.attempt = attempt;
    runtime.max_attempts =
        if matches!(target, Target::Pool { .. }) { 1 } else { super::kiro_decision::MAX_ATTEMPTS };
    usage_meta.kiro_model_fallback_header = None;
    let context = kiro_refresh::ensure_context_for_route(route, route_store, false)
        .await
        .map_err(|error| kiro_auth_refresh_failure(&error))?;
    // Reserve per physical attempt, after credential preparation. Classifiers
    // join this window when the operator enables the account-wide ceiling.
    let current = continuation_account(route, route_store, usage_meta).await?;
    check_pool(&current, usage_meta)?;
    let reservation = target
        .rpm()
        .map(|limiter| {
            limiter.try_reserve(
                &kiro_rpm_scope(&route.routing_identity),
                current.account_request_rpm_limit,
                Instant::now(),
            )
        })
        .transpose()
        .map_err(|rejection| local_kiro_rpm_failure(route, rejection))?;
    let url = format!(
        "{}/generateAssistantResponse",
        kiro_refresh::runtime_upstream_base_url(&route.api_region)
    );
    send_kiro_generate_request(route, &context, url, &request_body, usage_meta, reservation, &runtime)
        .await
        .map(|response| (request_body.plan().protocol, response))
        .map_err(|_error| {
            KiroRouteFailure::synthetic(
                StatusCode::BAD_GATEWAY,
                "decision upstream transport failed".into(),
                KiroRouteFailureKind::RetryNext,
            )
        })
}

// A held concurrency permit protects a slot, not the lifetime of a route.
// Re-read the active account at the physical continuation boundary. Never
// silently move already-compiled history to a new identity or proxy.
async fn continuation_account(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    meta: &ProviderUsageMetadata,
) -> Result<ProviderKiroRoute, KiroRouteFailure> {
    let unavailable = || {
        KiroRouteFailure::synthetic(
            StatusCode::SERVICE_UNAVAILABLE,
            "Kiro continuation account is unavailable or has changed".into(),
            KiroRouteFailureKind::RetryNext,
        )
    };
    let mut current = route_store
        .resolve_kiro_account_route(&route.account_name)
        .await
        .map_err(|_| unavailable())?
        .filter(|candidate| {
            candidate.account_name == route.account_name
                && candidate.routing_identity == route.routing_identity
                && !candidate.auth_json.trim().is_empty()
                && candidate.proxy == route.proxy
                && candidate.profile_arn == route.profile_arn
                && candidate.api_region.eq_ignore_ascii_case(&route.api_region)
        })
        .ok_or_else(unavailable)?;
    // A route alias or intervening policy change can only tighten this turn.
    current.account_request_rpm_limit = current
        .account_request_rpm_limit
        .min(route.account_request_rpm_limit);
    current.minimum_remaining_credits_before_block = current
        .minimum_remaining_credits_before_block
        .max(route.minimum_remaining_credits_before_block);
    check_dispatch_credit(&current, meta)?;
    Ok(current)
}

fn check_dispatch_credit(
    route: &ProviderKiroRoute,
    meta: &ProviderUsageMetadata,
) -> Result<(), KiroRouteFailure> {
    if let Some(scheduler) = meta.kiro_level_retries.scheduler.get() {
        if meta
            .kiro_refusal_turn
            .as_ref()
            .is_some_and(|turn| turn.active(&scheduler.refusals))
        {
            return Err(KiroRouteFailure::synthetic(
                StatusCode::FORBIDDEN,
                "Kiro previously refused this history".into(),
                KiroRouteFailureKind::Fatal,
            ));
        }
        if scheduler
            .refusals
            .account(&route.routing_identity)
            .is_some()
        {
            return Err(KiroRouteFailure::synthetic(
                StatusCode::SERVICE_UNAVAILABLE,
                "Kiro account is in temporary cooldown".into(),
                KiroRouteFailureKind::RetryNext,
            ));
        }
    }
    let allowed = match meta.kiro_level_retries.scheduler.get() {
        Some(scheduler) => super::route_selection::credit_available(route, scheduler),
        None => route.credit_allows_dispatch(),
    };
    if !allowed || (meta.kiro_classifier_request && !route.has_review_credit()) {
        return Err(KiroRouteFailure::synthetic(
            StatusCode::SERVICE_UNAVAILABLE,
            "Kiro account does not meet the credit reserve".into(),
            KiroRouteFailureKind::RetryNext,
        ));
    }
    Ok(())
}

fn check_model_cooldown(route: &ProviderKiroRoute, model: &str) -> Result<(), KiroRouteFailure> {
    if model_available(route, model) == Some(false) {
        return Err(KiroRouteFailure::synthetic(
            StatusCode::BAD_REQUEST,
            "model is cooling down on this account".into(),
            KiroRouteFailureKind::RetryNext,
        ));
    }
    Ok(())
}

async fn call_kiro_generate_for_route_inner(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm_limiter: &RpmLimiter,
    upstream_url: String,
    request_body: &Compiled,
    usage_meta: &mut ProviderUsageMetadata,
) -> Result<reqwest::Response, KiroRouteFailure> {
    let model = request_body.plan().conversation.model.as_str();
    check_dispatch_credit(route, usage_meta)?;
    check_model_cooldown(route, model)?;
    let features = resolve_kiro_runtime_features(route, route_store).await;
    super::kiro_suspension::check_features(&features)?;
    let mut runtime_headers =
        super::kiro_protocol::runtime_headers(&features, usage_meta, Some(request_body));
    runtime_headers.max_attempts = KIRO_SAME_ACCOUNT_MAX_ATTEMPTS;
    let mut force_refresh = false;
    let mut last_failure: Option<KiroRouteFailure> = None;
    let mut request_body = request_body.clone();
    let mut invalid_signature_retried = false;
    for attempt in 0..KIRO_SAME_ACCOUNT_MAX_ATTEMPTS {
        runtime_headers.attempt = attempt + 1;
        let call_ctx =
            match kiro_refresh::ensure_context_for_route(route, route_store, force_refresh).await {
                Ok(ctx) => ctx,
                Err(err) => {
                    tracing::warn!(
                        account_name = %route.account_name,
                        error = %err,
                        "account authentication refresh failed"
                    );
                    return Err(kiro_auth_refresh_failure(&err));
                },
            };
        check_dispatch_credit(route, usage_meta)?;
        check_model_cooldown(route, model)?;
        let limit = if attempt > 0
            || usage_meta.protocol_trace.last_account().as_deref() == Some(&route.account_name)
        {
            let current = continuation_account(route, route_store, usage_meta).await?;
            check_model_cooldown(&current, model)?;
            current.account_request_rpm_limit
        } else {
            route.account_request_rpm_limit
        };
        let rpm_reservation = dispatch_rpm(rpm_limiter, usage_meta.kiro_classifier_request)
            .map(|limiter| {
                limiter.try_reserve(&kiro_rpm_scope(&route.routing_identity), limit, Instant::now())
            })
            .transpose()
            .map_err(|rejection| local_kiro_rpm_failure(route, rejection))?;
        let response = match send_kiro_generate_request(
            route,
            &call_ctx,
            upstream_url.clone(),
            &request_body,
            usage_meta,
            rpm_reservation,
            &runtime_headers,
        )
        .await
        {
            Ok(response) => response,
            Err(err) => {
                let headers_timeout = is_kiro_upstream_headers_timeout(&err);
                if headers_timeout {
                    let has_model_successor = usage_meta
                        .kiro_level_retries
                        .first_output_deadline()
                        .is_some();
                    let will_retry = !has_model_successor
                        && attempt + 1 < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                        && usage_meta.kiro_same_account_retry_available();
                    record_kiro_headers_timeout(
                        usage_meta,
                        route.upstream_headers_timeout_ms,
                        attempt + 1,
                        if has_model_successor {
                            "next_layer"
                        } else if will_retry {
                            "same_account"
                        } else {
                            "route_failure"
                        },
                    );
                    tracing::warn!(
                        account_name = %route.account_name,
                        routing_identity = %route.routing_identity,
                        upstream_url = %upstream_url,
                        attempt = attempt + 1,
                        timeout_ms = route.upstream_headers_timeout_ms,
                        "Kiro upstream did not return HTTP response headers before the deadline"
                    );
                    if has_model_successor {
                        usage_meta.capture_error_class(KIRO_HEADERS_TIMEOUT_REASON);
                        return Err(KiroRouteFailure::synthetic(
                            StatusCode::GATEWAY_TIMEOUT,
                            err.to_string(),
                            KiroRouteFailureKind::NextLayer,
                        ));
                    }
                }
                last_failure = Some(KiroRouteFailure::synthetic(
                    if headers_timeout {
                        StatusCode::GATEWAY_TIMEOUT
                    } else {
                        StatusCode::BAD_GATEWAY
                    },
                    format!("kiro upstream transport failure: {err}"),
                    KiroRouteFailureKind::RetryNext,
                ));
                if attempt + 1 < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && record_same_account_retry_and_sleep(
                        usage_meta,
                        if headers_timeout {
                            SameAccountRetryReason::UpstreamHeadersTimeout
                        } else {
                            SameAccountRetryReason::Transport
                        },
                        None,
                    )
                    .await
                {
                    continue;
                }
                return Err(last_failure.expect("kiro transport failure should be captured"));
            },
        };
        if response.status().is_success() {
            usage_meta.kiro_upstream_request_id = response
                .headers()
                .get("x-amzn-requestid")
                .or_else(|| response.headers().get("x-amzn-request-id"))
                .and_then(|value| value.to_str().ok())
                .and_then(super::kiro_policy::kiro_diagnostic_id)
                .map(str::to_owned);
            return Ok(response);
        }
        let status = response.status();
        let headers = response.headers().clone();
        let failure = KiroRouteFailure::from_response(response, KiroRouteFailureKind::Fatal).await;
        let body = failure.body_text();
        if super::kiro_suspension::detected(status, &failure.body) {
            let result = super::kiro_suspension::disable(route, route_store, Some(&call_ctx.access_token)).await;
            return Err(failure.with_kind(KiroRouteFailureKind::Suspended(result)));
        }
        if status == StatusCode::BAD_REQUEST && transient_invalid_model_cooldown(&body).is_some() {
                super::kiro_capabilities::reject_model(route, model);
                super::claude_access::observe_rejection(route, route_store, model).await;
                annotate_selection(usage_meta,serde_json::json!({"runtime_rejection":"INVALID_MODEL_ID","model_cooldown_seconds":180}));
            return Err(failure.with_kind(KiroRouteFailureKind::RetryNext));
        }
        let auth_retry_used = force_refresh
            || !features.auth_expiry_retry_enabled
            || usage_meta
                .retry
                .same_account_retry_reasons
                .iter()
                .any(|reason| reason == "auth_refresh");
        match classify_kiro_upstream_failure(
            status,
            &headers,
            &body,
            auth_retry_used,
            route.rate_limit_cooldown_seconds,
        ) {
            KiroUpstreamFailureAction::QuotaExhausted => {
                return Err(failure.with_kind(KiroRouteFailureKind::QuotaExhausted));
            },
            KiroUpstreamFailureAction::RateLimited {
                cooldown,
                mark_proxy,
            } => {
                if attempt + 1 < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && retry_kiro_rate_limit(usage_meta, status, &headers, &body).await
                {
                    continue;
                }
                return Err(failure
                    .with_kind(KiroRouteFailureKind::RateLimited {
                        cooldown,
                        mark_proxy,
                    })
                    .with_retry_after(Some(cooldown)));
            },
            KiroUpstreamFailureAction::Fatal
                if !invalid_signature_retried
                    && attempt + 1 < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && usage_meta.kiro_same_account_retry_available()
                    && is_invalid_kiro_thinking_signature(&body)
                    && request_body.without_reasoning() =>
            {
                invalid_signature_retried = true;
                record_same_account_retry_and_sleep(
                    usage_meta,
                    SameAccountRetryReason::InvalidThinkingSignature,
                    None,
                )
                .await;
                continue;
            },
            KiroUpstreamFailureAction::Fatal => {
                return Err(failure.with_kind(KiroRouteFailureKind::Fatal));
            },
            KiroUpstreamFailureAction::AuthRefresh => {
                force_refresh = true;
                last_failure = Some(failure.with_kind(KiroRouteFailureKind::RetryNext));
                if attempt + 1 < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && record_same_account_retry_and_sleep(
                        usage_meta,
                        SameAccountRetryReason::AuthRefresh,
                        None,
                    )
                    .await
                {
                    continue;
                }
                return Err(last_failure.expect("auth refresh failure should be captured"));
            },
            KiroUpstreamFailureAction::RetryNext => {
                return Err(failure.with_kind(KiroRouteFailureKind::RetryNext));
            },
            KiroUpstreamFailureAction::RetryableStatus {
                retry_after,
            } => {
                last_failure = Some(
                    failure
                        .with_kind(KiroRouteFailureKind::RetryNext)
                        .with_retry_after(retry_after),
                );
                if attempt + 1 < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && record_same_account_retry_and_sleep(
                        usage_meta,
                        SameAccountRetryReason::RetryableStatus,
                        retry_after,
                    )
                    .await
                {
                    continue;
                }
                return Err(last_failure.expect("retryable kiro failure should be captured"));
            },
        }
    }
    Err(last_failure.unwrap_or_else(|| {
        KiroRouteFailure::synthetic(
            StatusCode::BAD_GATEWAY,
            "kiro upstream request failed".to_string(),
            KiroRouteFailureKind::RetryNext,
        )
    }))
}
pub async fn call_kiro_mcp_for_route(
    route: &ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
    rpm_limiter: &RpmLimiter,
    request_body: &str,
    usage_meta: &mut ProviderUsageMetadata,
) -> Result<McpResponse, KiroRouteFailure> {
    check_dispatch_credit(route, usage_meta)?;
    let features = resolve_kiro_runtime_features(route, route_store).await;
    super::kiro_suspension::check_features(&features)?;
    let mut runtime_headers = super::kiro_protocol::runtime_headers(&features, usage_meta, None);
    runtime_headers.max_attempts = KIRO_SAME_ACCOUNT_MAX_ATTEMPTS;
    let upstream_url = format!(
        "{}{}",
        kiro_refresh::runtime_upstream_base_url(&route.api_region),
        MCP_INVOKE_PATH
    );
    let mut force_refresh = false;
    let mut last_failure: Option<KiroRouteFailure> = None;
    let mut attempt = 0usize;
    let response = loop {
        if attempt >= KIRO_SAME_ACCOUNT_MAX_ATTEMPTS {
            break Err(last_failure.unwrap_or_else(|| {
                KiroRouteFailure::synthetic(
                    StatusCode::BAD_GATEWAY,
                    "kiro mcp upstream request failed".to_string(),
                    KiroRouteFailureKind::RetryNext,
                )
            }));
        }
        let call_ctx = match kiro_refresh::ensure_context_for_route_requiring_profile(
            route,
            route_store,
            force_refresh,
        )
        .await
        {
            Ok(ctx) => ctx,
            Err(err) => {
                tracing::warn!(
                    account_name = %route.account_name,
                    error = %err,
                    "account authentication refresh failed"
                );
                break Err(kiro_auth_refresh_failure(&err));
            },
        };
        attempt += 1;
        runtime_headers.attempt = attempt;
        check_dispatch_credit(route, usage_meta)?;
        let current = continuation_account(route, route_store, usage_meta).await?;
        let rpm_reservation = match rpm_limiter.try_reserve(
            &kiro_rpm_scope(&route.routing_identity),
            current.account_request_rpm_limit,
            Instant::now(),
        ) {
            Ok(reservation) => reservation,
            Err(rejection) => break Err(local_kiro_rpm_failure(route, rejection)),
        };
        let response = match send_kiro_mcp_request(
            route,
            &call_ctx,
            upstream_url.clone(),
            request_body.to_string(),
            usage_meta,
            rpm_reservation,
            &runtime_headers,
        )
        .await
        {
            Ok(response) => response,
            Err(err) => {
                let headers_timeout = is_kiro_upstream_headers_timeout(&err);
                if headers_timeout {
                    let will_retry = attempt < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                        && usage_meta.kiro_same_account_retry_available();
                    record_kiro_headers_timeout(
                        usage_meta,
                        route.upstream_headers_timeout_ms,
                        attempt,
                        if will_retry { "same_account" } else { "route_failure" },
                    );
                    tracing::warn!(
                        account_name = %route.account_name,
                        routing_identity = %route.routing_identity,
                        upstream_url = %upstream_url,
                        attempt,
                        timeout_ms = route.upstream_headers_timeout_ms,
                        "Kiro MCP upstream did not return HTTP response headers before the deadline"
                    );
                }
                last_failure = Some(KiroRouteFailure::synthetic(
                    if headers_timeout {
                        StatusCode::GATEWAY_TIMEOUT
                    } else {
                        StatusCode::BAD_GATEWAY
                    },
                    format!("kiro mcp transport failure: {err}"),
                    KiroRouteFailureKind::RetryNext,
                ));
                if attempt < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && record_same_account_retry_and_sleep(
                        usage_meta,
                        if headers_timeout {
                            SameAccountRetryReason::UpstreamHeadersTimeout
                        } else {
                            SameAccountRetryReason::Transport
                        },
                        None,
                    )
                    .await
                {
                    continue;
                }
                break Err(last_failure.expect("mcp transport failure should be captured"));
            },
        };
        if response.status().is_success() {
            break Ok(response);
        }
        let status = response.status();
        let headers = response.headers().clone();
        let failure = KiroRouteFailure::from_response(response, KiroRouteFailureKind::Fatal).await;
        if super::kiro_suspension::detected(status, &failure.body) {
            let result =
                super::kiro_suspension::disable(route, route_store, Some(&call_ctx.access_token))
                    .await;
            break Err(failure.with_kind(KiroRouteFailureKind::Suspended(result)));
        }
        let body = failure.body_text();
        match classify_kiro_upstream_failure(
            status,
            &headers,
            &body,
            force_refresh,
            route.rate_limit_cooldown_seconds,
        ) {
            KiroUpstreamFailureAction::QuotaExhausted => {
                break Err(failure.with_kind(KiroRouteFailureKind::QuotaExhausted));
            },
            KiroUpstreamFailureAction::RateLimited {
                cooldown,
                mark_proxy,
            } => {
                if attempt < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && retry_kiro_rate_limit(usage_meta, status, &headers, &body).await
                {
                    continue;
                }
                break Err(failure
                    .with_kind(KiroRouteFailureKind::RateLimited {
                        cooldown,
                        mark_proxy,
                    })
                    .with_retry_after(Some(cooldown)));
            },
            KiroUpstreamFailureAction::Fatal => {
                break Err(failure.with_kind(KiroRouteFailureKind::Fatal));
            },
            KiroUpstreamFailureAction::AuthRefresh => {
                force_refresh = true;
                last_failure = Some(failure.with_kind(KiroRouteFailureKind::RetryNext));
                if attempt < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && record_same_account_retry_and_sleep(
                        usage_meta,
                        SameAccountRetryReason::AuthRefresh,
                        None,
                    )
                    .await
                {
                    continue;
                }
                break Err(last_failure.expect("MCP auth refresh failure should be captured"));
            },
            KiroUpstreamFailureAction::RetryNext => {
                break Err(failure.with_kind(KiroRouteFailureKind::RetryNext));
            },
            KiroUpstreamFailureAction::RetryableStatus {
                retry_after,
            } => {
                last_failure = Some(
                    failure
                        .with_kind(KiroRouteFailureKind::RetryNext)
                        .with_retry_after(retry_after),
                );
                if attempt < KIRO_SAME_ACCOUNT_MAX_ATTEMPTS
                    && record_same_account_retry_and_sleep(
                        usage_meta,
                        SameAccountRetryReason::RetryableStatus,
                        retry_after,
                    )
                    .await
                {
                    continue;
                }
                break Err(last_failure.expect("retryable mcp failure should be captured"));
            },
        }
    }?;
    let body = response.text().await.map_err(|err| {
        KiroRouteFailure::synthetic(
            StatusCode::BAD_GATEWAY,
            format!("read kiro mcp response body: {err}"),
            KiroRouteFailureKind::RetryNext,
        )
    })?;
    let mcp_response = serde_json::from_str::<McpResponse>(&body).map_err(|err| {
        KiroRouteFailure::synthetic(
            StatusCode::BAD_GATEWAY,
            format!("parse kiro mcp response body: {err}; body={body}"),
            KiroRouteFailureKind::Fatal,
        )
    })?;
    if let Some(error) = &mcp_response.error {
        return Err(KiroRouteFailure::synthetic(
            StatusCode::BAD_GATEWAY,
            format!(
                "MCP error: {} - {}",
                error.code.unwrap_or(-1),
                error.message.as_deref().unwrap_or("Unknown error")
            ),
            KiroRouteFailureKind::Fatal,
        ));
    }
    Ok(mcp_response)
}
fn refreshed_runtime_url(
    url: &str,
    route: &ProviderKiroRoute,
    auth: &llm_access_kiro::auth_file::KiroAuthRecord,
) -> anyhow::Result<String> {
    if ["KIRO_RUNTIME_UPSTREAM_BASE_URL", "KIRO_UPSTREAM_BASE_URL"]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
    {
        return Ok(url.to_string());
    }
    let mut parsed = reqwest::Url::parse(url)?;
    if parsed.host_str() == Some(format!("runtime.{}.kiro.dev", route.api_region).as_str()) {
        parsed.set_host(Some(&format!("runtime.{}.kiro.dev", auth.effective_api_region())))?;
    }
    Ok(parsed.to_string())
}

async fn send_kiro_generate_request(
    route: &ProviderKiroRoute,
    call_ctx: &kiro_refresh::KiroCallContext,
    mut upstream_url: String,
    compiled: &Compiled,
    usage_meta: &mut ProviderUsageMetadata,
    rpm_reservation: Option<super::RpmReservation>,
    runtime: &crate::kiro_headers::KiroRuntimeHeaders,
) -> anyhow::Result<reqwest::Response> {
    upstream_url = refreshed_runtime_url(&upstream_url, route, &call_ctx.auth)?;
    let client = provider_client(route.proxy.as_ref())?;
    let request_body = compiled.body_for_profile(call_ctx.auth.profile_arn.as_deref())?;
    if compiled.plan().protocol == Protocol::Responses {
        let mut url = reqwest::Url::parse(&upstream_url)?;
        url.set_path(compiled.plan().protocol.path());
        url.set_query(None);
        upstream_url = url.to_string();
    }
    if route.full_request_logging_enabled && !usage_meta.kiro_classifier_request {
        usage_meta.upstream_request_body_json = Some(request_body.clone());
    }
    let mut request = add_kiro_upstream_headers(
        client.post(&upstream_url),
        &upstream_url,
        &call_ctx.access_token,
        Some(&call_ctx.auth),
        runtime,
    )?
    .header(
        "x-amzn-kiro-fallback",
        usage_meta
            .kiro_model_fallback_header
            .as_deref()
            .unwrap_or("0;max=0"),
    )
    .body(request_body);
    if runtime.create_response {
        request = request.header("x-amzn-kiro-origin", "AI_EDITOR");
        if let Some(profile) = call_ctx.auth.profile_arn.as_deref() {
            request = request.header("x-amzn-kiro-profile", profile);
        }
    }
    let info = super::upstream_protocol::SendInfo {
        protocol: compiled.plan().protocol.into(),
        account: &route.account_name,
        model: Some(&compiled.plan().conversation.model),
        scope: if usage_meta.kiro_classifier_request { "review" } else { "inference" },
    };
    let response = send_kiro_upstream_request_with_headers_timeout(
        route,
        &client,
        request,
        usage_meta,
        rpm_reservation,
        info,
    )
    .await?;
    if runtime.create_response {
        super::kiro_responses::normalize_error(response).await
    } else {
        Ok(response)
    }
}
async fn send_kiro_mcp_request(
    route: &ProviderKiroRoute,
    call_ctx: &kiro_refresh::KiroCallContext,
    upstream_url: String,
    request_body: String,
    usage_meta: &mut ProviderUsageMetadata,
    rpm_reservation: super::RpmReservation,
    runtime: &crate::kiro_headers::KiroRuntimeHeaders,
) -> anyhow::Result<reqwest::Response> {
    let upstream_url = refreshed_runtime_url(&upstream_url, route, &call_ctx.auth)?;
    let client = provider_client(route.proxy.as_ref())?;
    let request = add_kiro_mcp_headers(
        client.post(&upstream_url),
        &upstream_url,
        call_ctx.auth.profile_arn.as_deref(),
        &call_ctx.access_token,
        Some(&call_ctx.auth),
        runtime,
    )?
    .body(request_body);
    send_kiro_upstream_request_with_headers_timeout(
        route,
        &client,
        request,
        usage_meta,
        Some(rpm_reservation),
        super::upstream_protocol::SendInfo {
            protocol: super::upstream_protocol::Wire::KiroMcp,
            account: &route.account_name,
            model: None,
            scope: "hosted_tool",
        },
    )
    .await
}

async fn send_kiro_upstream_request_with_headers_timeout(
    route: &ProviderKiroRoute,
    client: &reqwest::Client,
    request: reqwest::RequestBuilder,
    usage_meta: &mut ProviderUsageMetadata,
    rpm_reservation: Option<super::RpmReservation>,
    info: super::upstream_protocol::SendInfo<'_>,
) -> anyhow::Result<reqwest::Response> {
    let timeout_ms = route.upstream_headers_timeout_ms;
    match tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        send_upstream_request(client, request, usage_meta, rpm_reservation, info),
    )
    .await
    {
        Ok(result) => {
            let response = result?;
            if response.status() == StatusCode::PAYMENT_REQUIRED {
                if let Some(scheduler) = usage_meta.kiro_level_retries.scheduler.get() {
                    scheduler.mark_quota_exhausted(&route.routing_identity, now_millis());
                }
            }
            Ok(response)
        },
        Err(_) => {
            usage_meta.protocol_trace.timed_out();
            Err(anyhow::Error::new(KiroUpstreamHeadersTimeout { timeout_ms }))
        },
    }
}
fn has_remaining_kiro_candidate(
    routes: &[ProviderKiroRoute],
    failed_accounts: &HashSet<String>,
    current_account_name: &str,
) -> bool {
    routes.iter().any(|candidate| {
        candidate.account_name != current_account_name
            && !failed_accounts.contains(&candidate.account_name)
    })
}

pub(super) fn normalize_kiro_limits(routes: &mut [ProviderKiroRoute]) {
    let mut limits = HashMap::new();
    for route in routes.iter() {
        let rpm = route.account_request_rpm_limit;
        let concurrency = route
            .account_request_max_concurrency
            .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY)
            .max(1);
        let entry = limits.entry(route.routing_identity.clone()).or_insert((rpm, concurrency));
        entry.0 = entry.0.min(rpm);
        entry.1 = entry.1.min(concurrency);
    }
    for route in routes {
        let (rpm, concurrency) = limits[&route.routing_identity];
        route.account_request_rpm_limit = rpm;
        route.account_request_max_concurrency = Some(concurrency);
    }
}

pub(super) fn kiro_rpm_scope(routing_identity: &str) -> String {
    format!("kiro:{routing_identity}")
}

pub(super) fn dispatch_rpm(rpm: &RpmLimiter, classifier: bool) -> Option<&RpmLimiter> {
    (!classifier || rpm.scope_ceiling("kiro:").is_some()).then_some(rpm)
}

fn local_kiro_rpm_failure(
    route: &ProviderKiroRoute,
    rejection: RpmLimitRejection,
) -> KiroRouteFailure {
    KiroRouteFailure::synthetic(
        StatusCode::TOO_MANY_REQUESTS,
        format!(
            "account_rpm_limit_exceeded: account `{}` has {}/{} request starts in the rolling 60s \
             window; retry after {}s",
            route.account_name,
            rejection.observed,
            rejection.limit,
            rejection
                .retry_after
                .as_secs()
                .saturating_add(u64::from(rejection.retry_after.subsec_nanos() > 0))
                .max(1)
        ),
        KiroRouteFailureKind::LocalRpmLimited(rejection),
    )
}

fn kiro_saved_upstream_rate_limit_failure(body: Bytes) -> KiroRouteFailure {
    KiroRouteFailure {
        status: StatusCode::TOO_MANY_REQUESTS,
        body,
        kind: KiroRouteFailureKind::Fatal,
        retry_after: None,
        runtime_failure: None,
        auth_refresh_failure: false,
    }
}

fn kiro_auth_refresh_failure(error: &anyhow::Error) -> KiroRouteFailure {
    let retry_after = kiro_refresh::transient_refresh_retry_after(error);
    let mut failure = if retry_after.is_some() {
        KiroRouteFailure::synthetic(
            StatusCode::SERVICE_UNAVAILABLE,
            error.to_string(),
            KiroRouteFailureKind::RetryNext,
        )
        .with_retry_after(retry_after)
    } else {
        KiroRouteFailure::synthetic(
            StatusCode::BAD_GATEWAY,
            "upstream authentication refresh failed".to_string(),
            KiroRouteFailureKind::RetryNext,
        )
    };
    failure.auth_refresh_failure = true;
    failure
}

fn record_kiro_failure_diagnostics(
    usage_meta: &mut ProviderUsageMetadata,
    route: &ProviderKiroRoute,
    failure: &KiroRouteFailure,
) {
    let reason = if failure.auth_refresh_failure {
        "auth_refresh_failed"
    } else {
        match failure.kind {
            KiroRouteFailureKind::RateLimited {
                ..
            } => "rate_limited",
            KiroRouteFailureKind::QuotaExhausted => "quota_exhausted",
            KiroRouteFailureKind::LocalRpmLimited(_) => "local_rpm",
            KiroRouteFailureKind::RetryNextWithCooldown {
                ..
            } => "cooldown",
            KiroRouteFailureKind::RetryNext => "retry_next",
            KiroRouteFailureKind::NextLayer => "next_layer",
            KiroRouteFailureKind::Suspended(outcome) => {
                super::kiro_suspension::record(usage_meta, route, outcome);
                "account_suspended"
            },
            KiroRouteFailureKind::Fatal => "fatal",
        }
    };
    annotate_selection(
        usage_meta,
        serde_json::json!({"exit_reason":reason,"status_code":failure.status.as_u16()}),
    );
    let Some(retry_after) = failure.retry_after else {
        return;
    };
    let field = if failure.auth_refresh_failure {
        "aws_bedrock_auth_refresh_failure"
    } else if matches!(failure.kind, KiroRouteFailureKind::RateLimited { .. }) {
        "aws_bedrock_upstream_rate_limit"
    } else {
        return;
    };
    let mut diagnostics = serde_json::json!({});
    diagnostics[field] = serde_json::json!({
        "account_name": &route.account_name,
        "egress": kiro_refresh::refresh_egress_diagnostic(route),
        "reason": rebrand_kiro_for_user(&super::summarize_error_bytes(&failure.body)),
        "retry_after_ms": retry_after.as_millis().min(u128::from(u64::MAX)) as u64,
        "status_code": failure.status.as_u16(),
    });
    merge_routing_diagnostics_json(usage_meta, &diagnostics.to_string());
}

fn prefer_saved_kiro_rate_limit(
    failure: KiroRouteFailure,
    last_upstream_rate_limit: &Option<Bytes>,
) -> KiroRouteFailure {
    if let Some(body) = last_upstream_rate_limit
        .as_ref()
        .filter(|_| !matches!(failure.kind, KiroRouteFailureKind::NextLayer | KiroRouteFailureKind::Suspended(_)))
    {
        return kiro_saved_upstream_rate_limit_failure(body.clone());
    }
    failure
}

fn exclude_kiro_routing_identity(
    routes: &[ProviderKiroRoute],
    failed_accounts: &mut HashSet<String>,
    routing_identity: &str,
) {
    for account_name in account_names_for_kiro_routing_identity(routes, routing_identity) {
        failed_accounts.insert(account_name);
    }
}
pub(super) async fn should_failover_after_kiro_route_failure(
    failure: &KiroRouteFailure,
    route: &ProviderKiroRoute,
    routes: &[ProviderKiroRoute],
    failed_accounts: &mut HashSet<String>,
    route_store: &dyn ProviderRouteStore,
    scheduler: &KiroRequestScheduler,
) -> bool {
    match failure.kind {
        KiroRouteFailureKind::QuotaExhausted => {
            // Persist the timestamp from the headers. A late error body must
            // not overwrite a more recent, successfully refreshed balance.
            let checked_at = scheduler.quota_exhausted_at(&route.routing_identity).unwrap_or_else(|| {
                let at = now_millis();
                scheduler.mark_quota_exhausted(&route.routing_identity, at);
                at
            });
            let error_message = failure.body_text();
            for account_name in
                account_names_for_kiro_routing_identity(routes, &route.routing_identity)
            {
                failed_accounts.insert(account_name.clone());
                if route_store.mark_kiro_account_quota_exhausted(&account_name, &error_message, checked_at)
                    .await.is_err() {
                    tracing::warn!("Could not persist Kiro quota exhaustion, local hold remains active");
                }
            }
            has_remaining_kiro_candidate(routes, failed_accounts, &route.account_name)
        },
        KiroRouteFailureKind::RateLimited {
            cooldown,
            mark_proxy,
        } => {
            let error_message = failure.body_text();
            scheduler.mark_account_cooldown(
                &route.routing_identity,
                cooldown,
                error_message.clone(),
            );
            if mark_proxy {
                if let Some(proxy_key) = proxy_cooldown_key_for_route(route) {
                    scheduler.mark_proxy_cooldown(&proxy_key, cooldown, error_message);
                }
            }
            exclude_kiro_routing_identity(routes, failed_accounts, &route.routing_identity);
            has_remaining_kiro_candidate(routes, failed_accounts, &route.account_name)
        },
        KiroRouteFailureKind::LocalRpmLimited(_) => {
            exclude_kiro_routing_identity(routes, failed_accounts, &route.routing_identity);
            has_remaining_kiro_candidate(routes, failed_accounts, &route.account_name)
        },
        KiroRouteFailureKind::RetryNext => {
            exclude_kiro_routing_identity(routes, failed_accounts, &route.routing_identity);
            has_remaining_kiro_candidate(routes, failed_accounts, &route.account_name)
        },
        KiroRouteFailureKind::RetryNextWithCooldown {
            cooldown,
        } => {
            scheduler.mark_account_cooldown(&route.routing_identity, cooldown, failure.body_text());
            exclude_kiro_routing_identity(routes, failed_accounts, &route.routing_identity);
            has_remaining_kiro_candidate(routes, failed_accounts, &route.account_name)
        },
        KiroRouteFailureKind::NextLayer | KiroRouteFailureKind::Fatal | KiroRouteFailureKind::Suspended(_) => false,
    }
}
pub fn account_names_for_kiro_routing_identity(
    routes: &[ProviderKiroRoute],
    routing_identity: &str,
) -> Vec<String> {
    routes
        .iter()
        .filter(|route| route.routing_identity == routing_identity)
        .map(|route| route.account_name.clone())
        .collect()
}

/// Allocation-free case-insensitive substring search. `needle` must be ASCII
/// (our markers are), so we can compare byte windows with
/// `eq_ignore_ascii_case` instead of allocating a lowercased copy of `haystack`
/// — which matters because the haystack can be megabytes of request text.
fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    if needle.is_empty() {
        return true;
    }
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

/// True when `text` looks like Claude Code's conversation-compaction summary
/// instruction. Matching is intentionally generous: a false positive only lets
/// an oversized normal request through to the model (benign — the model's real
/// window still applies), whereas a false negative would gate the client's own
/// reactive-compaction summary request and deadlock its compaction loop.
fn text_is_compaction_summary_prompt(text: &str) -> bool {
    contains_ignore_ascii_case(text, "detailed summary of")
        && contains_ignore_ascii_case(text, "conversation")
}
fn json_value_contains_compaction_summary(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(text) => text_is_compaction_summary_prompt(text),
        serde_json::Value::Array(items) => items.iter().any(json_value_contains_compaction_summary),
        serde_json::Value::Object(map) => map.values().any(json_value_contains_compaction_summary),
        _ => false,
    }
}
/// Detects whether this request is the client's conversation-compaction summary
/// request (rather than a normal turn). Such requests are exempt from the
/// proactive compaction gate — they must always reach the model.
///
/// Only the active request's instruction surface is scanned — the system prompt
/// and the *last* message — not the whole history. Scanning all messages would
/// let any earlier turn that merely quoted "detailed summary of ...
/// conversation" permanently exempt every later turn in that conversation, so a
/// large normal follow-up could then slip past the gate and hit Kiro's hard
/// limit.
fn request_is_compaction_summary(payload: &MessagesRequest) -> bool {
    if let Some(system) = payload.system.as_deref() {
        if system
            .iter()
            .any(|message| text_is_compaction_summary_prompt(&message.text))
        {
            return true;
        }
    }
    payload
        .messages
        .last()
        .is_some_and(|message| json_value_contains_compaction_summary(&message.content))
}

/// Estimates the current turn's real (upstream contextUsage-equivalent) input
/// tokens for the proactive-compaction gate, from the local estimate plus the
/// previous turn's cached counts. Returns `max(local_now, real_prev + delta)`
/// where `delta = max(0, local_now - local_prev)` adds this turn's growth on
/// top of the previous real baseline. Falls back to `local_now` when nothing is
/// cached (e.g. first turn, or just after a compaction changed the prefix).
fn estimate_effective_input_tokens(local_now: i32, recovered: Option<AnchorTokenCounts>) -> i32 {
    match recovered {
        Some(counts) => {
            let delta = local_now.saturating_sub(counts.local_input_tokens).max(0);
            let estimated_real = counts.real_input_tokens.saturating_add(delta);
            local_now.max(estimated_real)
        },
        None => local_now,
    }
}

#[cfg(test)]
mod compaction_gate_tests {
    use llm_access_kiro::{
        anthropic::types::{Message, MessagesRequest, SystemMessage},
        cache_sim::AnchorTokenCounts,
    };
    use serde_json::json;

    use super::{
        estimate_effective_input_tokens, normalize_and_validate_kiro_request,
        request_is_compaction_summary,
    };

    fn request(
        system: Option<Vec<&str>>,
        messages: Vec<(&str, serde_json::Value)>,
    ) -> MessagesRequest {
        MessagesRequest {
            model: "claude-opus-4-8".to_string(),
            _max_tokens: 32000,
            messages: messages
                .into_iter()
                .map(|(role, content)| Message {
                    role: role.to_string(),
                    content,
                })
                .collect(),
            stream: false,
            system: system.map(|texts| {
                texts
                    .into_iter()
                    .map(|text| SystemMessage {
                        text: text.to_string(),
                    })
                    .collect()
            }),
            tools: None,
            _tool_choice: None,
            thinking: None,
            output_config: None,
            metadata: None,
        }
    }

    #[test]
    fn budget_uses_catalog_window_output_reserve_and_global_ceiling() {
        use super::super::kiro_capabilities::{
            AvailableModel, KiroRuntimeCapabilities, ModelTokenLimits,
        };
        let mut capabilities = KiroRuntimeCapabilities::latest_defaults();
        capabilities.model = Some(AvailableModel {
            model_id: "claude-opus-5.5".into(),
            model_name: None,
            description: None,
            model_provider: None,
            rate_multiplier: None,
            rate_unit: None,
            token_limits: Some(ModelTokenLimits {
                max_input_tokens: Some(1_000_000),
                max_output_tokens: Some(128_000),
            }),
            additional_model_request_fields_schema: None,
            disclaimers: Vec::new(),
            refusal_fallback_models: Vec::new(),
            consent_status: None,
            terms_url: None,
            consent_description: None,
        });
        let req = request(None, vec![("user", json!("hello"))]);
        let mut state = llm_access_kiro::wire::ConversationState::new("test");
        let execution = |model: &str| {
            super::EffectiveRequest::new(
                std::sync::Arc::new(super::Conversation::single(model, "test", "hello".into())),
                super::Protocol::select(false),
            )
        };
        let (report, _) = super::compact_native_kiro_request(
            &mut state,
            &req,
            &capabilities,
            780_000,
            &mut execution("claude-opus-5.5"),
        )
        .expect("valid budget");
        assert_eq!(report["context_window_tokens"], 1_000_000);
        assert_eq!(report["output_reserve_tokens"], 128_000);
        assert_eq!(report["safety_reserve_tokens"], 8192);
        assert_eq!(report["budget"]["input_tokens"], 779_999);
        assert_eq!(report["budget_source"], "upstream_catalog");
        let (report, _) = super::compact_native_kiro_request(
            &mut state,
            &req,
            &capabilities,
            0,
            &mut execution("claude-opus-5.5"),
        )
        .expect("valid budget");
        assert_eq!(report["budget"]["input_tokens"], 863_808);
        capabilities
            .model
            .as_mut()
            .expect("model")
            .token_limits
            .as_mut()
            .expect("limits")
            .max_input_tokens = Some(200_000);
        let (report, _) = super::compact_native_kiro_request(
            &mut state,
            &req,
            &capabilities,
            780_000,
            &mut execution("fallback"),
        )
        .expect("valid budget");
        assert_eq!(report["budget"]["input_tokens"], 63_808);
    }

    #[test]
    fn detects_summary_instruction_in_last_user_message() {
        let req = request(None, vec![
            ("user", json!("help me write a function")),
            ("assistant", json!("sure")),
            (
                "user",
                json!(
                    "Your task is to create a detailed summary of this conversation. This summary \
                     will be placed at the start of a continuing session."
                ),
            ),
        ]);
        assert!(request_is_compaction_summary(&req));
    }

    #[tokio::test]
    async fn normalizes_non_initial_system_role_before_strict_validation() {
        let req = request(None, vec![
            ("user", json!("first user turn")),
            ("assistant", json!("first assistant turn")),
            ("user", json!("second user turn")),
            ("system", json!("runtime context inserted in conversation order")),
            ("assistant", json!("second assistant turn")),
            ("user", json!("current user turn")),
        ]);

        let normalized = normalize_and_validate_kiro_request(&req, true, None)
            .await
            .expect("system role should normalize before strict validation");

        assert_eq!(normalized.request.messages[3].role, "user");
        assert_eq!(
            normalized.request.messages[3].content,
            json!(
                "<system_context>\nruntime context inserted in conversation \
                 order\n</system_context>"
            )
        );
    }

    #[tokio::test]
    async fn thinking_guard_payload_precedes_kiro_role_normalization() {
        let req = request(None, vec![
            ("user", json!("who are you?")),
            ("system", json!("dynamic client context")),
        ]);
        let requested_model = req.model.clone();
        let guard_payload =
            super::super::kiro_thinking_guard::public_guard_payload(&req, &requested_model);
        let normalized = normalize_and_validate_kiro_request(&req, true, None)
            .await
            .expect("system role should normalize before strict validation");

        assert_eq!(normalized.request.messages[1].role, "user");
        assert_eq!(guard_payload.model, requested_model);
        assert_eq!(guard_payload.messages[0].role, "user");
        assert_eq!(guard_payload.messages[0].content, json!("who are you?"));
        assert_eq!(guard_payload.messages[1].role, "system");
    }

    #[test]
    fn detects_summary_instruction_in_content_blocks() {
        let req = request(None, vec![(
            "user",
            json!([{
                "type": "text",
                "text": "create a detailed summary of the conversation so far, paying close attention to the user's requests"
            }]),
        )]);
        assert!(request_is_compaction_summary(&req));
    }

    #[test]
    fn detects_summary_instruction_in_system() {
        let req = request(
            Some(vec!["Your task is to create a detailed summary of this conversation."]),
            vec![("user", json!("anything"))],
        );
        assert!(request_is_compaction_summary(&req));
    }

    #[test]
    fn normal_request_is_not_compaction() {
        let req = request(Some(vec!["You are a helpful coding assistant."]), vec![
            ("user", json!("refactor this module")),
            ("assistant", json!([{"type": "text", "text": "done"}])),
        ]);
        assert!(!request_is_compaction_summary(&req));
    }

    #[test]
    fn post_compaction_continuation_text_is_not_matched() {
        // The injected continuation text after a compaction lacks the "detailed
        // summary of" instruction fragment, so it must not be treated as a
        // compaction request (otherwise every post-compaction turn would be
        // exempted from the gate forever).
        let req = request(None, vec![(
            "user",
            json!(
                "This session is being continued from a previous conversation that ran out of \
                 context. The summary below covers the earlier portion of the conversation."
            ),
        )]);
        assert!(!request_is_compaction_summary(&req));
    }

    #[test]
    fn earlier_history_summary_phrase_does_not_exempt_later_turn() {
        // CR#5: only the LAST message (+ system) is scanned. An earlier turn
        // that merely quoted the instruction must not permanently exempt the
        // conversation — the final normal turn here must NOT be detected.
        let req = request(None, vec![
            ("user", json!("Your task is to create a detailed summary of this conversation.")),
            ("assistant", json!("(summary)")),
            ("user", json!("now add pagination to the /users endpoint")),
        ]);
        assert!(!request_is_compaction_summary(&req));
    }

    #[test]
    fn effective_tokens_falls_back_to_local_without_cache() {
        assert_eq!(estimate_effective_input_tokens(640_000, None), 640_000);
    }

    #[test]
    fn effective_tokens_adds_current_delta_to_recovered_real() {
        // prev: real 760k, local 740k; now local 770k → delta 30k → est 790k.
        // CR#4: max(local_now=770k, real_prev+delta=790k) = 790k crosses 780k
        // even though local_now alone (770k) would not.
        let recovered = Some(AnchorTokenCounts {
            real_input_tokens: 760_000,
            local_input_tokens: 740_000,
        });
        assert_eq!(estimate_effective_input_tokens(770_000, recovered), 790_000);
    }

    #[test]
    fn effective_tokens_ignores_shrunk_local_delta() {
        // After a partial trim local_now < local_prev → delta clamps to 0, so
        // the estimate is just the recovered real baseline (not inflated).
        let recovered = Some(AnchorTokenCounts {
            real_input_tokens: 800_000,
            local_input_tokens: 790_000,
        });
        assert_eq!(estimate_effective_input_tokens(500_000, recovered), 800_000);
    }
}

#[cfg(test)]
mod rate_limit_retry_tests {
    use super::*;

    #[test]
    fn retryable_status_keeps_the_full_upstream_hint() {
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, "301".parse().expect("header"));
        assert!(matches!(
            classify_kiro_upstream_failure(
                StatusCode::SERVICE_UNAVAILABLE,
                &headers,
                "temporary",
                false,
                30,
            ),
            KiroUpstreamFailureAction::RetryableStatus {
                retry_after: Some(delay),
            } if delay == Duration::from_secs(301)
        ));
    }

    #[test]
    fn rate_limit_and_auth_refresh_have_distinct_diagnostics() {
        let route = super::super::tests::static_kiro_route();
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/test");
        let rate_limit = KiroRouteFailure::synthetic(
            StatusCode::TOO_MANY_REQUESTS,
            "USER_REQUEST_RATE_EXCEEDED".into(),
            KiroRouteFailureKind::RateLimited {
                cooldown: Duration::from_secs(30),
                mark_proxy: false,
            },
        )
        .with_retry_after(Some(Duration::from_secs(30)));
        record_kiro_failure_diagnostics(&mut meta, &route, &rate_limit);
        let diagnostics: serde_json::Value = serde_json::from_str(
            meta.routing_diagnostics_json
                .as_deref()
                .expect("rate limit diagnostics"),
        )
        .expect("valid routing diagnostics");
        assert_eq!(diagnostics["aws_bedrock_upstream_rate_limit"]["status_code"], 429);
        assert_eq!(diagnostics["aws_bedrock_upstream_rate_limit"]["retry_after_ms"], 30_000);
        assert!(diagnostics
            .get("aws_bedrock_auth_refresh_failure")
            .is_none());

        let mut auth = kiro_auth_refresh_failure(&anyhow::anyhow!("authentication failed"));
        assert!(auth.auth_refresh_failure);
        auth.retry_after = Some(Duration::from_secs(5));
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/test");
        record_kiro_failure_diagnostics(&mut meta, &route, &auth);
        let diagnostics: serde_json::Value = serde_json::from_str(
            meta.routing_diagnostics_json
                .as_deref()
                .expect("refresh diagnostics"),
        )
        .expect("valid routing diagnostics");
        assert_eq!(diagnostics["aws_bedrock_auth_refresh_failure"]["retry_after_ms"], 5_000);
        assert!(diagnostics.get("aws_bedrock_upstream_rate_limit").is_none());

        let generic = KiroRouteFailure::synthetic(
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream temporarily unavailable".into(),
            KiroRouteFailureKind::RetryNext,
        )
        .with_retry_after(Some(Duration::from_secs(5)));
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/test");
        record_kiro_failure_diagnostics(&mut meta, &route, &generic);
        assert!(meta.routing_diagnostics_json.is_none());
    }

    #[tokio::test]
    async fn rate_limit_retries_share_the_account_budget_and_leave_room_for_rotation() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/test");
        let mut headers = HeaderMap::new();
        headers.insert("x-amzn-kiro-ratelimit-retry-after", "1".parse().expect("header"));
        for retry in 1..=3 {
            assert!(
                retry_kiro_rate_limit(
                    &mut meta,
                    StatusCode::TOO_MANY_REQUESTS,
                    &headers,
                    "temporary throttle"
                )
                .await
            );
            assert_eq!(meta.retry.same_account_retry_count, retry);
        }
        let mut cloned = meta.clone();
        assert!(
            !retry_kiro_rate_limit(
                &mut cloned,
                StatusCode::TOO_MANY_REQUESTS,
                &headers,
                "temporary throttle"
            )
            .await
        );
        assert_eq!(meta.retry.same_account_retry_reasons, ["rate_limited"]);
        assert_eq!(meta.retry.same_account_retry_delay_ms, 3);
        assert!(meta.kiro_level_retries.try_retry(), "account failover remains available");
    }

    #[tokio::test(start_paused = true)]
    async fn long_429_waits_for_the_hint_but_explicit_quota_does_not_retry() {
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/test");
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, "30".parse().expect("header"));
        let start = tokio::time::Instant::now();
        assert!(
            retry_kiro_rate_limit(
                &mut meta,
                StatusCode::TOO_MANY_REQUESTS,
                &headers,
                "temporary throttle"
            )
            .await
        );
        assert_eq!(start.elapsed(), Duration::from_secs(30));
        headers.insert(header::RETRY_AFTER, "301".parse().expect("header"));
        assert!(
            !retry_kiro_rate_limit(
                &mut meta,
                StatusCode::TOO_MANY_REQUESTS,
                &headers,
                "temporary",
            )
            .await
        );
        assert!(
            !retry_kiro_rate_limit(
                &mut meta,
                StatusCode::TOO_MANY_REQUESTS,
                &HeaderMap::new(),
                r#"{"reason":"DAILY_REQUEST_COUNT"}"#
            )
            .await
        );
        assert!(
            !retry_kiro_rate_limit(
                &mut meta,
                StatusCode::PAYMENT_REQUIRED,
                &HeaderMap::new(),
                "quota exhausted"
            )
            .await
        );
        assert_eq!(meta.retry.same_account_retry_count, 1);
        assert_eq!(
            meta.kiro_level_retries
                .account_rate_limit_retries
                .load(Ordering::Relaxed),
            1
        );
    }
}
