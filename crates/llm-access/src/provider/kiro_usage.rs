//! Kiro usage summary/billing + usage/preflight/websearch recording.

use std::collections::BTreeMap;

use axum::http::StatusCode;
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::compute_kiro_billable_tokens,
    usage::UsageEvent,
};
use llm_access_kiro::{
    anthropic::{converter::get_context_window_size, stream::resolve_input_tokens_with_threshold},
    cache_policy::{
        adjust_input_tokens_for_cache_creation_cost_with_policy,
        interpolate_prefix_tree_cache_ratio, prefix_tree_credit_ratio_cap_basis_points_with_policy,
        KiroCachePolicy,
    },
    cache_sim::KiroCacheSimulationMode,
    wire::{ConversationState, TokenUsage},
};

use super::{
    kiro_error::{rebrand_kiro_for_user, sanitize_kiro_diagnostics_json},
    kiro_model::{build_kiro_cache_context, parse_kiro_billable_model_multipliers_json},
    usage_meta::captured_body_json,
    util::{clamp_u64_to_i64, now_millis},
    KiroCacheContext, KiroCacheUsageAdjustment, KiroPreflightFailureRecord,
    KiroSelectionFailureRecord, KiroThinkingGuardUsageRecord, KiroUsageInputs, KiroUsageRecord,
    KiroUsageSummary, KiroWebsearchUsageRecord,
};

pub(super) fn kiro_usage_event_from_meta(
    key: &llm_access_core::store::AuthenticatedKey,
    route: Option<&llm_access_core::store::ProviderKiroRoute>,
    endpoint: impl Into<String>,
    model: Option<String>,
    status: StatusCode,
    meta: &super::ProviderUsageMetadata,
) -> UsageEvent {
    UsageEvent {
        event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        created_at_ms: now_millis(),
        provider_type: ProviderType::Kiro,
        protocol_family: ProtocolFamily::Anthropic,
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        account_name: route.map(|route| route.account_name.clone()),
        account_group_id_at_event: route.and_then(|route| route.account_group_id_at_event.clone()),
        route_strategy_at_event: route.map(|route| route.route_strategy_at_event),
        request_method: meta.request_method.clone(),
        request_url: meta.request_url.clone(),
        endpoint: endpoint.into(),
        model,
        status_code: status.as_u16() as i64,
        request_body_bytes: meta.request_body_bytes,
        quota_failover_count: meta.quota_failover_count,
        retry: meta.retry.clone(),
        routing_diagnostics_json: meta
            .protocol_diagnostics()
            .as_deref()
            .map(sanitize_kiro_diagnostics_json),
        client_ip: meta.client_ip.clone(),
        ip_region: meta.ip_region.clone(),
        request_headers_json: meta.request_headers_json.clone(),
        upstream_request: meta.upstream_request.clone(),
        last_message_content: meta.last_message_content.clone(),
        error_message: meta.error_message.as_deref().map(rebrand_kiro_for_user),
        error_class: meta.error_class.clone(),
        session_blocked: meta.session_blocked,
        error_body: meta.error_body.as_deref().map(rebrand_kiro_for_user),
        response_body: meta.response_body.clone(),
        timing: meta.to_timing(),
        stream: meta.to_stream_details(),
        ..UsageEvent::default()
    }
}

pub fn build_kiro_usage_summary(
    model: &str,
    usage: KiroUsageInputs,
    cache_ctx: &KiroCacheContext,
) -> KiroUsageSummary {
    build_kiro_usage_summary_with_outcome(model, usage, cache_ctx, false)
}

pub(super) fn build_successful_kiro_usage_summary(
    model: &str,
    usage: KiroUsageInputs,
    cache_ctx: &KiroCacheContext,
) -> KiroUsageSummary {
    build_kiro_usage_summary_with_outcome(model, usage, cache_ctx, true)
}

fn build_kiro_usage_summary_with_outcome(
    model: &str,
    usage: KiroUsageInputs,
    cache_ctx: &KiroCacheContext,
    successful: bool,
) -> KiroUsageSummary {
    let mut summary = build_kiro_usage_before_credit_floor(model, usage, cache_ctx);
    let floor = &cache_ctx.policy.credit_input_floor;
    let burst = cache_ctx.credit_floor_burst.as_ref().and_then(|request| {
        if successful
            && !summary.credit_usage_missing
            && floor.lookup(model, summary.credit_usage).is_some()
        {
            request.observe_success(
                &floor.small_request_burst,
                i64::from(summary.input_uncached_tokens) + i64::from(summary.input_cached_tokens),
            )
        } else {
            request.observation()
        }
    });
    if let Some((uncached, cached, adjustment)) = floor.apply_with_burst(
        model,
        summary.credit_usage,
        summary.credit_usage_missing,
        summary.input_uncached_tokens,
        summary.input_cached_tokens,
        burst.is_some_and(|observation| observation.triggered),
    ) {
        summary
            .cache_adjustment
            .get_or_insert(KiroCacheUsageAdjustment {
                real_input_uncached_tokens: summary.input_uncached_tokens,
                real_input_cached_tokens: summary.input_cached_tokens,
            });
        summary.input_uncached_tokens = uncached;
        summary.input_cached_tokens = cached;
        summary.credit_input_floor_adjustment = Some(adjustment);
    }
    summary
}

fn build_kiro_usage_before_credit_floor(
    model: &str,
    usage: KiroUsageInputs,
    cache_ctx: &KiroCacheContext,
) -> KiroUsageSummary {
    if let Some(upstream) = usage.upstream_token_usage.filter(|usage| usage.observed()) {
        let real_uncached = clamp_u64_to_i32(
            upstream
                .uncached_input_tokens
                .saturating_add(upstream.cache_write_input_tokens),
        );
        let real_cached = clamp_u64_to_i32(upstream.cache_read_input_tokens);
        let (adjusted_uncached, adjusted_cached) = cache_ctx
            .system_prompt_token_offset
            .apply_split(real_uncached, real_cached);
        let (uncached, cached) = if usage.cache_estimation_enabled {
            apply_minimum_cache_hit_rate(
                &cache_ctx.policy,
                get_context_window_size(model),
                adjusted_uncached,
                adjusted_cached,
                usage.credit_usage,
            )
        } else {
            (adjusted_uncached, adjusted_cached)
        };
        return KiroUsageSummary {
            input_uncached_tokens: uncached,
            input_cached_tokens: cached,
            output_tokens: clamp_u64_to_i32(upstream.output_tokens),
            credit_usage: usage.credit_usage,
            credit_usage_missing: usage.credit_usage_missing,
            credit_input_floor_adjustment: None,
            cache_adjustment: (uncached != real_uncached || cached != real_cached).then_some(
                KiroCacheUsageAdjustment {
                    real_input_uncached_tokens: real_uncached,
                    real_input_cached_tokens: real_cached,
                },
            ),
            upstream_token_usage: Some(upstream),
        };
    }
    let (resolved_input_tokens, _) = resolve_input_tokens_with_threshold(
        usage.request_input_tokens,
        usage.context_input_tokens,
        usage.context_usage_min_request_tokens,
    );
    let resolved_input_tokens = cache_ctx
        .system_prompt_token_offset
        .apply_i32(resolved_input_tokens);
    if !usage.cache_estimation_enabled {
        return KiroUsageSummary {
            input_uncached_tokens: resolved_input_tokens,
            input_cached_tokens: 0,
            output_tokens: usage.output_tokens,
            credit_usage: usage.credit_usage,
            credit_usage_missing: usage.credit_usage_missing,
            credit_input_floor_adjustment: None,
            cache_adjustment: None,
            upstream_token_usage: None,
        };
    }
    let authoritative_input_tokens = adjust_input_tokens_for_cache_creation_cost_with_policy(
        &cache_ctx.policy,
        resolved_input_tokens,
        usage.credit_usage,
        usage.cache_estimation_enabled,
    );
    let cached = match cache_ctx.simulation_config.mode {
        KiroCacheSimulationMode::Formula => estimate_formula_cached_tokens(
            model,
            authoritative_input_tokens,
            usage.output_tokens,
            usage.credit_usage,
            &cache_ctx.cache_kmodels,
        ),
        KiroCacheSimulationMode::PrefixTree => {
            estimate_prefix_cached_tokens(authoritative_input_tokens, usage.credit_usage, cache_ctx)
        },
    };
    let real_uncached = authoritative_input_tokens.saturating_sub(cached);
    let real_cached = cached;
    let (uncached, cached) = apply_minimum_cache_hit_rate(
        &cache_ctx.policy,
        get_context_window_size(model),
        real_uncached,
        real_cached,
        usage.credit_usage,
    );
    KiroUsageSummary {
        input_uncached_tokens: uncached,
        input_cached_tokens: cached,
        output_tokens: usage.output_tokens,
        credit_usage: usage.credit_usage,
        credit_usage_missing: usage.credit_usage_missing,
        credit_input_floor_adjustment: None,
        cache_adjustment: (uncached != real_uncached || cached != real_cached).then_some(
            KiroCacheUsageAdjustment {
                real_input_uncached_tokens: real_uncached,
                real_input_cached_tokens: real_cached,
            },
        ),
        upstream_token_usage: None,
    }
}

/// Apply the key's cache policy to local estimates without claiming an upstream
/// cache hit or using zero-cost local work as provider credit evidence.
pub(super) fn build_local_kiro_usage(
    route: &llm_access_core::store::ProviderKiroRoute,
    model: &str,
    input_tokens: i32,
    output_tokens: i32,
) -> anyhow::Result<(KiroUsageSummary, serde_json::Value)> {
    let policy = super::kiro_model::cache_policy_for_route(route)?;
    let (uncached, cached) = if route.cache_estimation_enabled {
        apply_minimum_cache_hit_rate(&policy, get_context_window_size(model), input_tokens, 0, None)
    } else {
        (input_tokens.max(0), 0)
    };
    let summary = KiroUsageSummary {
        input_uncached_tokens: uncached,
        input_cached_tokens: cached,
        output_tokens: output_tokens.max(0),
        credit_usage: Some(0.0),
        credit_usage_missing: false,
        credit_input_floor_adjustment: None,
        cache_adjustment: None,
        upstream_token_usage: None,
    };
    let usage = anthropic_usage_json_with_policy(
        &policy,
        uncached.saturating_add(cached),
        summary.output_tokens,
        cached,
    );
    Ok((summary, usage))
}

fn clamp_u64_to_i32(tokens: u64) -> i32 {
    tokens.min(i32::MAX as u64) as i32
}

fn apply_minimum_cache_hit_rate(
    policy: &KiroCachePolicy,
    context_window_tokens: i32,
    input_uncached_tokens: i32,
    input_cached_tokens: i32,
    credit_usage: Option<f64>,
) -> (i32, i32) {
    let minimum = &policy.minimum_cache_hit_rate;
    let uncached = i64::from(input_uncached_tokens.max(0));
    let cached = i64::from(input_cached_tokens.max(0));
    let total = uncached.saturating_add(cached);
    if !minimum.enabled || total == 0 || minimum.ratio <= 0.0 {
        return (input_uncached_tokens.max(0), input_cached_tokens.max(0));
    }

    let current_ratio = cached as f64 / total as f64;
    if current_ratio >= minimum.ratio {
        return (input_uncached_tokens.max(0), input_cached_tokens.max(0));
    }

    let growth_multiplier = credit_linked_input_growth_multiplier(policy, credit_usage);
    let context_limit = i64::from(context_window_tokens.max(0));
    let growth_limit = ((total as f64) * growth_multiplier)
        .floor()
        .clamp(0.0, i64::MAX as f64) as i64;
    let adjusted_total =
        if context_limit > total { growth_limit.min(context_limit).max(total) } else { total };
    let adjusted_uncached = ((total as f64) * (1.0 - minimum.ratio))
        .floor()
        .clamp(0.0, i64::MAX as f64) as i64;
    let adjusted_cached = adjusted_total.saturating_sub(adjusted_uncached);
    (
        adjusted_uncached.min(i64::from(i32::MAX)) as i32,
        adjusted_cached.min(i64::from(i32::MAX)) as i32,
    )
}

fn credit_linked_input_growth_multiplier(
    policy: &KiroCachePolicy,
    credit_usage: Option<f64>,
) -> f64 {
    let minimum = &policy.minimum_cache_hit_rate;
    let Some(interval_ratio) = interpolate_prefix_tree_cache_ratio(policy, credit_usage) else {
        return 1.0;
    };
    let shortfall = ((minimum.ratio - interval_ratio) / minimum.ratio).clamp(0.0, 1.0);
    1.0 + (minimum.max_input_growth_multiplier - 1.0) * shortfall
}
pub fn anthropic_usage_json_with_policy(
    policy: &KiroCachePolicy,
    input_tokens_total: i32,
    output_tokens: i32,
    cache_read_input_tokens: i32,
) -> serde_json::Value {
    let input_tokens_total = input_tokens_total.max(0);
    let cache_read_input_tokens = cache_read_input_tokens.max(0).min(input_tokens_total);
    let non_cached_input_tokens_total = input_tokens_total.saturating_sub(cache_read_input_tokens);
    let ratio = policy.anthropic_cache_creation_input_ratio;
    let cache_creation_input_tokens = if !ratio.is_finite() || ratio <= 0.0 {
        0
    } else {
        (((non_cached_input_tokens_total as f64) * ratio).floor() as i32)
            .max(0)
            .min(non_cached_input_tokens_total)
    };
    let input_tokens = non_cached_input_tokens_total.saturating_sub(cache_creation_input_tokens);
    serde_json::json!({
        "input_tokens": input_tokens,
        "output_tokens": output_tokens.max(0),
        "cache_creation_input_tokens": cache_creation_input_tokens,
        "cache_read_input_tokens": cache_read_input_tokens,
        "cache_creation": {
            "ephemeral_5m_input_tokens": cache_creation_input_tokens,
            "ephemeral_1h_input_tokens": 0
        },
        "service_tier": "standard",
        "inference_geo": "not_available",
    })
}
pub fn anthropic_usage_json_from_summary_with_policy(
    usage: KiroUsageSummary,
    cache_ctx: &KiroCacheContext,
) -> serde_json::Value {
    if usage.cache_adjustment.is_none() {
        if let Some(upstream) = usage.upstream_token_usage {
            return anthropic_usage_json_from_upstream(upstream);
        }
    }
    anthropic_usage_json_with_policy(
        &cache_ctx.policy,
        usage.input_uncached_tokens + usage.input_cached_tokens,
        usage.output_tokens,
        usage.input_cached_tokens,
    )
}

fn anthropic_usage_json_from_upstream(usage: TokenUsage) -> serde_json::Value {
    serde_json::json!({
        "input_tokens": clamp_u64_to_i32(usage.uncached_input_tokens),
        "output_tokens": clamp_u64_to_i32(usage.output_tokens),
        "cache_creation_input_tokens": clamp_u64_to_i32(usage.cache_write_input_tokens),
        "cache_read_input_tokens": clamp_u64_to_i32(usage.cache_read_input_tokens),
        "cache_creation": {
            "ephemeral_5m_input_tokens": clamp_u64_to_i32(usage.cache_write_input_tokens),
            "ephemeral_1h_input_tokens": 0
        },
        "service_tier": "standard",
        "inference_geo": "not_available",
    })
}
fn estimate_formula_cached_tokens(
    model: &str,
    input_tokens_total: i32,
    output_tokens: i32,
    credit_usage: Option<f64>,
    kmodels: &BTreeMap<String, f64>,
) -> i32 {
    let safe_input = input_tokens_total.max(0);
    let Some(observed_credit) = credit_usage.filter(|value| value.is_finite() && *value >= 0.0)
    else {
        return 0;
    };
    let Some(kmodel) = kmodels
        .get(normalize_kiro_kmodel_name(model))
        .copied()
        .filter(|value| value.is_finite() && *value > 0.0)
    else {
        return 0;
    };
    let safe_full_cost = kmodel * (safe_input as f64 + 5.0 * output_tokens.max(0) as f64);
    if !safe_full_cost.is_finite() || safe_full_cost <= observed_credit || safe_input <= 0 {
        return 0;
    }
    ((safe_full_cost - observed_credit) / (0.9 * kmodel))
        .floor()
        .max(0.0)
        .min(safe_input as f64) as i32
}
fn estimate_prefix_cached_tokens(
    authoritative_input_tokens: i32,
    credit_usage: Option<f64>,
    cache_ctx: &KiroCacheContext,
) -> i32 {
    let authoritative_input_u64 = authoritative_input_tokens.max(0) as u64;
    let projected_total = cache_ctx.projection.projected_input_token_count().max(1);
    let matched = cache_ctx
        .prefix_cache_match
        .matched_tokens
        .min(projected_total);
    let prefix_cached = ((u128::from(authoritative_input_u64) * u128::from(matched))
        / u128::from(projected_total))
    .min(u128::from(authoritative_input_u64)) as i32;
    let Some(cap_basis_points) =
        prefix_tree_credit_ratio_cap_basis_points_with_policy(&cache_ctx.policy, credit_usage)
    else {
        return prefix_cached;
    };
    let ratio_cap = ((u128::from(authoritative_input_u64) * u128::from(cap_basis_points))
        / 10_000_u128)
        .min(u128::from(authoritative_input_u64)) as i32;
    prefix_cached.min(ratio_cap)
}
pub fn normalize_kiro_kmodel_name(model: &str) -> &str {
    match model {
        "claude-opus-4.6" => "claude-opus-4-6",
        "claude-opus-4.7" => "claude-opus-4-7",
        "claude-opus-4.8" => "claude-opus-4-8",
        _ => model,
    }
}
pub(super) fn zero_kiro_usage_summary() -> KiroUsageSummary {
    KiroUsageSummary {
        input_uncached_tokens: 0,
        input_cached_tokens: 0,
        output_tokens: 0,
        credit_usage: None,
        credit_usage_missing: false,
        credit_input_floor_adjustment: None,
        cache_adjustment: None,
        upstream_token_usage: None,
    }
}

/// Keep adjustment provenance in the existing optional diagnostics object so
/// archived events written before this feature require no schema fallback.
fn kiro_cache_adjustment_routing_diagnostics(
    existing: Option<&str>,
    model: &str,
    usage: KiroUsageSummary,
    policy: &KiroCachePolicy,
    burst: Option<super::kiro_credit_floor_burst::BurstObservation>,
) -> Option<String> {
    if usage.cache_adjustment.is_none()
        && usage.upstream_token_usage.is_none()
        && usage.credit_input_floor_adjustment.is_none()
        && burst.is_none()
    {
        return existing.map(ToString::to_string);
    }
    let mut diagnostics = existing
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    if let Some(burst) = burst {
        diagnostics.insert("kiro_small_request_burst".to_string(), serde_json::json!(burst));
    }
    if let Some(upstream) = usage.upstream_token_usage {
        diagnostics.insert(
            "kiro_runtime_token_usage".to_string(),
            serde_json::json!({
                "uncached_input_tokens": upstream.uncached_input_tokens,
                "cache_read_input_tokens": upstream.cache_read_input_tokens,
                "cache_write_input_tokens": upstream.cache_write_input_tokens,
                "output_tokens": upstream.output_tokens,
                "total_input_tokens": upstream.total_input_tokens(),
                "source": "metadataEvent.tokenUsage",
            }),
        );
    }
    if let Some(floor) = usage.credit_input_floor_adjustment {
        diagnostics.insert(
            "kiro_credit_input_floor".to_string(),
            serde_json::json!({
                "source": "credit_calibrated_billing_estimate",
                "reference": policy.credit_input_floor.reference,
                "model": llm_access_kiro::cache_policy::credit_input_floor_model_id(model),
                "credit_usage": usage.credit_usage,
                "before_input_uncached_tokens": floor.before_input_uncached_tokens,
                "before_input_cached_tokens": floor.before_input_cached_tokens,
                "lookup_input_floor_tokens": floor.lookup_input_floor_tokens,
                "configured_max_input_growth_multiplier": policy.credit_input_floor.max_input_growth_multiplier,
                "growth_limit_input_tokens": floor.growth_limit_input_tokens,
                "growth_limit_applied": floor.growth_limit_applied,
                "growth_limit_bypassed": floor.growth_limit_bypassed,
                "effective_input_floor_tokens": floor.effective_input_floor_tokens,
                "after_input_uncached_tokens": usage.input_uncached_tokens,
                "after_input_cached_tokens": usage.input_cached_tokens,
            }),
        );
    }
    let Some(adjustment) = usage.cache_adjustment else {
        return Some(serde_json::Value::Object(diagnostics).to_string());
    };
    let real_uncached = adjustment.real_input_uncached_tokens.max(0);
    let real_cached = adjustment.real_input_cached_tokens.max(0);
    let real_total = real_uncached.saturating_add(real_cached);
    let adjusted_uncached = usage.input_uncached_tokens.max(0);
    let adjusted_cached = usage.input_cached_tokens.max(0);
    let adjusted_total = adjusted_uncached.saturating_add(adjusted_cached);
    let real_hit_rate = if real_total > 0 { real_cached as f64 / real_total as f64 } else { 0.0 };
    let adjusted_hit_rate =
        if adjusted_total > 0 { adjusted_cached as f64 / adjusted_total as f64 } else { 0.0 };
    let applied_growth_multiplier =
        if real_total > 0 { adjusted_total as f64 / real_total as f64 } else { 1.0 };
    diagnostics.insert(
        "kiro_cache_adjustment".to_string(),
        serde_json::json!({
            "real_input_uncached_tokens": real_uncached,
            "real_input_cached_tokens": real_cached,
            "real_input_total_tokens": real_total,
            "real_cache_hit_rate": real_hit_rate,
            "adjusted_input_uncached_tokens": adjusted_uncached,
            "adjusted_input_cached_tokens": adjusted_cached,
            "adjusted_input_total_tokens": adjusted_total,
            "adjusted_cache_hit_rate": adjusted_hit_rate,
            "applied_input_growth_multiplier": applied_growth_multiplier,
            "configured_minimum_cache_hit_rate": policy.minimum_cache_hit_rate.ratio,
            "configured_max_input_growth_multiplier": policy
                .minimum_cache_hit_rate
                .max_input_growth_multiplier,
            "credit_usage": usage.credit_usage,
            "credit_interval_cache_ratio": interpolate_prefix_tree_cache_ratio(
                policy,
                usage.credit_usage,
            ),
            "model_context_window_tokens": get_context_window_size(model),
        }),
    );
    Some(serde_json::Value::Object(diagnostics).to_string())
}

pub async fn record_kiro_preflight_failure(record: KiroPreflightFailureRecord<'_>) {
    record.meta.mark_stream_finish();
    let conversation_state = ConversationState::new(uuid::Uuid::new_v4().to_string());
    let cache_ctx = match build_kiro_cache_context(
        record.route,
        &conversation_state,
        record.cache_simulator,
        None,
    ) {
        Ok(cache_ctx) => cache_ctx,
        Err(err) => {
            tracing::warn!(
                key_id = %record.key.key_id,
                account = %record.route.account_name,
                error = %err,
                "failed to build kiro cache context for preflight failure usage"
            );
            return;
        },
    };
    if let Err(err) = record_kiro_usage(KiroUsageRecord {
        control_store: record.control_store,
        key: record.key,
        route: record.route,
        endpoint: record.endpoint,
        model: record.model,
        status: record.status,
        usage: zero_kiro_usage_summary(),
        cache_ctx: &cache_ctx,
        meta: record.meta,
    })
    .await
    {
        tracing::warn!(
            key_id = %record.key.key_id,
            account = %record.route.account_name,
            error = %err,
            "failed to record kiro preflight failure usage"
        );
    }
}

pub async fn record_kiro_thinking_guard_usage(record: KiroThinkingGuardUsageRecord<'_>) {
    let event = UsageEvent {
        usage_missing: false,
        credit_usage_missing: false,
        ..kiro_usage_event_from_meta(
            record.key,
            None,
            record.endpoint,
            Some(record.model.to_string()),
            record.status,
            record.meta,
        )
    };
    if let Err(err) = record.control_store.apply_usage_rollup_owned(event).await {
        tracing::warn!(
            key_id = %record.key.key_id,
            error = %err,
            "failed to record Kiro thinking-guard usage"
        );
    }
}
pub async fn record_kiro_usage(record: KiroUsageRecord<'_>) -> anyhow::Result<()> {
    let billable_tokens = kiro_billable_tokens(record.model, record.usage, record.cache_ctx);
    let capture_request_details = super::usage_meta::should_capture_request_details(
        record.status,
        record.route.full_request_logging_enabled
            || (record.route.zero_cache_debug_enabled
                && record.status.is_success()
                && record.usage.input_cached_tokens <= 0),
        false,
    );
    let client_request_body_json = capture_request_details
        .then(|| captured_body_json(&record.meta.client_request_body_json))
        .flatten();
    let upstream_request_body_json = capture_request_details
        .then(|| captured_body_json(&record.meta.upstream_request_body_json))
        .flatten();
    let full_request_json = capture_request_details
        .then(|| {
            captured_body_json(&record.meta.full_request_json)
                .or_else(|| captured_body_json(&record.meta.client_request_body_json))
        })
        .flatten();
    let routing_diagnostics_json = kiro_cache_adjustment_routing_diagnostics(
        record.meta.kiro_progress_diagnostics_json().as_deref(),
        record.model,
        record.usage,
        &record.cache_ctx.policy,
        record
            .cache_ctx
            .credit_floor_burst
            .as_ref()
            .and_then(|request| request.observation()),
    );
    let mut event = UsageEvent {
        routing_diagnostics_json,
        input_uncached_tokens: i64::from(record.usage.input_uncached_tokens.max(0)),
        input_cached_tokens: i64::from(record.usage.input_cached_tokens.max(0)),
        output_tokens: i64::from(record.usage.output_tokens.max(0)),
        billable_tokens: clamp_u64_to_i64(billable_tokens),
        credit_usage: record
            .usage
            .credit_usage
            .map(|value| value.max(0.0).to_string()),
        usage_missing: false,
        credit_usage_missing: record.usage.credit_usage_missing,
        client_request_body_json,
        upstream_request_body_json,
        full_request_json,
        ..kiro_usage_event_from_meta(
            record.key,
            Some(record.route),
            record.endpoint,
            Some(record.model.to_string()),
            record.status,
            record.meta,
        )
    };
    super::kiro_safeguards::add_record_usage(
        &mut event,
        record.key,
        record.cache_ctx,
        record.meta,
    )?;
    record.control_store.apply_usage_rollup_owned(event).await
}
pub async fn record_kiro_selection_failure(
    record: KiroSelectionFailureRecord<'_>,
) -> anyhow::Result<()> {
    let event = UsageEvent {
        account_name: record
            .meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|d| {
                d.pointer("/kiro_cache_routing/selected_account")?
                    .as_str()
                    .map(str::to_owned)
            }),
        usage_missing: true,
        credit_usage_missing: true,
        client_request_body_json: captured_body_json(&record.meta.client_request_body_json),
        upstream_request_body_json: captured_body_json(&record.meta.upstream_request_body_json),
        full_request_json: captured_body_json(&record.meta.full_request_json),
        ..kiro_usage_event_from_meta(
            record.key,
            None,
            record.endpoint,
            record.model.map(ToString::to_string),
            record.status,
            record.meta,
        )
    };
    record.control_store.apply_usage_rollup_owned(event).await
}
pub async fn record_kiro_websearch_usage(
    record: KiroWebsearchUsageRecord<'_>,
) -> anyhow::Result<()> {
    let multipliers =
        parse_kiro_billable_model_multipliers_json(&record.route.billable_model_multipliers_json)?;
    let capture_request_details = super::usage_meta::should_capture_request_details(
        record.status,
        record.capture_request_details,
        false,
    );
    let event = UsageEvent {
        input_uncached_tokens: i64::from(record.usage.input_uncached_tokens.max(0)),
        input_cached_tokens: i64::from(record.usage.input_cached_tokens.max(0)),
        output_tokens: i64::from(record.usage.output_tokens.max(0)),
        billable_tokens: clamp_u64_to_i64(kiro_billable_tokens_with_multipliers(
            record.model,
            record.usage,
            &multipliers,
        )),
        credit_usage: None,
        usage_missing: !record.status.is_success(),
        credit_usage_missing: true,
        client_request_body_json: capture_request_details
            .then(|| captured_body_json(&record.meta.client_request_body_json))
            .flatten(),
        upstream_request_body_json: capture_request_details
            .then(|| captured_body_json(&record.meta.upstream_request_body_json))
            .flatten(),
        full_request_json: capture_request_details
            .then(|| {
                captured_body_json(&record.meta.full_request_json)
                    .or_else(|| captured_body_json(&record.meta.client_request_body_json))
            })
            .flatten(),
        ..kiro_usage_event_from_meta(
            record.key,
            Some(record.route),
            // Correlate this public Messages request with its upstream MCP
            // operation; a different endpoint causes duplicate error usage.
            "/v1/messages",
            Some(record.model.to_string()),
            record.status,
            record.meta,
        )
    };
    record.control_store.apply_usage_rollup_owned(event).await
}

fn kiro_billable_tokens(model: &str, usage: KiroUsageSummary, cache_ctx: &KiroCacheContext) -> u64 {
    kiro_billable_tokens_with_multipliers(model, usage, &cache_ctx.billable_model_multipliers)
}
pub fn kiro_billable_tokens_with_multipliers(
    model: &str,
    usage: KiroUsageSummary,
    multipliers: &BTreeMap<String, f64>,
) -> u64 {
    compute_kiro_billable_tokens(
        Some(model),
        usage.input_uncached_tokens.max(0) as u64,
        usage.input_cached_tokens.max(0) as u64,
        usage.output_tokens.max(0) as u64,
        multipliers,
    )
}

#[cfg(test)]
mod tests {
    use llm_access_kiro::cache_policy::default_kiro_cache_policy;

    use super::*;

    fn minimum_policy(ratio: f64, max_input_growth_multiplier: f64) -> KiroCachePolicy {
        let mut policy = default_kiro_cache_policy();
        policy.minimum_cache_hit_rate.enabled = true;
        policy.minimum_cache_hit_rate.ratio = ratio;
        policy.minimum_cache_hit_rate.max_input_growth_multiplier = max_input_growth_multiplier;
        policy
    }

    #[test]
    fn minimum_cache_hit_rate_grows_input_from_credit_interval_and_reduces_uncached() {
        let policy = minimum_policy(0.5, 2.0);

        let adjusted = apply_minimum_cache_hit_rate(&policy, 1_000_000, 80, 20, Some(1.0));

        assert_eq!(adjusted, (50, 110));
    }

    #[test]
    fn input_growth_multiplier_tracks_credit_ratio_bands() {
        let policy = minimum_policy(0.5, 2.0);

        assert!((credit_linked_input_growth_multiplier(&policy, Some(0.58)) - 1.0).abs() < 1e-9);
        assert!((credit_linked_input_growth_multiplier(&policy, Some(1.0)) - 1.6).abs() < 1e-9);
        assert!((credit_linked_input_growth_multiplier(&policy, Some(2.5)) - 2.0).abs() < 1e-9);
    }

    #[test]
    fn minimum_cache_hit_rate_can_raise_a_zero_cache_estimate() {
        let policy = minimum_policy(0.25, 2.0);

        let adjusted = apply_minimum_cache_hit_rate(&policy, 1_000_000, 100, 0, Some(2.5));

        assert_eq!(adjusted, (75, 125));
    }

    #[test]
    fn minimum_cache_hit_rate_respects_configured_input_growth_limit() {
        let policy = minimum_policy(0.5, 1.2);

        let adjusted = apply_minimum_cache_hit_rate(&policy, 1_000_000, 80, 20, Some(2.5));

        assert_eq!(adjusted, (50, 70));
    }

    #[test]
    fn minimum_cache_hit_rate_respects_model_context_limit() {
        let policy = minimum_policy(0.5, 10.0);

        let adjusted = apply_minimum_cache_hit_rate(&policy, 120, 80, 20, Some(2.5));

        assert_eq!(adjusted, (50, 70));
    }

    #[test]
    fn minimum_cache_hit_rate_supports_tenfold_input_growth() {
        let policy = minimum_policy(0.5, 10.0);

        let adjusted = apply_minimum_cache_hit_rate(&policy, 1_000_000, 80, 20, Some(2.5));

        assert_eq!(adjusted, (50, 950));
    }

    #[test]
    fn minimum_cache_hit_rate_does_not_grow_without_a_credit_interval() {
        let policy = minimum_policy(0.5, 2.0);

        let adjusted = apply_minimum_cache_hit_rate(&policy, 1_000_000, 80, 20, None);

        assert_eq!(adjusted, (50, 50));
    }

    #[test]
    fn disabled_minimum_cache_hit_rate_keeps_existing_estimate() {
        let policy = default_kiro_cache_policy();

        let adjusted = apply_minimum_cache_hit_rate(&policy, 1_000_000, 80, 20, Some(2.5));

        assert_eq!(adjusted, (80, 20));
    }

    #[test]
    fn latest_runtime_token_usage_maps_to_exact_anthropic_cache_fields() {
        let usage = anthropic_usage_json_from_upstream(TokenUsage {
            uncached_input_tokens: 11,
            cache_read_input_tokens: 22,
            cache_write_input_tokens: 3,
            output_tokens: 7,
            ..Default::default()
        });

        assert_eq!(usage["input_tokens"], 11);
        assert_eq!(usage["cache_read_input_tokens"], 22);
        assert_eq!(usage["cache_creation_input_tokens"], 3);
        assert_eq!(usage["cache_creation"]["ephemeral_5m_input_tokens"], 3);
        assert_eq!(usage["output_tokens"], 7);
    }

    #[test]
    fn cache_adjustment_diagnostics_exposes_real_adjusted_and_growth_values() {
        let policy = minimum_policy(0.5, 2.0);
        let usage = KiroUsageSummary {
            input_uncached_tokens: 50,
            input_cached_tokens: 110,
            output_tokens: 5,
            credit_usage: Some(1.0),
            credit_usage_missing: false,
            credit_input_floor_adjustment: None,
            cache_adjustment: Some(KiroCacheUsageAdjustment {
                real_input_uncached_tokens: 80,
                real_input_cached_tokens: 20,
            }),
            upstream_token_usage: None,
        };

        let diagnostics = kiro_cache_adjustment_routing_diagnostics(
            Some(r#"{"selected_account":"kiro-a"}"#),
            "claude-opus-4-6",
            usage,
            &policy,
            None,
        )
        .expect("adjustment diagnostics");
        let value: serde_json::Value = serde_json::from_str(&diagnostics).expect("valid json");
        let adjustment = &value["kiro_cache_adjustment"];

        assert_eq!(value["selected_account"], "kiro-a");
        assert_eq!(adjustment["real_input_total_tokens"], 100);
        assert_eq!(adjustment["adjusted_input_total_tokens"], 160);
        assert_eq!(adjustment["adjusted_input_uncached_tokens"], 50);
        assert_eq!(adjustment["adjusted_input_cached_tokens"], 110);
        assert_eq!(adjustment["applied_input_growth_multiplier"], 1.6);
    }

    #[test]
    fn cache_adjustment_diagnostics_keeps_legacy_event_shape_when_not_adjusted() {
        let policy = minimum_policy(0.5, 2.0);
        let usage = KiroUsageSummary {
            input_uncached_tokens: 80,
            input_cached_tokens: 20,
            output_tokens: 5,
            credit_usage: Some(1.0),
            credit_usage_missing: false,
            credit_input_floor_adjustment: None,
            cache_adjustment: None,
            upstream_token_usage: None,
        };

        assert_eq!(
            kiro_cache_adjustment_routing_diagnostics(
                Some(r#"{"selected_account":"kiro-a"}"#),
                "claude-opus-4-6",
                usage,
                &policy,
                None,
            )
            .as_deref(),
            Some(r#"{"selected_account":"kiro-a"}"#),
        );
    }
}
