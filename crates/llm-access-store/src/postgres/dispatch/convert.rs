//! Replica converters shared by authoritative Postgres hydrate, Valkey
//! request-cache seeding, and lazy fill.
//!
//! These keep routing/token entries, request snapshots, and layer samples in
//! one place so Monitor/Usage `terminal_layer` values stay consistent.

use llm_access_core::store::{self as core_store, DispatchLayerSample};

use super::super::{
    cache_convert::{
        cached_proxy_from_option, effective_kiro_cache_policy_json, proxy_from_cached_option,
    },
    json::{decode_optional_json, non_negative_i64_to_u64},
};
use crate::{
    local_dispatch_cache::{
        CodexRoutingEntry, DispatchReplica, GroupEntry, KeyDispatchEntry, KeyRoutePolicy,
        KiroRoutingEntry, TokenEntry,
    },
    records::{KeyBundle, KeyRouteConfig, RuntimeConfigRecord},
    request_cache::{
        CachedAccountAuth, CachedAuthenticatedKey, CachedCodexAccountView,
        CachedCodexRequestSnapshot, CachedKiroAccountView, CachedKiroRequestSnapshot,
    },
};

pub(crate) fn kiro_entry_from_view(
    view: crate::request_cache::CachedKiroAccountView,
) -> KiroRoutingEntry {
    let status_refreshed_at_ms = view
        .cached_cache
        .as_ref()
        .and_then(|cache| cache.last_checked_at.or(cache.last_success_at))
        .unwrap_or(0);
    KiroRoutingEntry {
        account_name: view.account_name,
        profile_arn: view.profile_arn,
        user_id: view.user_id,
        status: view.status,
        request_max_concurrency: view.request_max_concurrency,
        request_rpm_limit: view.request_rpm_limit,
        request_min_start_interval_ms: view.request_min_start_interval_ms,
        last_error: view.last_error,
        routing_error: view.routing_error,
        disabled: view.disabled,
        minimum_remaining_credits_before_block: view.minimum_remaining_credits_before_block,
        manual_usage_limit: view.manual_usage_limit,
        pool_strategy: view.pool_strategy,
        api_region: view.api_region,
        proxy: proxy_from_cached_option(view.proxy),
        routing_identity: view.routing_identity,
        last_refresh_at_ms: None,
        account_updated_at_ms: 0,
        account_apply_seq: 0,
        cached_balance: view.cached_balance,
        cached_cache: view.cached_cache,
        status_refreshed_at_ms,
        status_apply_seq: 0,
    }
}

pub(crate) fn codex_entry_from_view(
    view: crate::request_cache::CachedCodexAccountView,
) -> CodexRoutingEntry {
    CodexRoutingEntry {
        account_name: view.account_name,
        installation_id: view.installation_id,
        account_id: view.account_id,
        status: view.status,
        map_gpt53_codex_to_spark: view.map_gpt53_codex_to_spark,
        auth_refresh_enabled: view.auth_refresh_enabled,
        default_environment: view.default_environment,
        session_capacity: view.session_capacity,
        auto_reset_rate_limit_enabled: view.auto_reset_rate_limit_enabled,
        auto_reset_rate_limit_threshold_percent: view.auto_reset_rate_limit_threshold_percent,
        route_weight_tier: view.route_weight_tier,
        request_max_concurrency: view.request_max_concurrency,
        request_min_start_interval_ms: view.request_min_start_interval_ms,
        request_rpm_limit: view.request_rpm_limit,
        codex_fast_enabled: view.codex_fast_enabled,
        codex_image_generation_enabled: view.codex_image_generation_enabled,
        codex_image_generation_max_concurrency: view.codex_image_generation_max_concurrency,
        last_refresh_at_ms: view.last_refresh_at_ms,
        last_error: view.last_error,
        routing_error: view.routing_error,
        access_expires_at_ms: view
            .access_token
            .as_deref()
            .and_then(|token| core_store::codex_access_token_expires_at_ms(Some(token))),
        proxy: proxy_from_cached_option(view.proxy),
        account_updated_at_ms: 0,
        apply_seq: 0,
    }
}

pub(crate) fn key_entry_from_bundle(
    bundle: &KeyBundle,
    selected: Vec<String>,
    runtime: &RuntimeConfigRecord,
    groups: &hashbrown::HashMap<String, GroupEntry>,
) -> KeyDispatchEntry {
    let cache_policy_json = effective_kiro_cache_policy_json(
        &runtime.kiro_cache_policy_json,
        bundle.route.kiro_cache_policy_override_json.as_deref(),
    )
    .unwrap_or_else(|_| runtime.kiro_cache_policy_json.clone());
    let model_channel_preferences = core_store::normalize_kiro_model_channel_preferences(
        decode_optional_json(bundle.route.kiro_model_channel_preferences_json.as_deref())
            .unwrap_or_default(),
    );
    let model_group_preference_group_ids = model_group_ids_from_route(&bundle.route);
    let model_group_preferred_account_names =
        resolve_model_group_prefs(&model_group_preference_group_ids, &selected, groups);
    let mut policy = KeyRoutePolicy {
        moderation_enabled: bundle.route.moderation_enabled,
        moderation_fallback_enabled: bundle.route.moderation_fallback_enabled,
        codex_fallback: bundle.route.codex_fallback.clone(),
        cursor_cache_hit_rate_bps: bundle.route.cursor_cache_hit_rate_bps,
        reasoning_effort: bundle.route.reasoning_effort,
        reasoning_mode: bundle.route.reasoning_mode,
        request_validation_enabled: bundle.route.kiro_request_validation_enabled,
        cache_estimation_enabled: bundle.route.kiro_cache_estimation_enabled,
        zero_cache_debug_enabled: bundle.route.kiro_zero_cache_debug_enabled,
        full_request_logging_enabled: bundle.route.kiro_full_request_logging_enabled,
        policy_fallback_enabled: bundle.route.kiro_policy_fallback_enabled,
        policy_fallback_model: bundle.route.kiro_policy_fallback_model.clone(),
        remote_media_resolution_enabled: bundle.route.kiro_remote_media_resolution_enabled,
        latency_routing_enabled: bundle.route.kiro_latency_routing_enabled,
        thinking_guard_enabled: bundle.route.kiro_thinking_guard_enabled,
        model_name_map_json: bundle
            .route
            .model_name_map_json
            .clone()
            .unwrap_or_else(|| "{}".to_string()),
        model_group_preferred_account_names,
        model_group_preference_group_ids,
        cache_kmodels_json: runtime.kiro_cache_kmodels_json.clone(),
        cache_policy_json,
        cache_policy_override_json: bundle.route.kiro_cache_policy_override_json.clone(),
        billable_model_multipliers_json: bundle
            .route
            .kiro_billable_model_multipliers_override_json
            .clone()
            .unwrap_or_else(|| runtime.kiro_billable_model_multipliers_json.clone()),
        billable_model_multipliers_override_json: bundle
            .route
            .kiro_billable_model_multipliers_override_json
            .clone(),
        request_max_concurrency: bundle
            .route
            .request_max_concurrency
            .and_then(non_negative_i64_to_u64),
        request_min_start_interval_ms: bundle
            .route
            .request_min_start_interval_ms
            .and_then(non_negative_i64_to_u64),
        preferred_pool_strategy: bundle.route.preferred_pool_strategy.clone(),
        codex_fast_enabled: bundle.route.codex_fast_enabled,
        codex_fast_mode: bundle.route.codex_fast_mode,
        codex_strict_session_rejection_enabled: bundle.route.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: bundle.route.codex_image_generation_enabled,
        codex_image_direct_generation_enabled: bundle.route.codex_image_direct_generation_enabled,
        anthropic_upstream_pool_mode: bundle.route.kiro_anthropic_upstream_pool_mode.clone(),
        model_channel_preferences,
        ..KeyRoutePolicy::default()
    };
    crate::local_dispatch_cache::stamp_key_runtime_policy(&mut policy, runtime);
    KeyDispatchEntry {
        key_id: bundle.key.key_id.clone(),
        key_hash: bundle.key.key_hash.clone(),
        key_name: bundle.key.name.clone(),
        provider_type: bundle.key.provider_type.clone(),
        protocol_family: bundle.key.protocol_family.clone(),
        status: bundle.key.status.clone(),
        quota_billable_limit: bundle.key.quota_billable_limit,
        billable_tokens_used: bundle.rollup.billable_tokens,
        codex_responses_lite_enabled: bundle.route.codex_responses_lite_enabled,
        codex_strip_encrypted_content: bundle.route.codex_strip_encrypted_content,
        codex_full_request_logging_enabled: bundle.route.codex_full_request_logging_enabled,
        codex_account_rpm_exempt: bundle.route.codex_account_rpm_exempt,
        kiro_thinking_guard_enabled: bundle.route.kiro_thinking_guard_enabled,
        kiro_context_compaction_enabled: bundle.route.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: bundle.route.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: bundle.route.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: bundle.route.kiro_low_load_routing_enabled,
        route_strategy: bundle
            .route
            .route_strategy
            .clone()
            .unwrap_or_else(|| "auto".to_string()),
        account_group_id: bundle.route.account_group_id.clone(),
        selected_account_names: selected,
        uses_default_account_pool: route_uses_default_pool(&bundle.route),
        key_updated_at_ms: bundle.key.updated_at_ms,
        apply_seq: 0,
        policy,
    }
}

pub(super) fn key_entry_from_kiro_snapshot(
    snapshot: CachedKiroRequestSnapshot,
    key_hash: &str,
) -> KeyDispatchEntry {
    KeyDispatchEntry {
        key_id: snapshot.key.key_id,
        key_hash: key_hash.to_string(),
        key_name: snapshot.key.key_name,
        provider_type: snapshot.key.provider_type,
        protocol_family: snapshot.key.protocol_family,
        status: snapshot.key.status,
        quota_billable_limit: snapshot.key.quota_billable_limit,
        billable_tokens_used: snapshot.key.billable_tokens_used,
        codex_responses_lite_enabled: snapshot.key.codex_responses_lite_enabled,
        codex_strip_encrypted_content: snapshot.key.codex_strip_encrypted_content,
        codex_full_request_logging_enabled: snapshot.key.codex_full_request_logging_enabled,
        codex_account_rpm_exempt: snapshot.key.codex_account_rpm_exempt,
        kiro_thinking_guard_enabled: snapshot.key.kiro_thinking_guard_enabled,
        kiro_context_compaction_enabled: snapshot.key.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: snapshot.key.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: snapshot.key.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: snapshot.key.kiro_low_load_routing_enabled,
        route_strategy: snapshot.route_strategy.clone(),
        account_group_id: snapshot.account_group_id_at_event.clone(),
        uses_default_account_pool: snapshot.account_group_id_at_event.is_none()
            && snapshot.route_strategy != "fixed",
        selected_account_names: snapshot.selected_account_names,
        key_updated_at_ms: snapshot.key_updated_at_ms,
        apply_seq: 0,
        policy: KeyRoutePolicy {
            upstream_headers_timeout_ms: snapshot.upstream_headers_timeout_ms,
            stream_idle_timeout_ms: snapshot.stream_idle_timeout_ms,
            rate_limit_cooldown_seconds: snapshot.rate_limit_cooldown_seconds,
            moderation_enabled: snapshot.moderation_enabled,
            request_validation_enabled: snapshot.request_validation_enabled,
            cache_estimation_enabled: snapshot.cache_estimation_enabled,
            zero_cache_debug_enabled: snapshot.zero_cache_debug_enabled,
            full_request_logging_enabled: snapshot.full_request_logging_enabled,
            policy_fallback_enabled: snapshot.policy_fallback_enabled,
            policy_fallback_model: snapshot.policy_fallback_model,
            remote_media_resolution_enabled: snapshot.remote_media_resolution_enabled,
            latency_routing_enabled: snapshot.latency_routing_enabled,
            thinking_guard_enabled: snapshot.thinking_guard_enabled,
            model_name_map_json: snapshot.model_name_map_json,
            model_group_preferred_account_names: snapshot.model_group_preferred_account_names,
            model_group_preference_group_ids: snapshot.model_group_preference_group_ids,
            cache_kmodels_json: snapshot.cache_kmodels_json,
            cache_policy_json: snapshot.cache_policy_json,
            cache_policy_override_json: snapshot.cache_policy_override_json,
            context_usage_min_request_tokens: snapshot.context_usage_min_request_tokens,
            compact_trigger_tokens: snapshot.compact_trigger_tokens,
            prefix_cache_mode: snapshot.prefix_cache_mode,
            prefix_cache_max_tokens: snapshot.prefix_cache_max_tokens,
            prefix_cache_entry_ttl_seconds: snapshot.prefix_cache_entry_ttl_seconds,
            conversation_anchor_max_entries: snapshot.conversation_anchor_max_entries,
            conversation_anchor_ttl_seconds: snapshot.conversation_anchor_ttl_seconds,
            billable_model_multipliers_json: snapshot.billable_model_multipliers_json,
            billable_model_multipliers_override_json: snapshot
                .billable_model_multipliers_override_json,
            request_max_concurrency: snapshot.request_max_concurrency,
            request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
            preferred_pool_strategy: snapshot.preferred_pool_strategy,
            status_refresh_interval_seconds: snapshot.status_refresh_interval_seconds,
            anthropic_upstream_pool_mode: snapshot.anthropic_upstream_pool_mode,
            model_channel_preferences: snapshot.model_channel_preferences,
            ..KeyRoutePolicy::default()
        },
    }
}

pub(super) fn key_entry_from_codex_snapshot(
    snapshot: CachedCodexRequestSnapshot,
    key_hash: &str,
) -> KeyDispatchEntry {
    KeyDispatchEntry {
        key_id: snapshot.key.key_id,
        key_hash: key_hash.to_string(),
        key_name: snapshot.key.key_name,
        provider_type: snapshot.key.provider_type,
        protocol_family: snapshot.key.protocol_family,
        status: snapshot.key.status,
        quota_billable_limit: snapshot.key.quota_billable_limit,
        billable_tokens_used: snapshot.key.billable_tokens_used,
        codex_responses_lite_enabled: snapshot.key.codex_responses_lite_enabled,
        codex_strip_encrypted_content: snapshot.key.codex_strip_encrypted_content,
        codex_full_request_logging_enabled: snapshot.key.codex_full_request_logging_enabled,
        codex_account_rpm_exempt: snapshot.key.codex_account_rpm_exempt,
        kiro_thinking_guard_enabled: snapshot.key.kiro_thinking_guard_enabled,
        kiro_context_compaction_enabled: snapshot.key.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: snapshot.key.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: snapshot.key.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: snapshot.key.kiro_low_load_routing_enabled,
        route_strategy: snapshot.route_strategy.clone(),
        account_group_id: snapshot.account_group_id_at_event.clone(),
        uses_default_account_pool: snapshot.account_group_id_at_event.is_none()
            && snapshot.route_strategy != "fixed",
        selected_account_names: snapshot.selected_account_names,
        key_updated_at_ms: snapshot.key_updated_at_ms,
        apply_seq: 0,
        policy: KeyRoutePolicy {
            moderation_enabled: snapshot.moderation_enabled,
            request_max_concurrency: snapshot.request_max_concurrency,
            request_min_start_interval_ms: snapshot.request_min_start_interval_ms,
            codex_fast_enabled: snapshot.codex_fast_enabled,
            codex_fast_mode: snapshot.codex_fast_mode,
            codex_strict_session_rejection_enabled: snapshot.codex_strict_session_rejection_enabled,
            codex_image_generation_enabled: snapshot.codex_image_generation_enabled,
            codex_image_direct_generation_enabled: snapshot.codex_image_direct_generation_enabled,
            ..KeyRoutePolicy::default()
        },
    }
}

pub(super) fn route_uses_default_pool(route: &KeyRouteConfig) -> bool {
    route.route_strategy.as_deref().unwrap_or("auto") != "fixed"
        && route
            .account_group_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .is_none()
        && decode_optional_json::<Vec<String>>(route.auto_account_names_json.as_deref())
            .map(|names| names.is_empty())
            .unwrap_or(true)
}

fn model_group_ids_from_route(
    route: &KeyRouteConfig,
) -> std::collections::BTreeMap<String, String> {
    let raw = decode_optional_json::<std::collections::BTreeMap<String, String>>(
        route.kiro_model_group_preferences_json.as_deref(),
    )
    .unwrap_or_default();
    core_store::normalize_kiro_model_group_preferences(raw)
}

fn resolve_model_group_prefs(
    preferences: &std::collections::BTreeMap<String, String>,
    selected: &[String],
    groups: &hashbrown::HashMap<String, GroupEntry>,
) -> std::collections::BTreeMap<String, Vec<String>> {
    let selected = selected
        .iter()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let mut resolved = std::collections::BTreeMap::new();
    for (model, group_id) in preferences {
        let Some(group) = groups.get(group_id) else {
            continue;
        };
        let names = group
            .account_names
            .iter()
            .filter(|name| selected.contains(*name))
            .cloned()
            .collect::<Vec<_>>();
        resolved.insert(model.clone(), names);
    }
    resolved
}

pub(super) fn stamp_account_clocks_from_tokens(replica: &mut DispatchReplica) {
    for (name, token) in &replica.tokens.kiro_auth {
        if let Some(account) = replica.routing.kiro_accounts.get_mut(name) {
            account.account_updated_at_ms = token.updated_at_ms;
        }
    }
    for (name, token) in &replica.tokens.codex_auth {
        if let Some(account) = replica.routing.codex_accounts.get_mut(name) {
            account.account_updated_at_ms = token.updated_at_ms;
        }
    }
}

pub(super) fn access_token_from_auth_json(auth_json: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(auth_json).ok()?;
    value
        .get("access_token")
        .and_then(serde_json::Value::as_str)
        .or_else(|| value.get("accessToken").and_then(serde_json::Value::as_str))
        .or_else(|| {
            value.get("tokens").and_then(|tokens| {
                tokens
                    .get("access_token")
                    .and_then(serde_json::Value::as_str)
            })
        })
        .or_else(|| {
            value.get("tokens").and_then(|tokens| {
                tokens
                    .get("accessToken")
                    .and_then(serde_json::Value::as_str)
            })
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

pub(super) fn authenticated_key_from_entry(key: &KeyDispatchEntry) -> CachedAuthenticatedKey {
    CachedAuthenticatedKey {
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        provider_type: key.provider_type.clone(),
        protocol_family: key.protocol_family.clone(),
        status: key.status.clone(),
        quota_billable_limit: key.quota_billable_limit,
        billable_tokens_used: key.billable_tokens_used,
        codex_responses_lite_enabled: key.codex_responses_lite_enabled,
        codex_strip_encrypted_content: key.codex_strip_encrypted_content,
        codex_full_request_logging_enabled: key.codex_full_request_logging_enabled,
        codex_account_rpm_exempt: key.codex_account_rpm_exempt,
        kiro_thinking_guard_enabled: key.kiro_thinking_guard_enabled,
        kiro_context_compaction_enabled: key.kiro_context_compaction_enabled,
        kiro_claude_auto_approve_enabled: key.kiro_claude_auto_approve_enabled,
        kiro_image_pruning_enabled: key.kiro_image_pruning_enabled,
        kiro_low_load_routing_enabled: key.kiro_low_load_routing_enabled,
        moderation_fallback_enabled: key.policy.moderation_fallback_enabled,
        codex_fallback: key.policy.codex_fallback.clone(),
        cursor_cache_hit_rate_bps: key.policy.cursor_cache_hit_rate_bps,
        reasoning_effort: key.policy.reasoning_effort,
        reasoning_mode: key.policy.reasoning_mode,
    }
}

pub(super) fn kiro_view_from_entry(
    account: &KiroRoutingEntry,
    generation: i64,
) -> CachedKiroAccountView {
    CachedKiroAccountView {
        generation,
        account_name: account.account_name.clone(),
        profile_arn: account.profile_arn.clone(),
        user_id: account.user_id.clone(),
        status: account.status.clone(),
        request_max_concurrency: account.request_max_concurrency,
        request_rpm_limit: account.request_rpm_limit,
        request_min_start_interval_ms: account.request_min_start_interval_ms,
        last_error: account.last_error.clone(),
        routing_error: account.routing_error.clone(),
        disabled: account.disabled,
        minimum_remaining_credits_before_block: account.minimum_remaining_credits_before_block,
        manual_usage_limit: account.manual_usage_limit,
        pool_strategy: account.pool_strategy.clone(),
        api_region: account.api_region.clone(),
        proxy: cached_proxy_from_option(account.proxy.clone()),
        routing_identity: account.routing_identity.clone(),
        cached_balance: account.cached_balance.clone(),
        cached_cache: account.cached_cache.clone(),
    }
}

pub(super) fn codex_view_from_entry(
    account: &CodexRoutingEntry,
    generation: i64,
    access_token: Option<String>,
) -> CachedCodexAccountView {
    CachedCodexAccountView {
        generation,
        account_name: account.account_name.clone(),
        installation_id: account.installation_id.clone(),
        account_id: account.account_id.clone(),
        status: account.status.clone(),
        map_gpt53_codex_to_spark: account.map_gpt53_codex_to_spark,
        auth_refresh_enabled: account.auth_refresh_enabled,
        default_environment: account.default_environment.clone(),
        session_capacity: account.session_capacity,
        auto_reset_rate_limit_enabled: account.auto_reset_rate_limit_enabled,
        auto_reset_rate_limit_threshold_percent: account.auto_reset_rate_limit_threshold_percent,
        route_weight_tier: account.route_weight_tier.clone(),
        request_max_concurrency: account.request_max_concurrency,
        request_min_start_interval_ms: account.request_min_start_interval_ms,
        request_rpm_limit: account.request_rpm_limit,
        codex_fast_enabled: account.codex_fast_enabled,
        codex_image_generation_enabled: account.codex_image_generation_enabled,
        codex_image_generation_max_concurrency: account.codex_image_generation_max_concurrency,
        last_refresh_at_ms: account.last_refresh_at_ms,
        last_error: account.last_error.clone(),
        routing_error: account.routing_error.clone(),
        access_token,
        proxy: cached_proxy_from_option(account.proxy.clone()),
    }
}

pub(super) fn kiro_snapshot_from_entry(
    key: &KeyDispatchEntry,
    generation: i64,
) -> CachedKiroRequestSnapshot {
    CachedKiroRequestSnapshot {
        key: authenticated_key_from_entry(key),
        generation,
        key_updated_at_ms: key.key_updated_at_ms,
        route_strategy: key.route_strategy.clone(),
        account_group_id_at_event: key.account_group_id.clone(),
        selected_account_names: key.selected_account_names.clone(),
        preferred_pool_strategy: key.policy.preferred_pool_strategy.clone(),
        anthropic_upstream_pool_mode: key.policy.anthropic_upstream_pool_mode.clone(),
        model_group_preferred_account_names: key.policy.model_group_preferred_account_names.clone(),
        model_group_preference_group_ids: key.policy.model_group_preference_group_ids.clone(),
        model_channel_preferences: key.policy.model_channel_preferences.clone(),
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        moderation_enabled: key.policy.moderation_enabled,
        request_validation_enabled: key.policy.request_validation_enabled,
        cache_estimation_enabled: key.policy.cache_estimation_enabled,
        zero_cache_debug_enabled: key.policy.zero_cache_debug_enabled,
        full_request_logging_enabled: key.policy.full_request_logging_enabled,
        policy_fallback_enabled: key.policy.policy_fallback_enabled,
        policy_fallback_model: key.policy.policy_fallback_model.clone(),
        remote_media_resolution_enabled: key.policy.remote_media_resolution_enabled,
        latency_routing_enabled: key.policy.latency_routing_enabled,
        thinking_guard_enabled: key.policy.thinking_guard_enabled,
        model_name_map_json: key.policy.model_name_map_json.clone(),
        cache_kmodels_json: key.policy.cache_kmodels_json.clone(),
        cache_policy_json: key.policy.cache_policy_json.clone(),
        cache_policy_override_json: key.policy.cache_policy_override_json.clone(),
        context_usage_min_request_tokens: key.policy.context_usage_min_request_tokens,
        compact_trigger_tokens: key.policy.compact_trigger_tokens,
        upstream_headers_timeout_ms: key.policy.upstream_headers_timeout_ms,
        stream_idle_timeout_ms: key.policy.stream_idle_timeout_ms,
        rate_limit_cooldown_seconds: key.policy.rate_limit_cooldown_seconds,
        prefix_cache_mode: key.policy.prefix_cache_mode.clone(),
        prefix_cache_max_tokens: key.policy.prefix_cache_max_tokens,
        prefix_cache_entry_ttl_seconds: key.policy.prefix_cache_entry_ttl_seconds,
        conversation_anchor_max_entries: key.policy.conversation_anchor_max_entries,
        conversation_anchor_ttl_seconds: key.policy.conversation_anchor_ttl_seconds,
        billable_model_multipliers_json: key.policy.billable_model_multipliers_json.clone(),
        billable_model_multipliers_override_json: key
            .policy
            .billable_model_multipliers_override_json
            .clone(),
        status_refresh_interval_seconds: key.policy.status_refresh_interval_seconds,
    }
}

pub(super) fn codex_snapshot_from_entry(
    key: &KeyDispatchEntry,
    generation: i64,
    runtime: &RuntimeConfigRecord,
) -> CachedCodexRequestSnapshot {
    CachedCodexRequestSnapshot {
        key: authenticated_key_from_entry(key),
        generation,
        key_updated_at_ms: key.key_updated_at_ms,
        route_strategy: key.route_strategy.clone(),
        account_group_id_at_event: key.account_group_id.clone(),
        selected_account_names: key.selected_account_names.clone(),
        request_max_concurrency: key.policy.request_max_concurrency,
        request_min_start_interval_ms: key.policy.request_min_start_interval_ms,
        moderation_enabled: key.policy.moderation_enabled,
        codex_fast_enabled: key.policy.codex_fast_enabled,
        codex_fast_mode: key.policy.codex_fast_mode,
        codex_strict_session_rejection_enabled: key.policy.codex_strict_session_rejection_enabled,
        codex_image_generation_enabled: key.policy.codex_image_generation_enabled,
        codex_image_direct_generation_enabled: key.policy.codex_image_direct_generation_enabled,
        codex_weight_free: runtime.codex_weight_free,
        codex_weight_plus: runtime.codex_weight_plus,
        codex_weight_pro5x: runtime.codex_weight_pro5x,
        codex_weight_pro20x: runtime.codex_weight_pro20x,
    }
}

pub(super) fn token_from_cached_auth(auth: CachedAccountAuth) -> TokenEntry {
    TokenEntry {
        auth_json: auth.auth_json.into(),
        updated_at_ms: auth.updated_at_ms,
        apply_seq: 0,
    }
}

pub(super) fn elapsed_us(started: std::time::Instant) -> u64 {
    started.elapsed().as_micros().min(u64::MAX as u128) as u64
}

pub(super) fn layer_sample(
    layer: &str,
    hit: bool,
    us: u64,
    keys_tried: Option<u64>,
    keys_hit: Option<u64>,
    rows: Option<u64>,
) -> DispatchLayerSample {
    DispatchLayerSample {
        layer: layer.to_string(),
        hit,
        ms: (us / 1_000).min(i64::MAX as u64) as i64,
        us: Some(us),
        keys_tried,
        keys_hit,
        rows,
    }
}
