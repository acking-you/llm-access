//! Conversions between control-plane records and request-cache value types
//! (authenticated keys, proxy configs, cached Codex/Kiro account views).

use anyhow::Context;
use llm_access_core::store::{AuthenticatedKey, ProviderProxyConfig};
use llm_access_kiro::cache_policy::{resolve_effective_kiro_cache_policy, KiroCachePolicy};

use super::{
    decode::decode_codex_account_settings, json::non_negative_i64_to_u64,
    proxy_support::resolve_provider_proxy_config_from_context, CodexRouteCandidateRow,
    KiroCachedStatusParts, KiroRouteCandidateRow, ProviderProxyResolutionContext,
};
use crate::records::KeyBundle;

fn resolve_account_proxy(
    proxy_mode: &str,
    proxy_config_id: Option<&str>,
    proxy_context: &ProviderProxyResolutionContext,
) -> (Option<ProviderProxyConfig>, Option<String>) {
    match resolve_provider_proxy_config_from_context(proxy_mode, proxy_config_id, proxy_context) {
        Ok(proxy) => (proxy, None),
        Err(error) => (None, Some(format!("proxy configuration invalid: {error}"))),
    }
}

pub fn cached_authenticated_key_from_value(
    key: &AuthenticatedKey,
) -> crate::request_cache::CachedAuthenticatedKey {
    crate::request_cache::CachedAuthenticatedKey {
        request_max_concurrency: key.request_max_concurrency,
        request_min_start_interval_ms: key.request_min_start_interval_ms,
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
        moderation_fallback_enabled: key.moderation_fallback_enabled,
        codex_fallback: key.codex_fallback.clone(),
        cursor_cache_hit_rate_bps: key.cursor_cache_hit_rate_bps,
        reasoning_effort: key.reasoning_effort,
        reasoning_mode: key.reasoning_mode,
    }
}

pub fn cached_authenticated_key_from_bundle(
    bundle: &KeyBundle,
) -> crate::request_cache::CachedAuthenticatedKey {
    cached_authenticated_key_from_value(&AuthenticatedKey {
        request_max_concurrency: bundle
            .route
            .request_max_concurrency
            .and_then(non_negative_i64_to_u64),
        request_min_start_interval_ms: bundle
            .route
            .request_min_start_interval_ms
            .and_then(non_negative_i64_to_u64),
        key_id: bundle.key.key_id.clone(),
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
        moderation_fallback_enabled: bundle.route.moderation_fallback_enabled,
        codex_fallback: bundle.route.codex_fallback.clone(),
        cursor_cache_hit_rate_bps: bundle.route.cursor_cache_hit_rate_bps,
        reasoning_effort: bundle.route.reasoning_effort,
        reasoning_mode: bundle.route.reasoning_mode,
    })
}

pub fn authenticated_key_from_cached(
    key: crate::request_cache::CachedAuthenticatedKey,
) -> AuthenticatedKey {
    AuthenticatedKey {
        request_max_concurrency: key.request_max_concurrency,
        request_min_start_interval_ms: key.request_min_start_interval_ms,
        key_id: key.key_id,
        key_name: key.key_name,
        provider_type: key.provider_type,
        protocol_family: key.protocol_family,
        status: key.status,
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
        moderation_fallback_enabled: key.moderation_fallback_enabled,
        codex_fallback: key.codex_fallback.clone(),
        cursor_cache_hit_rate_bps: key.cursor_cache_hit_rate_bps,
        reasoning_effort: key.reasoning_effort,
        reasoning_mode: key.reasoning_mode,
    }
}

pub fn cached_proxy_from_option(
    proxy: Option<ProviderProxyConfig>,
) -> Option<crate::request_cache::CachedProxyConfig> {
    proxy.map(Into::into)
}

pub fn proxy_from_cached_option(
    proxy: Option<crate::request_cache::CachedProxyConfig>,
) -> Option<ProviderProxyConfig> {
    proxy.map(Into::into)
}

pub fn build_cached_kiro_account_view(
    row: &KiroRouteCandidateRow,
    cached_status: Option<KiroCachedStatusParts>,
    proxy_context: &ProviderProxyResolutionContext,
    generation: i64,
) -> anyhow::Result<crate::request_cache::CachedKiroAccountView> {
    let cached_balance = cached_status
        .as_ref()
        .and_then(|(balance, _)| balance.as_ref());
    let routing_identity = cached_balance
        .and_then(|balance| balance.user_id.clone())
        .or_else(|| row.user_id.clone())
        .unwrap_or_else(|| row.account_name.clone());
    let proxy_mode = row.proxy_mode.clone().unwrap_or_else(|| {
        if row.proxy_config_id.is_some() {
            "fixed".to_string()
        } else {
            "inherit".to_string()
        }
    });
    let proxy_config_id = row
        .proxy_config_id
        .clone()
        .or_else(|| row.auth_proxy_config_id.clone());
    let (proxy, routing_error) =
        resolve_account_proxy(&proxy_mode, proxy_config_id.as_deref(), proxy_context);
    Ok(crate::request_cache::CachedKiroAccountView {
        account_name: row.account_name.clone(),
        generation,
        profile_arn: row.profile_arn.clone().or(row.auth_profile_arn.clone()),
        user_id: row.user_id.clone(),
        status: row.status.clone(),
        request_max_concurrency: row.max_concurrency.and_then(non_negative_i64_to_u64),
        request_rpm_limit: row.rpm_limit.max(1) as u64,
        request_min_start_interval_ms: row.min_start_interval_ms.and_then(non_negative_i64_to_u64),
        last_error: row.last_error.clone(),
        routing_error,
        disabled: row.disabled,
        minimum_remaining_credits_before_block: row.minimum_remaining_credits_before_block,
        manual_usage_limit: row.manual_usage_limit,
        pool_strategy: row.pool_strategy.clone(),
        api_region: row
            .api_region
            .clone()
            .unwrap_or_else(|| "us-east-1".to_string()),
        proxy: cached_proxy_from_option(proxy),
        routing_identity,
        cached_balance: cached_status.as_ref().and_then(|(balance, _)| {
            balance
                .clone()
                .map(|balance| balance.with_manual_usage_limit(row.manual_usage_limit))
        }),
        cached_cache: cached_status.as_ref().map(|(_, cache)| cache.clone()),
    })
}

pub fn cached_codex_account_view_from_row(
    row: &CodexRouteCandidateRow,
    generation: i64,
    proxy_context: &ProviderProxyResolutionContext,
) -> anyhow::Result<crate::request_cache::CachedCodexAccountView> {
    let settings = decode_codex_account_settings(&row.settings_json)?;
    let (proxy, routing_error) = resolve_account_proxy(
        &settings.proxy_mode,
        settings.proxy_config_id.as_deref(),
        proxy_context,
    );
    Ok(crate::request_cache::CachedCodexAccountView {
        account_name: row.account_name.clone(),
        installation_id: row.installation_id.clone(),
        account_id: row.account_id.clone(),
        generation,
        status: row.status.clone(),
        map_gpt53_codex_to_spark: settings.map_gpt53_codex_to_spark,
        auth_refresh_enabled: settings.auth_refresh_enabled,
        default_environment: settings.default_environment.clone(),
        session_capacity: settings.session_capacity,
        auto_reset_rate_limit_enabled: settings.auto_reset_rate_limit_enabled,
        auto_reset_rate_limit_threshold_percent: settings.auto_reset_rate_limit_threshold_percent,
        route_weight_tier: settings.route_weight_tier.clone(),
        request_max_concurrency: settings.request_max_concurrency,
        request_min_start_interval_ms: settings.request_min_start_interval_ms,
        request_rpm_limit: settings.request_rpm_limit,
        codex_fast_enabled: settings.codex_fast_enabled,
        codex_image_generation_enabled: settings.codex_image_generation_enabled,
        codex_image_generation_max_concurrency: settings.codex_image_generation_max_concurrency,
        last_refresh_at_ms: row.last_refresh_at_ms,
        last_error: row.last_error.clone(),
        routing_error,
        access_token: row.access_token.clone(),
        proxy: cached_proxy_from_option(proxy),
    })
}

pub fn effective_kiro_cache_policy_json(
    runtime_policy_json: &str,
    override_json: Option<&str>,
) -> anyhow::Result<String> {
    let runtime_policy = serde_json::from_str::<KiroCachePolicy>(runtime_policy_json)
        .context("parse runtime kiro cache policy")?;
    let effective_policy = resolve_effective_kiro_cache_policy(&runtime_policy, override_json)
        .context("resolve effective kiro cache policy")?;
    serde_json::to_string(&effective_policy).context("serialize effective kiro cache policy")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use llm_access_core::store::{
        default_proxy_bindings, KEY_STATUS_ACTIVE, PROVIDER_CODEX, PROVIDER_KIRO,
    };

    use super::{build_cached_kiro_account_view, cached_codex_account_view_from_row};
    use crate::postgres::{
        CodexRouteCandidateRow, KiroRouteCandidateRow, ProviderProxyResolutionContext,
    };

    fn proxy_context(provider: &str) -> ProviderProxyResolutionContext {
        ProviderProxyResolutionContext {
            proxy_configs_by_id: BTreeMap::new(),
            binding: default_proxy_bindings()
                .into_iter()
                .find(|binding| binding.provider_type == provider)
                .expect("supported provider binding"),
        }
    }

    #[test]
    fn kiro_missing_fixed_proxy_keeps_account_fail_closed() {
        let row = KiroRouteCandidateRow {
            account_name: "kiro-invalid-proxy".to_string(),
            profile_arn: None,
            user_id: None,
            status: KEY_STATUS_ACTIVE.to_string(),
            max_concurrency: None,
            rpm_limit: 1,
            min_start_interval_ms: None,
            proxy_config_id: Some("missing-proxy".to_string()),
            last_error: None,
            disabled: false,
            minimum_remaining_credits_before_block: 0.0,
            manual_usage_limit: None,
            auth_profile_arn: None,
            api_region: None,
            pool_strategy: "default".to_string(),
            proxy_mode: Some("fixed".to_string()),
            auth_proxy_config_id: None,
        };

        let view = build_cached_kiro_account_view(&row, None, &proxy_context(PROVIDER_KIRO), 1)
            .expect("invalid routing config should not abort the snapshot");

        assert!(view.proxy.is_none());
        assert!(view
            .routing_error
            .as_deref()
            .is_some_and(|error| error.contains("missing-proxy")));
    }

    #[test]
    fn codex_missing_fixed_proxy_keeps_account_fail_closed() {
        let row = CodexRouteCandidateRow {
            account_name: "codex-invalid-proxy".to_string(),
            installation_id: "installation".to_string(),
            account_id: None,
            status: KEY_STATUS_ACTIVE.to_string(),
            settings_json: serde_json::json!({
                "proxy_mode": "fixed",
                "proxy_config_id": "missing-proxy"
            })
            .to_string(),
            last_refresh_at_ms: None,
            last_error: None,
            access_token: None,
        };

        let view = cached_codex_account_view_from_row(&row, 1, &proxy_context(PROVIDER_CODEX))
            .expect("invalid routing config should not abort the snapshot");

        assert!(view.proxy.is_none());
        assert!(view
            .routing_error
            .as_deref()
            .is_some_and(|error| error.contains("missing-proxy")));
    }
}
