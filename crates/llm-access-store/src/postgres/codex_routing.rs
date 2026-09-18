//! Codex route quota scoring and cached auth-error derivation used when
//! ordering provider routes by remaining quota.

use std::collections::BTreeMap;

use llm_access_core::store::{
    self as core_store, CodexPublicAccountStatus, CodexRateLimitBucket, CodexRateLimitStatus,
    ProviderCodexRoute,
};

use super::now_ms;
use crate::records::RuntimeConfigRecord;

#[derive(Debug, Clone, Copy, PartialEq)]
struct CodexRouteQuotaScore {
    rank: u8,
    remaining: f64,
    last_success_at: i64,
}

pub fn sort_codex_routes_by_cached_quota(
    routes: &mut [ProviderCodexRoute],
    status: Option<&CodexRateLimitStatus>,
    runtime_config: &RuntimeConfigRecord,
    route_weight_tiers: &BTreeMap<String, Option<String>>,
    limit_id: Option<&str>,
) {
    let status_by_account = status
        .map(|status| {
            status
                .accounts
                .iter()
                .map(|account| (account.name.as_str(), account))
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    let normalized_limit_id = limit_id.and_then(normalize_limit_id);
    let buckets_by_account = normalized_limit_id
        .as_deref()
        .map(|limit_id| {
            status
                .into_iter()
                .flat_map(|status| status.buckets.iter())
                .filter(|bucket| normalize_limit_id(&bucket.limit_id).as_deref() == Some(limit_id))
                .filter_map(|bucket| {
                    bucket
                        .account_name
                        .as_deref()
                        .map(|account_name| (account_name, bucket))
                })
                .collect::<BTreeMap<_, _>>()
        })
        .unwrap_or_default();
    routes.sort_by(|left, right| {
        let score = |route: &ProviderCodexRoute| {
            let route_weight_tier = route_weight_tiers
                .get(&route.account_name)
                .and_then(|value| value.as_deref());
            if normalized_limit_id.is_some() {
                codex_route_limit_quota_score(
                    &route.account_name,
                    &status_by_account,
                    &buckets_by_account,
                    runtime_config,
                    route_weight_tier,
                )
            } else {
                codex_route_quota_score(
                    &route.account_name,
                    &status_by_account,
                    runtime_config,
                    route_weight_tier,
                )
            }
        };
        let left_score = score(left);
        let right_score = score(right);
        right_score
            .rank
            .cmp(&left_score.rank)
            .then_with(|| right_score.remaining.total_cmp(&left_score.remaining))
            .then_with(|| right_score.last_success_at.cmp(&left_score.last_success_at))
            .then_with(|| left.account_name.cmp(&right.account_name))
    });
}

fn codex_route_limit_quota_score(
    account_name: &str,
    status_by_account: &BTreeMap<&str, &CodexPublicAccountStatus>,
    buckets_by_account: &BTreeMap<&str, &CodexRateLimitBucket>,
    runtime_config: &RuntimeConfigRecord,
    route_weight_tier: Option<&str>,
) -> CodexRouteQuotaScore {
    let account_status = status_by_account.get(account_name).copied();
    if account_status.is_some_and(|status| {
        status.status != core_store::KEY_STATUS_ACTIVE || status.usage_error_message.is_some()
    }) {
        return CodexRouteQuotaScore {
            rank: 0,
            remaining: -1.0,
            last_success_at: account_status
                .and_then(|status| status.last_usage_success_at)
                .unwrap_or(0),
        };
    }
    let Some(bucket) = buckets_by_account.get(account_name) else {
        return CodexRouteQuotaScore {
            rank: 2,
            remaining: -1.0,
            last_success_at: account_status
                .and_then(|status| status.last_usage_success_at)
                .unwrap_or(0),
        };
    };
    let Some(remaining) = codex_bucket_remaining_bottleneck(bucket) else {
        return CodexRouteQuotaScore {
            rank: 2,
            remaining: -1.0,
            last_success_at: account_status
                .and_then(|status| status.last_usage_success_at)
                .unwrap_or(0),
        };
    };
    CodexRouteQuotaScore {
        rank: if remaining > 0.0 { 3 } else { 1 },
        remaining: remaining
            * codex_route_weight_multiplier(
                account_status
                    .and_then(|status| status.plan_type.as_deref())
                    .or(bucket.plan_type.as_deref()),
                route_weight_tier,
                runtime_config,
            ),
        last_success_at: account_status
            .and_then(|status| status.last_usage_success_at)
            .unwrap_or(0),
    }
}

fn codex_bucket_remaining_bottleneck(bucket: &CodexRateLimitBucket) -> Option<f64> {
    [bucket.primary.as_ref(), bucket.secondary.as_ref()]
        .into_iter()
        .flatten()
        .map(|window| window.remaining_percent)
        .filter(|value| value.is_finite())
        .map(|value| value.clamp(0.0, 100.0))
        .reduce(f64::min)
}

fn normalize_limit_id(limit_id: &str) -> Option<String> {
    let normalized = limit_id.trim().to_ascii_lowercase().replace('-', "_");
    (!normalized.is_empty()).then_some(normalized)
}

fn codex_route_quota_score(
    account_name: &str,
    status_by_account: &BTreeMap<&str, &CodexPublicAccountStatus>,
    runtime_config: &RuntimeConfigRecord,
    route_weight_tier: Option<&str>,
) -> CodexRouteQuotaScore {
    let Some(status) = status_by_account.get(account_name) else {
        return CodexRouteQuotaScore {
            rank: 2,
            remaining: -1.0,
            last_success_at: 0,
        };
    };
    if status.status != core_store::KEY_STATUS_ACTIVE || status.usage_error_message.is_some() {
        return CodexRouteQuotaScore {
            rank: 0,
            remaining: -1.0,
            last_success_at: status.last_usage_success_at.unwrap_or(0),
        };
    }
    let Some(remaining) = codex_remaining_bottleneck(status) else {
        return CodexRouteQuotaScore {
            rank: 2,
            remaining: -1.0,
            last_success_at: status.last_usage_success_at.unwrap_or(0),
        };
    };
    CodexRouteQuotaScore {
        rank: if remaining > 0.0 { 3 } else { 1 },
        remaining: remaining
            * codex_route_weight_multiplier(
                status.plan_type.as_deref(),
                route_weight_tier,
                runtime_config,
            ),
        last_success_at: status.last_usage_success_at.unwrap_or(0),
    }
}

fn codex_route_weight_multiplier(
    plan_type: Option<&str>,
    route_weight_tier: Option<&str>,
    runtime_config: &RuntimeConfigRecord,
) -> f64 {
    match codex_effective_route_weight_tier(plan_type, route_weight_tier) {
        "free" => runtime_config.codex_weight_free.max(0) as f64,
        "plus" => runtime_config.codex_weight_plus.max(0) as f64,
        "pro20x" => runtime_config.codex_weight_pro20x.max(0) as f64,
        _ => runtime_config.codex_weight_pro5x.max(0) as f64,
    }
}

fn codex_effective_route_weight_tier(
    plan_type: Option<&str>,
    route_weight_tier: Option<&str>,
) -> &'static str {
    match route_weight_tier
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| value.to_ascii_lowercase())
        .as_deref()
    {
        Some("free") => "free",
        Some("plus") => "plus",
        Some("pro5x") => "pro5x",
        Some("pro20x") => "pro20x",
        Some("auto") | None | Some(_) => match plan_type
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| value.to_ascii_lowercase())
            .as_deref()
        {
            Some("free") => "free",
            Some("plus") => "plus",
            Some("pro20x") => "pro20x",
            Some("pro") | Some("pro5x") => "pro5x",
            _ => "free",
        },
    }
}

fn codex_remaining_bottleneck(status: &CodexPublicAccountStatus) -> Option<f64> {
    [status.primary_remaining_percent, status.secondary_remaining_percent]
        .into_iter()
        .flatten()
        .filter(|value| value.is_finite())
        .map(|value| value.clamp(0.0, 100.0))
        .reduce(f64::min)
}

pub fn codex_cached_error_message(
    account_name: &str,
    record_last_error: Option<&str>,
    record_last_refresh_at_ms: Option<i64>,
    auth_refresh_enabled: bool,
    auth_json: &str,
    status_by_account: &BTreeMap<String, CodexPublicAccountStatus>,
) -> Option<String> {
    codex_cached_error_message_for_status(
        record_last_error,
        record_last_refresh_at_ms,
        auth_refresh_enabled,
        auth_json,
        status_by_account.get(account_name),
    )
}

/// Resolve the effective Codex error from one already-selected status entry.
/// The local replica uses this form to avoid cloning/indexing every account
/// status on each request; map-backed callers retain the wrapper above.
pub fn codex_cached_error_message_for_status(
    record_last_error: Option<&str>,
    record_last_refresh_at_ms: Option<i64>,
    auth_refresh_enabled: bool,
    auth_json: &str,
    status: Option<&CodexPublicAccountStatus>,
) -> Option<String> {
    let local_auth_error =
        codex_local_auth_error_message(record_last_error, auth_refresh_enabled, auth_json);
    match status {
        Some(status) => {
            if status.usage_error_message.is_some() {
                return status.usage_error_message.clone();
            }
            let local_refresh = record_last_refresh_at_ms.unwrap_or(0);
            let status_checked_at = status.last_usage_checked_at.unwrap_or(0);
            if local_refresh > status_checked_at {
                local_auth_error
            } else {
                codex_disabled_expired_auth_error(auth_refresh_enabled, auth_json)
            }
        },
        None => local_auth_error,
    }
}

fn codex_local_auth_error_message(
    record_last_error: Option<&str>,
    auth_refresh_enabled: bool,
    auth_json: &str,
) -> Option<String> {
    if auth_refresh_enabled {
        return record_last_error.map(str::to_string);
    }
    if codex_access_token_is_still_usable(auth_json) {
        return None;
    }
    record_last_error
        .map(str::to_string)
        .or_else(|| codex_disabled_expired_auth_error(auth_refresh_enabled, auth_json))
}

fn codex_disabled_expired_auth_error(
    auth_refresh_enabled: bool,
    auth_json: &str,
) -> Option<String> {
    if auth_refresh_enabled || codex_access_token_is_still_usable(auth_json) {
        return None;
    }
    Some("codex auth refresh disabled and current access token expired".to_string())
}

fn codex_access_token_is_still_usable(auth_json: &str) -> bool {
    let Some(expires_at_ms) = core_store::codex_auth_access_token_expires_at_ms(auth_json) else {
        return true;
    };
    expires_at_ms > now_ms()
}

pub fn minimal_codex_auth_json_for_access_token(access_token: Option<&str>) -> String {
    match access_token {
        Some(token) if !token.trim().is_empty() => {
            serde_json::json!({ "access_token": token }).to_string()
        },
        _ => "{}".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use llm_access_core::{
        provider::RouteStrategy,
        store::{
            CodexRateLimitBucket, CodexRateLimitWindow, ProviderCodexRoute, KEY_STATUS_ACTIVE,
        },
    };

    use super::*;

    fn route(account_name: &str) -> ProviderCodexRoute {
        ProviderCodexRoute {
            rpm_identity: account_name.to_string(),
            account_name: account_name.to_string(),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            auth_json: String::new(),
            map_gpt53_codex_to_spark: false,
            auth_refresh_enabled: true,
            default_environment: None,
            session_capacity: Default::default(),
            moderation_enabled: true,
            codex_fast_enabled: true,
            codex_fast_mode: core_store::CodexFastMode::Passthrough,
            codex_strict_session_rejection_enabled: false,
            codex_image_generation_enabled: true,
            codex_image_direct_generation_enabled: false,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            account_request_max_concurrency: None,
            account_request_rpm_limit: llm_access_core::store::DEFAULT_CODEX_ACCOUNT_RPM_LIMIT,
            account_request_min_start_interval_ms: None,
            account_codex_fast_enabled: false,
            account_codex_image_generation_enabled: true,
            account_codex_image_generation_max_concurrency: 1,
            cached_error_message: None,
            proxy: None,
        }
    }

    fn account_status(name: &str, remaining: Option<f64>) -> CodexPublicAccountStatus {
        CodexPublicAccountStatus {
            name: name.to_string(),
            status: KEY_STATUS_ACTIVE.to_string(),
            plan_type: Some("plus".to_string()),
            primary_remaining_percent: remaining,
            secondary_remaining_percent: None,
            rate_limit_reset_credits_available: None,
            last_usage_checked_at: Some(100),
            last_usage_success_at: Some(100),
            usage_error_message: None,
        }
    }

    fn bucket(account_name: &str, limit_id: &str, remaining: f64) -> CodexRateLimitBucket {
        CodexRateLimitBucket {
            limit_id: limit_id.to_string(),
            limit_name: None,
            normal_model_slug: None,
            allowed: None,
            display_name: limit_id.to_string(),
            is_primary: false,
            plan_type: Some("plus".to_string()),
            primary: Some(CodexRateLimitWindow {
                used_percent: 100.0 - remaining,
                remaining_percent: remaining,
                window_duration_mins: Some(300),
                resets_at: Some(200),
            }),
            secondary: None,
            credits: None,
            account_name: Some(account_name.to_string()),
        }
    }

    fn status(
        accounts: Vec<CodexPublicAccountStatus>,
        buckets: Vec<CodexRateLimitBucket>,
    ) -> CodexRateLimitStatus {
        CodexRateLimitStatus {
            status: KEY_STATUS_ACTIVE.to_string(),
            refresh_interval_seconds: 300,
            last_checked_at: Some(100),
            last_success_at: Some(100),
            source_url: String::new(),
            error_message: None,
            accounts,
            buckets,
        }
    }

    fn account_names(routes: &[ProviderCodexRoute]) -> Vec<&str> {
        routes
            .iter()
            .map(|route| route.account_name.as_str())
            .collect()
    }

    #[test]
    fn matching_limit_orders_available_before_unknown_before_exhausted() {
        let mut routes = vec![route("exhausted"), route("unknown"), route("available")];
        let status = status(
            vec![
                account_status("available", Some(1.0)),
                account_status("unknown", Some(99.0)),
                account_status("exhausted", Some(99.0)),
            ],
            vec![
                bucket("available", "model-special", 25.0),
                bucket("exhausted", "model_special", 0.0),
            ],
        );

        sort_codex_routes_by_cached_quota(
            &mut routes,
            Some(&status),
            &RuntimeConfigRecord::default(),
            &BTreeMap::new(),
            Some("MODEL-SPECIAL"),
        );

        assert_eq!(account_names(&routes), vec!["available", "unknown", "exhausted"]);
    }

    #[test]
    fn missing_limit_preserves_generic_account_quota_order() {
        let mut routes = vec![route("exhausted"), route("unknown"), route("available")];
        let status = status(
            vec![account_status("available", Some(25.0)), account_status("exhausted", Some(0.0))],
            Vec::new(),
        );

        sort_codex_routes_by_cached_quota(
            &mut routes,
            Some(&status),
            &RuntimeConfigRecord::default(),
            &BTreeMap::new(),
            None,
        );

        assert_eq!(account_names(&routes), vec!["available", "unknown", "exhausted"]);
    }
}
