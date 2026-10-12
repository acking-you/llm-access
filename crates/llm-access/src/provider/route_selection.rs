//! Route selection with account permits + the `DefaultProviderDispatcher`.
//!
//! # Request scheduling pipeline
//!
//! Candidate *loading* (Valkey + Postgres) and in-process *selection*
//! (permits / leases) are separate clocks. Usage `kiro_route_resolve` /
//! `codex_route_resolve` cover loading. `routing_wait_ms` is only selection
//! wait. Stampede waiters never rebuild the full set; they SQL-filter at
//! most ten currently schedulable accounts and set `route_fallback`.
//!
//! ```text
//! HTTP request
//!   │
//!   ├─ 1. Authenticate key
//!   │     Valkey auth lookup → Postgres on miss
//!   │
//!   ├─ 2. Resolve candidates          [ProviderRouteStore]
//!   │     generation = GET {prefix}:gen:dispatch:{provider}
//!   │     │
//!   │     ├─ snapshot (per key)
//!   │     │    GET Valkey snapshot if generation matches
//!   │     │    miss → in-process singleflight rebuild (leader pipeline SET)
//!   │     │    waiter timeout/fail → SQL ≤ 10 schedulable accounts
//!   │     │
//!   │     ├─ account views (per selected name)
//!   │     │    MGET generation-matched views
//!   │     │    miss ≥ 16 → fill-all rebuild for this generation
//!   │     │    miss < 16 → fill only the missing names
//!   │     │    waiter timeout/fail/incomplete → SQL ≤ 10
//!   │     │
//!   │     └─ filter + sort → Vec<Provider*Route>
//!   │        Kiro:  active, not disabled, remaining > block floor, not 401
//!   │        Codex: active, usable token, not 401; then quota-rank
//!   │
//!   ├─ 3. Select one route            [this module]
//!   │     skip failed / terminal-auth / account-or-limit cooldown
//!   │     try_acquire concurrency + min-start / RPM
//!   │     all busy → wait and retry     (routing_wait_ms)
//!   │     all cooling down → 429
//!   │
//!   └─ 4. Hydrate auth JSON and dispatch upstream
//! ```

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::{
    body::Body,
    http::{header, Request, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_codex::{GPT53_CODEX_MODEL_ID, GPT53_CODEX_SPARK_MODEL_ID};
use llm_access_core::{
    provider::ProviderType,
    store::{
        is_terminal_codex_auth_error, AuthenticatedKey, ProviderCodexRoute, ProviderKiroRoute,
        ProviderRouteStore,
    },
};
use llm_access_kiro::scheduler::{KiroRequestLease, KiroRequestScheduler};

use super::{
    codex_dispatch::dispatch_codex_proxy,
    errors::{
        codex_all_routes_cooling_down_response, codex_all_routes_overloaded_response,
        proxy_cooldown_key_for_route,
    },
    kiro_error::{kiro_json_error, AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE},
    limiter::wait_for_limit,
    request_fallback::dispatch_kiro_proxy,
    util::now_millis,
    ActiveCooldown, CodexAccountCooldowns, DefaultProviderDispatcher, LimitPermit, LimitRejection,
    ProviderDispatchDeps, ProviderDispatcher, RequestLimiter,
};
use crate::kiro_latency::KiroLatencyRanker;

fn kiro_all_accounts_cooling_down_response(shortest_wait: Option<Duration>) -> Response {
    let retry_after = shortest_wait
        .map(|wait| wait.as_secs().max(1).to_string())
        .unwrap_or_else(|| "1".to_string());
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::RETRY_AFTER, retry_after)
        .body(Body::from(super::errors::anthropic_json_error_body(
            "rate_limit_error",
            AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE,
        )))
        .unwrap_or_else(|_| {
            kiro_json_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE,
            )
        })
}

fn shortest_wait(current: Option<Duration>, next: Duration) -> Option<Duration> {
    Some(current.map_or(next, |current| current.min(next)))
}

#[derive(Clone, Debug, Default)]
pub(super) struct CodexRouteSelectionDiagnostics {
    pub reasons: BTreeSet<&'static str>,
    pub account_cooldown_count: u64,
    pub model_limit_cooldown_count: u64,
    pub model_overload_cooldown_count: u64,
    pub account_concurrency_count: u64,
    pub account_rpm_count: u64,
    pub account_pacing_count: u64,
    pub shortest_cooldown_ms: Option<u64>,
}

impl CodexRouteSelectionDiagnostics {
    /// Counts describe observed blockers, not disjoint sets of accounts. A
    /// route may have several cooldowns, and a waiting selector may inspect
    /// it again.
    pub fn blocker_counts(&self) -> BTreeMap<&'static str, u64> {
        [
            ("account_cooldown", self.account_cooldown_count),
            ("model_limit_cooldown", self.model_limit_cooldown_count),
            ("model_overload_cooldown", self.model_overload_cooldown_count),
            ("account_concurrency", self.account_concurrency_count),
            ("account_rpm", self.account_rpm_count),
            ("account_pacing", self.account_pacing_count),
        ]
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .collect()
    }

    pub fn unavailable_message(&self) -> String {
        let reasons: Vec<_> = self
            .blocker_counts()
            .into_iter()
            .map(|(reason, count)| {
                let label = match reason {
                    "account_cooldown" => "account cooldown",
                    "model_limit_cooldown" => "model quota cooldown",
                    "model_overload_cooldown" => "model overload cooldown",
                    "account_concurrency" => "account concurrency limit",
                    "account_rpm" => "account RPM limit",
                    "account_pacing" => "account start interval",
                    _ => reason,
                };
                format!("{label}: {count}")
            })
            .collect();
        let message = "No compatible Codex route is currently available";
        if reasons.is_empty() {
            message.into()
        } else {
            format!("{message}; observed blockers: {}", reasons.join(", "))
        }
    }

    pub fn rejection_snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "source": "local_route_selection",
            "blocker_counts": self.blocker_counts(),
            "earliest_retry_after_ms": self.shortest_cooldown_ms,
        })
    }
}

pub(super) struct CodexRouteSelectionContext<'a> {
    pub endpoint: &'a str,
    pub limit_ids_by_account: &'a HashMap<String, String>,
    pub requested_model: Option<&'a str>,
}

pub(super) fn effective_codex_model_for_route<'a>(
    route: &ProviderCodexRoute,
    requested_model: Option<&'a str>,
) -> Option<&'a str> {
    match requested_model {
        Some(GPT53_CODEX_MODEL_ID) if route.map_gpt53_codex_to_spark => {
            Some(GPT53_CODEX_SPARK_MODEL_ID)
        },
        model => model,
    }
}

pub(super) fn codex_model_overload_for_route<'a>(
    cooldowns: &CodexAccountCooldowns,
    route: &ProviderCodexRoute,
    requested_model: Option<&'a str>,
) -> Option<(&'a str, ActiveCooldown)> {
    effective_codex_model_for_route(route, requested_model).and_then(|model| {
        cooldowns
            .cooldown_for_model_overload(&route.account_name, model)
            .map(|cooldown| (model, cooldown))
    })
}

fn codex_selection_failure(
    mut response: Response,
    diagnostics: &CodexRouteSelectionDiagnostics,
) -> Response {
    response.extensions_mut().insert(diagnostics.clone());
    response
}

/// Pick one Codex candidate and hold its account permit.
///
/// Candidates are already loaded. This loop is the `routing_wait_ms` clock.
pub async fn select_codex_route_with_account_permit(
    limiter: &Arc<RequestLimiter>,
    codex_account_cooldowns: &Arc<CodexAccountCooldowns>,
    routes: &[ProviderCodexRoute],
    failed_accounts: &HashSet<String>,
    preferred_account_name: Option<&str>,
    session_counts: Option<&HashMap<String, usize>>,
    context: CodexRouteSelectionContext<'_>,
) -> Result<(ProviderCodexRoute, LimitPermit, CodexRouteSelectionDiagnostics), Response> {
    let mut diagnostics = CodexRouteSelectionDiagnostics::default();
    if routes.is_empty() {
        return Err(codex_selection_failure(
            (StatusCode::SERVICE_UNAVAILABLE, "codex route is not configured").into_response(),
            &diagnostics,
        ));
    }
    loop {
        let mut saw_limit = false;
        let mut saw_account_cooldown = false;
        let mut saw_limit_cooldown = false;
        let mut saw_model_overload_cooldown = false;
        let mut saw_terminal_auth_error = false;
        let mut shortest_rejection: Option<LimitRejection> = None;
        let mut shortest_cooldown: Option<Duration> = None;
        if let Some(preferred_route) = preferred_account_name.and_then(|account_name| {
            routes.iter().find(|route| {
                route.account_name == account_name && !failed_accounts.contains(&route.account_name)
            })
        }) {
            let has_terminal_auth_error = preferred_route
                .cached_error_message
                .as_deref()
                .is_some_and(is_terminal_codex_auth_error);
            let has_cooldown = codex_account_cooldowns
                .cooldown_for_account(&preferred_route.account_name)
                .is_some();
            let has_limit_cooldown = context
                .limit_ids_by_account
                .get(&preferred_route.account_name)
                .and_then(|limit_id| {
                    codex_account_cooldowns
                        .cooldown_for_limit(&preferred_route.account_name, limit_id)
                })
                .is_some();
            let has_model_overload_cooldown = codex_model_overload_for_route(
                codex_account_cooldowns.as_ref(),
                preferred_route,
                context.requested_model,
            )
            .is_some();
            if !has_terminal_auth_error
                && !has_cooldown
                && !has_limit_cooldown
                && !has_model_overload_cooldown
            {
                if let Ok(permit) = limiter.try_acquire(
                    format!(
                        "account:{}:{}",
                        ProviderType::Codex.as_storage_str(),
                        preferred_route.account_name
                    ),
                    preferred_route.account_request_max_concurrency,
                    preferred_route.account_request_min_start_interval_ms,
                ) {
                    return Ok((preferred_route.clone(), permit, diagnostics));
                }
            }
        }
        let mut ordered_routes = routes.iter().enumerate().collect::<Vec<_>>();
        if let Some(session_counts) = session_counts {
            ordered_routes.sort_by(|(left_index, left), (right_index, right)| {
                session_counts
                    .get(&left.account_name)
                    .copied()
                    .unwrap_or_default()
                    .cmp(
                        &session_counts
                            .get(&right.account_name)
                            .copied()
                            .unwrap_or_default(),
                    )
                    .then_with(|| left_index.cmp(right_index))
            });
        }
        for (_, route) in ordered_routes {
            if failed_accounts.contains(&route.account_name) {
                continue;
            }
            if let Some(error) = route
                .cached_error_message
                .as_deref()
                .filter(|message| is_terminal_codex_auth_error(message))
            {
                saw_terminal_auth_error = true;
                tracing::warn!(
                    account = %route.account_name,
                    error,
                    "skipping codex account with terminal auth error"
                );
                continue;
            }
            if let Some(cooldown) =
                codex_account_cooldowns.cooldown_for_account(&route.account_name)
            {
                saw_account_cooldown = true;
                diagnostics.reasons.insert("account_cooldown");
                diagnostics.account_cooldown_count =
                    diagnostics.account_cooldown_count.saturating_add(1);
                shortest_cooldown = shortest_wait(shortest_cooldown, cooldown.remaining);
                diagnostics.shortest_cooldown_ms = Some(
                    diagnostics
                        .shortest_cooldown_ms
                        .unwrap_or(u64::MAX)
                        .min(cooldown.remaining.as_millis().min(u128::from(u64::MAX)) as u64),
                );
                tracing::debug!(
                    account = %route.account_name,
                    cooldown_remaining_ms = cooldown.remaining.as_millis() as u64,
                    "skipping codex account on temporary request-path cooldown"
                );
                continue;
            }
            if let Some((limit_id, cooldown)) = context
                .limit_ids_by_account
                .get(&route.account_name)
                .and_then(|limit_id| {
                    codex_account_cooldowns
                        .cooldown_for_limit(&route.account_name, limit_id)
                        .map(|cooldown| (limit_id, cooldown))
                })
            {
                saw_limit_cooldown = true;
                diagnostics.reasons.insert("model_limit_cooldown");
                diagnostics.model_limit_cooldown_count =
                    diagnostics.model_limit_cooldown_count.saturating_add(1);
                shortest_cooldown = shortest_wait(shortest_cooldown, cooldown.remaining);
                diagnostics.shortest_cooldown_ms = Some(
                    diagnostics
                        .shortest_cooldown_ms
                        .unwrap_or(u64::MAX)
                        .min(cooldown.remaining.as_millis().min(u128::from(u64::MAX)) as u64),
                );
                tracing::debug!(
                    account = %route.account_name,
                    limit_id,
                    cooldown_remaining_ms = cooldown.remaining.as_millis() as u64,
                    "skipping codex account/model limit on temporary quota cooldown"
                );
                continue;
            }
            if let Some((model, cooldown)) = codex_model_overload_for_route(
                codex_account_cooldowns.as_ref(),
                route,
                context.requested_model,
            ) {
                saw_model_overload_cooldown = true;
                diagnostics.reasons.insert("model_overload_cooldown");
                diagnostics.model_overload_cooldown_count =
                    diagnostics.model_overload_cooldown_count.saturating_add(1);
                shortest_cooldown = shortest_wait(shortest_cooldown, cooldown.remaining);
                diagnostics.shortest_cooldown_ms = Some(
                    diagnostics
                        .shortest_cooldown_ms
                        .unwrap_or(u64::MAX)
                        .min(cooldown.remaining.as_millis().min(u128::from(u64::MAX)) as u64),
                );
                tracing::debug!(
                    account = %route.account_name,
                    model,
                    cooldown_remaining_ms = cooldown.remaining.as_millis() as u64,
                    "skipping temporarily overloaded Codex account/model route"
                );
                continue;
            }
            match limiter.try_acquire(
                format!("account:{}:{}", ProviderType::Codex.as_storage_str(), route.account_name),
                route.account_request_max_concurrency,
                route.account_request_min_start_interval_ms,
            ) {
                Ok(permit) => return Ok((route.clone(), permit, diagnostics)),
                Err(rejection) => {
                    saw_limit = true;
                    diagnostics.reasons.insert("account_concurrency");
                    diagnostics.account_concurrency_count =
                        diagnostics.account_concurrency_count.saturating_add(1);
                    if shortest_rejection
                        .as_ref()
                        .and_then(|current| current.wait)
                        .map(|current| rejection.wait.unwrap_or(current) < current)
                        .unwrap_or(true)
                    {
                        shortest_rejection = Some(rejection);
                    }
                },
            }
        }
        if !failed_accounts.is_empty()
            && routes
                .iter()
                .all(|route| failed_accounts.contains(&route.account_name))
        {
            return Err(codex_selection_failure(
                (StatusCode::BAD_GATEWAY, "all eligible codex accounts failed for this request")
                    .into_response(),
                &diagnostics,
            ));
        }
        if saw_limit {
            wait_for_limit(shortest_rejection.as_ref()).await;
            continue;
        }
        if saw_model_overload_cooldown {
            return Err(codex_selection_failure(
                codex_all_routes_overloaded_response(
                    context.endpoint,
                    shortest_cooldown.unwrap_or_else(|| Duration::from_secs(1)),
                    &diagnostics.unavailable_message(),
                ),
                &diagnostics,
            ));
        }
        if saw_account_cooldown || saw_limit_cooldown {
            return Err(codex_selection_failure(
                codex_all_routes_cooling_down_response(
                    context.endpoint,
                    shortest_cooldown.unwrap_or_else(|| Duration::from_secs(1)),
                    &diagnostics.unavailable_message(),
                ),
                &diagnostics,
            ));
        }
        if saw_terminal_auth_error {
            return Err(codex_selection_failure(
                (StatusCode::BAD_GATEWAY, "all eligible codex accounts failed for this request")
                    .into_response(),
                &diagnostics,
            ));
        }
        return Err(codex_selection_failure(
            (StatusCode::SERVICE_UNAVAILABLE, "no usable codex account is configured")
                .into_response(),
            &diagnostics,
        ));
    }
}

/// Reacquire the exact route selected for a one-shot same-account retry.
///
/// This deliberately waits through account concurrency and minimum-start
/// limits instead of falling through to another account. The retry decision
/// was made before any cooldown was recorded, so routing cooldowns are not
/// consulted again until this exact retry has completed.
pub async fn select_codex_same_account_retry_with_permit(
    limiter: &Arc<RequestLimiter>,
    routes: &[ProviderCodexRoute],
    account_name: &str,
    rpm_identity: &str,
) -> Result<(ProviderCodexRoute, LimitPermit, CodexRouteSelectionDiagnostics), Response> {
    let Some(route) = routes
        .iter()
        .find(|route| route.account_name == account_name && route.rpm_identity == rpm_identity)
    else {
        return Err(
            (StatusCode::BAD_GATEWAY, "codex retry route is no longer configured").into_response()
        );
    };
    let mut diagnostics = CodexRouteSelectionDiagnostics::default();
    loop {
        match limiter.try_acquire(
            format!("account:{}:{}", ProviderType::Codex.as_storage_str(), route.account_name),
            route.account_request_max_concurrency,
            route.account_request_min_start_interval_ms,
        ) {
            Ok(permit) => return Ok((route.clone(), permit, diagnostics)),
            Err(rejection) => {
                diagnostics.reasons.insert("account_concurrency");
                diagnostics.account_concurrency_count =
                    diagnostics.account_concurrency_count.saturating_add(1);
                wait_for_limit(Some(&rejection)).await;
            },
        }
    }
}

/// Cold-account selection is independent of account-pool classification.
#[derive(Default)]
pub(super) struct KiroSelectionPolicy<'a> {
    pub low_load: bool,
    pub rpm: Option<&'a super::RpmLimiter>,
    pub session_counts: Option<&'a HashMap<String, usize>>,
}

/// Pick one Kiro candidate and hold its scheduler lease.
///
/// Candidates are already loaded. This loop is the `routing_wait_ms` clock.
pub async fn select_kiro_route_with_account_permit(
    scheduler: &Arc<KiroRequestScheduler>,
    routes: &[ProviderKiroRoute],
    failed_accounts: &HashSet<String>,
    latency_ranker: &KiroLatencyRanker,
    preferred_account_name: Option<&str>,
    model_preferred_account_names: Option<&HashSet<String>>,
    policy: KiroSelectionPolicy<'_>,
) -> Result<(ProviderKiroRoute, KiroRequestLease), Response> {
    if routes.is_empty() {
        return Err(kiro_json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "kiro route is not configured",
        ));
    }
    let model_preference_active =
        model_preferred_account_names.is_some_and(|account_names| !account_names.is_empty());
    let queued_at = Instant::now();
    loop {
        let mut saw_local_limit = false;
        let mut shortest_local_wait: Option<Duration> = None;
        let mut saw_upstream_cooldown = false;
        let mut shortest_upstream_wait: Option<Duration> = None;
        let mut saw_candidate = false;
        let selected = scheduler.with_selection(|| {
            let proxy_cooldowns = scheduler.proxy_cooldown_snapshot();
            if let Some(preferred_route) = preferred_account_name
                .filter(|name| {
                    !model_preference_active
                        || model_preferred_account_names.is_some_and(|names| names.contains(*name))
                })
                .and_then(|account_name| {
                    routes.iter().find(|route| {
                        route.account_name == account_name
                            && !failed_accounts.contains(&route.account_name)
                    })
                })
                .filter(|route| {
                    proxy_cooldown_key_for_route(route)
                        .is_none_or(|key| !proxy_cooldowns.contains_key(&key))
                        && policy.rpm.is_none_or(|rpm| {
                            rpm.snapshot(
                                &format!("kiro:{}", route.routing_identity),
                                route.account_request_rpm_limit,
                                Instant::now(),
                            )
                            .retry_after_ms
                                == 0
                        })
                })
            {
                saw_candidate = true;
                if let Some(cooldown) =
                    scheduler.cooldown_for_account(&preferred_route.routing_identity)
                {
                    saw_upstream_cooldown = true;
                    shortest_upstream_wait =
                        shortest_wait(shortest_upstream_wait, cooldown.remaining);
                } else if let Ok(permit) = scheduler.try_acquire(
                    &preferred_route.routing_identity,
                    preferred_route
                        .account_request_max_concurrency
                        .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY),
                    preferred_route
                        .account_request_min_start_interval_ms
                        .unwrap_or(
                            llm_access_core::store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS,
                        ),
                    queued_at,
                ) {
                    return Some((preferred_route.clone(), permit));
                }
            }
            for route in selection_ordered_kiro_routes_with_model_preference(
                routes,
                scheduler,
                latency_ranker,
                now_millis(),
                model_preferred_account_names,
                &policy,
            ) {
                if failed_accounts.contains(&route.account_name) {
                    continue;
                }
                saw_candidate = true;
                if let Some(cooldown) = scheduler.cooldown_for_account(&route.routing_identity) {
                    saw_upstream_cooldown = true;
                    shortest_upstream_wait =
                        shortest_wait(shortest_upstream_wait, cooldown.remaining);
                    continue;
                }
                if let Some(rpm) = policy.rpm {
                    let snapshot = rpm.snapshot(
                        &format!("kiro:{}", route.routing_identity),
                        route.account_request_rpm_limit,
                        Instant::now(),
                    );
                    if snapshot.retry_after_ms > 0 {
                        // A full rolling window is a cooldown, not a held
                        // concurrency slot. If the whole pool is full, return
                        // 429 + Retry-After so the caller can use its fallback.
                        saw_upstream_cooldown = true;
                        shortest_upstream_wait = shortest_wait(
                            shortest_upstream_wait,
                            Duration::from_millis(snapshot.retry_after_ms),
                        );
                        continue;
                    }
                }
                match scheduler.try_acquire(
                    &route.routing_identity,
                    route
                        .account_request_max_concurrency
                        .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY),
                    route.account_request_min_start_interval_ms.unwrap_or(
                        llm_access_core::store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS,
                    ),
                    queued_at,
                ) {
                    Ok(permit) => return Some((route.clone(), permit)),
                    Err(rejection) => {
                        saw_local_limit = true;
                        if let Some(wait) = rejection.wait {
                            shortest_local_wait = shortest_wait(shortest_local_wait, wait);
                        }
                    },
                }
            }
            None
        });
        if let Some(selected) = selected {
            return Ok(selected);
        }
        if !failed_accounts.is_empty()
            && routes
                .iter()
                .all(|route| failed_accounts.contains(&route.account_name))
        {
            return Err(kiro_json_error(
                StatusCode::BAD_GATEWAY,
                "api_error",
                "all eligible kiro accounts failed for this request",
            ));
        }
        if saw_local_limit {
            let wait = match (shortest_local_wait, shortest_upstream_wait) {
                (Some(local), Some(upstream)) => Some(local.min(upstream)),
                (Some(local), None) => Some(local),
                (None, Some(upstream)) if saw_upstream_cooldown => Some(upstream),
                (None, _) => None,
            };
            scheduler.wait_for_available(wait).await;
            continue;
        }
        if saw_candidate && saw_upstream_cooldown {
            return Err(kiro_all_accounts_cooling_down_response(shortest_upstream_wait));
        }
        return Err(kiro_json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "no usable kiro account is configured",
        ));
    }
}

/// Load auth JSON for a selected Codex route. Candidate resolve leaves
/// `auth_json` empty so the hot path does not pull every account secret.
pub async fn hydrate_codex_route_for_dispatch(
    route: ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
) -> Result<ProviderCodexRoute, Response> {
    if !route.auth_json.is_empty() {
        return Ok(route);
    }
    let account_name = route.account_name.clone();
    let loaded = route_store
        .resolve_codex_account_route(&account_name)
        .await
        .map_err(|_| {
            (StatusCode::INTERNAL_SERVER_ERROR, "codex route resolution failed").into_response()
        })?;
    let Some(loaded) = loaded else {
        return Err((
            StatusCode::BAD_GATEWAY,
            "all eligible codex accounts failed for this request",
        )
            .into_response());
    };
    let mut route = route;
    route.auth_json = loaded.auth_json;
    route.installation_id = loaded.installation_id;
    route.map_gpt53_codex_to_spark = loaded.map_gpt53_codex_to_spark;
    route.auth_refresh_enabled = loaded.auth_refresh_enabled;
    route.account_request_max_concurrency = loaded.account_request_max_concurrency;
    route.account_request_min_start_interval_ms = loaded.account_request_min_start_interval_ms;
    route.account_codex_image_generation_enabled = loaded.account_codex_image_generation_enabled;
    route.account_codex_image_generation_max_concurrency =
        loaded.account_codex_image_generation_max_concurrency;
    route.cached_error_message = loaded.cached_error_message;
    route.proxy = loaded.proxy;
    Ok(route)
}

/// Load auth JSON for a selected Kiro route. Candidate resolve leaves
/// `auth_json` empty so the hot path does not pull every account secret.
pub async fn hydrate_kiro_route_for_dispatch(
    mut route: ProviderKiroRoute,
    route_store: &dyn ProviderRouteStore,
) -> Result<ProviderKiroRoute, Response> {
    if !route.auth_json.is_empty() {
        resolve_kiro_route_region(&mut route);
        return Ok(route);
    }
    let account_name = route.account_name.clone();
    let loaded = route_store
        .resolve_kiro_account_route(&account_name)
        .await
        .map_err(|_| {
            kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "kiro route resolution failed",
            )
        })?;
    let Some(loaded) = loaded else {
        return Err(kiro_json_error(
            StatusCode::BAD_GATEWAY,
            "api_error",
            "all eligible kiro accounts failed for this request",
        ));
    };
    let mut route = route;
    route.auth_json = loaded.auth_json;
    if route.profile_arn.is_none() {
        route.profile_arn = loaded.profile_arn;
    }
    if route.api_region.trim().is_empty() {
        route.api_region = loaded.api_region;
    }
    route.account_request_max_concurrency = loaded.account_request_max_concurrency;
    route.account_request_min_start_interval_ms = loaded.account_request_min_start_interval_ms;
    route.proxy = loaded.proxy;
    resolve_kiro_route_region(&mut route);
    Ok(route)
}
fn resolve_kiro_route_region(route: &mut ProviderKiroRoute) {
    if let Ok(mut auth) =
        serde_json::from_str::<llm_access_kiro::auth_file::KiroAuthRecord>(&route.auth_json)
    {
        if auth.profile_arn.is_none() {
            auth.profile_arn.clone_from(&route.profile_arn);
        }
        if auth.api_region.is_some() || auth.profile_region().is_some() || auth.region.is_some() {
            route.api_region = auth.effective_api_region().to_string();
        }
    }
}

/// Order candidate routes for one authenticated Kiro key.
///
/// All routes in `routes` must come from the same key route config, so their
/// preferred pool strategy is expected to be identical.
///
/// Ordering contract, highest precedence first:
/// 1. proxy health: candidates whose proxy is in cooldown sort last (global, so
///    a throttled preferred-pool route never shadows a healthy fallback);
/// 2. exact model-group preference, when configured for the request model;
/// 3. known usable credit before a stale/zero cached balance (the latter is a
///    bounded fallback candidate used after quota snapshots filter a pool);
/// 4. when enabled: lowest in-flight, occupied RPM, then oldest use;
/// 5. fewest bound affinity sessions (global; only active when `session_counts`
///    is supplied for new-session balancing, inert otherwise);
/// 6. pool rank: the key's preferred pool first, then the remaining pools in
///    `KIRO_POOL_STRATEGIES` order;
/// 7. pool-specific tiebreakers — `balanced`: latency band, last-started,
///    remaining credits desc; `credit_first`: remaining credits desc, latency
///    band, last-started;
/// 8. account name, as the deterministic final tiebreaker.
#[cfg(test)]
pub fn selection_ordered_kiro_routes<'a>(
    routes: &'a [ProviderKiroRoute],
    scheduler: &KiroRequestScheduler,
    latency_ranker: &KiroLatencyRanker,
    now_ms: i64,
    session_counts: Option<&HashMap<String, usize>>,
) -> Vec<&'a ProviderKiroRoute> {
    selection_ordered_kiro_routes_with_model_preference(
        routes,
        scheduler,
        latency_ranker,
        now_ms,
        None,
        &KiroSelectionPolicy {
            session_counts,
            ..Default::default()
        },
    )
}

fn selection_ordered_kiro_routes_with_model_preference<'a>(
    routes: &'a [ProviderKiroRoute],
    scheduler: &KiroRequestScheduler,
    latency_ranker: &KiroLatencyRanker,
    now_ms: i64,
    model_preferred_account_names: Option<&HashSet<String>>,
    policy: &KiroSelectionPolicy<'_>,
) -> Vec<&'a ProviderKiroRoute> {
    if routes.len() <= 1 {
        return routes.iter().collect();
    }

    #[derive(Clone, Copy)]
    struct Candidate<'a> {
        route: &'a ProviderKiroRoute,
        pool_strategy: &'static str,
        proxy_in_cooldown: bool,
        model_preferred: bool,
        session_count: Option<usize>,
        credit_available: bool,
        last_started_at: Option<Instant>,
        latency_band: Option<i64>,
        remaining_sort: f64,
        load: Option<(usize, u64)>,
    }

    #[derive(Clone, Copy)]
    enum CandidateSortKey {
        RemainingDesc,
        LatencyBand,
        LastStarted,
    }

    fn route_pool_strategy(route: &ProviderKiroRoute) -> &'static str {
        llm_access_core::store::normalize_kiro_pool_strategy(&route.pool_strategy)
            .unwrap_or(llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED)
    }

    fn route_preferred_pool_strategy(route: &ProviderKiroRoute) -> &'static str {
        llm_access_core::store::normalize_kiro_pool_strategy(&route.preferred_pool_strategy)
            .unwrap_or(llm_access_core::store::KIRO_POOL_STRATEGY_BALANCED)
    }

    fn compare_proxy_cooldown(left: bool, right: bool) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (false, true) => Some(std::cmp::Ordering::Less),
            (true, false) => Some(std::cmp::Ordering::Greater),
            _ => None,
        }
    }

    fn compare_session_count(
        left: Option<usize>,
        right: Option<usize>,
    ) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (Some(left_count), Some(right_count)) => {
                let ordering = left_count.cmp(&right_count);
                (ordering != std::cmp::Ordering::Equal).then_some(ordering)
            },
            _ => None,
        }
    }

    fn compare_model_preferred(left: bool, right: bool) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (true, false) => Some(std::cmp::Ordering::Less),
            (false, true) => Some(std::cmp::Ordering::Greater),
            _ => None,
        }
    }

    fn compare_credit_available(left: bool, right: bool) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (true, false) => Some(std::cmp::Ordering::Less),
            (false, true) => Some(std::cmp::Ordering::Greater),
            _ => None,
        }
    }

    fn compare_latency_band(left: Option<i64>, right: Option<i64>) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (Some(left_band), Some(right_band)) => {
                let ordering = left_band.cmp(&right_band);
                (ordering != std::cmp::Ordering::Equal).then_some(ordering)
            },
            (Some(_), None) => Some(std::cmp::Ordering::Less),
            (None, Some(_)) => Some(std::cmp::Ordering::Greater),
            (None, None) => None,
        }
    }

    fn compare_last_started(
        left: Option<Instant>,
        right: Option<Instant>,
    ) -> Option<std::cmp::Ordering> {
        match (left, right) {
            (None, Some(_)) => Some(std::cmp::Ordering::Less),
            (Some(_), None) => Some(std::cmp::Ordering::Greater),
            (Some(left_started), Some(right_started)) => {
                let ordering = left_started.cmp(&right_started);
                (ordering != std::cmp::Ordering::Equal).then_some(ordering)
            },
            (None, None) => None,
        }
    }

    fn compare_remaining_desc(left: f64, right: f64) -> Option<std::cmp::Ordering> {
        let ordering = right.total_cmp(&left);
        (ordering != std::cmp::Ordering::Equal).then_some(ordering)
    }

    fn pool_rank(pool_strategy: &str, preferred_pool_strategy: &str) -> usize {
        if pool_strategy == preferred_pool_strategy {
            return 0;
        }
        llm_access_core::store::KIRO_POOL_STRATEGIES
            .iter()
            .position(|strategy| *strategy == pool_strategy)
            .map(|index| index + 1)
            .unwrap_or(llm_access_core::store::KIRO_POOL_STRATEGIES.len() + 1)
    }

    fn compare_pool_rank(
        left: &Candidate<'_>,
        right: &Candidate<'_>,
        preferred_pool_strategy: &str,
    ) -> Option<Ordering> {
        let ordering = pool_rank(left.pool_strategy, preferred_pool_strategy)
            .cmp(&pool_rank(right.pool_strategy, preferred_pool_strategy));
        (ordering != Ordering::Equal).then_some(ordering)
    }

    fn pool_sort_keys(pool_strategy: &str) -> &'static [CandidateSortKey] {
        const BALANCED_KEYS: [CandidateSortKey; 3] = [
            CandidateSortKey::LatencyBand,
            CandidateSortKey::LastStarted,
            CandidateSortKey::RemainingDesc,
        ];
        const CREDIT_FIRST_KEYS: [CandidateSortKey; 3] = [
            CandidateSortKey::RemainingDesc,
            CandidateSortKey::LatencyBand,
            CandidateSortKey::LastStarted,
        ];
        match pool_strategy {
            llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST => &CREDIT_FIRST_KEYS,
            _ => &BALANCED_KEYS,
        }
    }

    fn compare_by_key(
        left: &Candidate<'_>,
        right: &Candidate<'_>,
        key: CandidateSortKey,
    ) -> Option<Ordering> {
        match key {
            CandidateSortKey::RemainingDesc => {
                compare_remaining_desc(left.remaining_sort, right.remaining_sort)
            },
            CandidateSortKey::LatencyBand => {
                compare_latency_band(left.latency_band, right.latency_band)
            },
            CandidateSortKey::LastStarted => {
                compare_last_started(left.last_started_at, right.last_started_at)
            },
        }
    }

    fn compare_pool_tiebreakers(left: &Candidate<'_>, right: &Candidate<'_>) -> Option<Ordering> {
        for key in pool_sort_keys(left.pool_strategy) {
            if let Some(ordering) = compare_by_key(left, right, *key) {
                return Some(ordering);
            }
        }
        None
    }

    fn compare_candidate_order(
        left: &Candidate<'_>,
        right: &Candidate<'_>,
        preferred_pool_strategy: &str,
    ) -> Ordering {
        // New-session spread stays global: pool preference only applies after
        // proxy cooldown, model preference, and active session count have been
        // considered.
        compare_proxy_cooldown(left.proxy_in_cooldown, right.proxy_in_cooldown)
            .or_else(|| compare_model_preferred(left.model_preferred, right.model_preferred))
            .or_else(|| compare_credit_available(left.credit_available, right.credit_available))
            .or_else(|| match (left.load, right.load) {
                (Some(left_load), Some(right_load)) => {
                    let order = left_load
                        .cmp(&right_load)
                        .then_with(|| left.last_started_at.cmp(&right.last_started_at));
                    (order != Ordering::Equal).then_some(order)
                },
                _ => None,
            })
            .or_else(|| compare_session_count(left.session_count, right.session_count))
            .or_else(|| compare_pool_rank(left, right, preferred_pool_strategy))
            .or_else(|| compare_pool_tiebreakers(left, right))
            .unwrap_or_else(|| left.route.account_name.cmp(&right.route.account_name))
    }

    let scheduler_load =
        scheduler.load_snapshots(routes.iter().map(|r| r.routing_identity.as_str()));
    let rpm_load = policy.rpm.filter(|_| policy.low_load).map(|rpm| {
        rpm.load_snapshots(
            "kiro:",
            routes
                .iter()
                .map(|r| (r.routing_identity.as_str(), r.account_request_rpm_limit)),
            Instant::now(),
        )
    });
    let proxy_cooldowns = scheduler.proxy_cooldown_snapshot();
    // Aggregate the affinity session counts (keyed by account name) onto routing
    // identities, so aliases of the same upstream Kiro account share one load
    // figure — matching how the scheduler, cooldowns, last-started, and quota
    // failover all group by `routing_identity`. Without this, sessions bound to
    // one alias would not deter new sessions from another alias of the same
    // upstream account. O(routes), keys borrow from `routes` (zero-alloc).
    let identity_session_counts: Option<HashMap<&str, usize>> =
        policy.session_counts.map(|counts| {
            routes
                .iter()
                .fold(HashMap::new(), |mut by_identity, route| {
                    let count = counts.get(&route.account_name).copied().unwrap_or(0);
                    *by_identity
                        .entry(route.routing_identity.as_str())
                        .or_insert(0) += count;
                    by_identity
                })
        });
    // Best known balance inside the credit_first pool. Routes without a
    // balance snapshot in that pool substitute this value so a fresh or
    // just-refreshed account ties with the best candidate instead of being
    // starved behind nearly-exhausted accounts with known balances.
    let credit_first_known_max = routes
        .iter()
        .filter(|route| {
            route_pool_strategy(route) == llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST
        })
        .filter_map(|route| {
            route
                .cached_remaining_credits
                .filter(|value| value.is_finite())
        })
        .fold(None, |max: Option<f64>, remaining| {
            Some(max.map_or(remaining, |current| current.max(remaining)))
        });
    let preferred_pool_strategy = route_preferred_pool_strategy(&routes[0]);
    debug_assert!(
        routes
            .iter()
            .all(|route| route_preferred_pool_strategy(route) == preferred_pool_strategy),
        "Kiro route selection expects one preferred_pool_strategy per key"
    );
    let mut sorted = routes
        .iter()
        .enumerate()
        .map(|(index, route)| {
            let proxy_key = proxy_cooldown_key_for_route(route);
            let pool_strategy = route_pool_strategy(route);
            // Unknown balances: credit_first ties with the pool's best known
            // balance (anti-starvation, see above); balanced keeps the legacy
            // -1.0 so routes without a snapshot stay last on this tiebreaker.
            let remaining_sort = route
                .cached_remaining_credits
                .filter(|value| value.is_finite())
                .unwrap_or_else(|| {
                    if pool_strategy == llm_access_core::store::KIRO_POOL_STRATEGY_CREDIT_FIRST {
                        credit_first_known_max.unwrap_or(0.0)
                    } else {
                        -1.0
                    }
                });
            Candidate {
                route,
                pool_strategy,
                proxy_in_cooldown: proxy_key
                    .as_deref()
                    .is_some_and(|key| proxy_cooldowns.contains_key(key)),
                model_preferred: model_preferred_account_names
                    .is_some_and(|account_names| account_names.contains(&route.account_name)),
                session_count: identity_session_counts.as_ref().map(|counts| {
                    counts
                        .get(route.routing_identity.as_str())
                        .copied()
                        .unwrap_or(0)
                }),
                credit_available: route.cached_remaining_credits.is_none_or(|remaining| {
                    !remaining.is_finite()
                        || remaining > route.minimum_remaining_credits_before_block
                }),
                last_started_at: scheduler_load[index].1,
                load: rpm_load.as_ref().map(|loads| {
                    (scheduler_load[index].0, loads[index].started + loads[index].pending)
                }),
                latency_band: latency_ranker.route_score_band(route, now_ms),
                remaining_sort,
            }
        })
        .collect::<Vec<_>>();
    // Account names provide a total tiebreaker; unstable sort needs no scratch
    // buffer.
    sorted.sort_unstable_by(|left, right| {
        compare_candidate_order(left, right, preferred_pool_strategy)
    });
    sorted
        .into_iter()
        .map(|candidate| candidate.route)
        .collect()
}
#[async_trait]
impl ProviderDispatcher for DefaultProviderDispatcher {
    async fn dispatch(
        &self,
        key: AuthenticatedKey,
        request: Request<Body>,
        deps: ProviderDispatchDeps,
    ) -> Response {
        if ProviderType::from_storage_str(&key.provider_type) == Some(ProviderType::Codex) {
            return dispatch_codex_proxy(key, request, deps).await;
        }
        if ProviderType::from_storage_str(&key.provider_type) == Some(ProviderType::Kiro) {
            return dispatch_kiro_proxy(key, request, deps).await;
        }
        (StatusCode::NOT_IMPLEMENTED, "provider dispatch is not wired").into_response()
    }
}
