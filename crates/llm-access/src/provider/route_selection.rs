//! Route selection with account permits + the `DefaultProviderDispatcher`.
//!
//! # Request scheduling pipeline
//!
//! Candidate *loading* (Valkey + Postgres) and in-process *selection*
//! (permits and leases) are separate clocks. `kiro_route_resolve` measures
//! loading, `routing_wait_ms` measures selection wait. Stampede waiters never
//! rebuild the full set; they SQL-filter at most ten currently schedulable
//! accounts and set `route_fallback`.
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
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    body::Body,
    http::{header, Request, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_core::{
    provider::ProviderType,
    store::{AuthenticatedKey, ProviderKiroRoute, ProviderRouteStore},
};
use llm_access_kiro::scheduler::{KiroRequestLease, KiroRequestScheduler};

use super::{
    errors::proxy_cooldown_key_for_route,
    kiro_error::{kiro_json_error, AWS_BEDROCK_ALL_ACCOUNTS_COOLING_DOWN_MESSAGE},
    request_fallback::dispatch_kiro_proxy,
    util::now_millis,
    DefaultProviderDispatcher, ProviderDispatchDeps,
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


/// Sharing a conversation never waives the account's request limits.
pub(super) struct SessionAdmission<'a> {
    pub root: &'a str,
    pub full: parking_lot::Mutex<HashSet<String>>,
}
impl SessionAdmission<'_> {
    pub fn skipped_full(&self) -> usize {
        self.full.lock().len()
    }
    pub fn mark_full(&self, identity: &str) {
        self.full.lock().insert(identity.to_string());
    }
}

/// Cold-account selection is independent of account-pool classification.
#[derive(Default)]
pub(super) struct KiroSelectionPolicy<'a> {
    pub low_load: bool,
    pub rpm: Option<&'a super::RpmLimiter>,
    pub session_counts: Option<&'a HashMap<String, usize>>,
    pub session: Option<&'a SessionAdmission<'a>>,
}

/// Recheck saved candidates while permits, retries or another key's 402
/// may have overtaken the original snapshot.
pub(super) fn credit_available(
    route: &ProviderKiroRoute,
    scheduler: &KiroRequestScheduler,
) -> bool {
    let confirmed = route
        .cached_cache
        .as_ref()
        .and_then(|cache| cache.last_success_at);
    route.credit_allows_dispatch() && !scheduler.quota_blocked(&route.routing_identity, confirmed)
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
        let changed = scheduler.availability_change();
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
                            && credit_available(route, scheduler)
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
                } else if let Ok(permit) = scheduler.try_acquire_for_session(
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
                    policy.session.map(|s| s.root),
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
                match scheduler.try_acquire_for_session(
                    &route.routing_identity,
                    route
                        .account_request_max_concurrency
                        .unwrap_or(llm_access_core::store::DEFAULT_KIRO_CHANNEL_MAX_CONCURRENCY),
                    route.account_request_min_start_interval_ms.unwrap_or(
                        llm_access_core::store::DEFAULT_KIRO_CHANNEL_MIN_START_INTERVAL_MS,
                    ),
                    queued_at,
                    policy.session.map(|s| s.root),
                ) {
                    Ok(permit) => return Some((route.clone(), permit)),
                    Err(rejection) if rejection.reason == "session_pool_full" => {
                        if let Some(session) = policy.session {
                            session.mark_full(&route.routing_identity);
                        }
                    },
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
        if policy.session.is_some_and(|s| s.skipped_full() > 0) {
            return Err(kiro_json_error(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                "No free Kiro session slot on currently available accounts",
            ));
        }
        if saw_local_limit {
            let wait = match (shortest_local_wait, shortest_upstream_wait) {
                (Some(local), Some(upstream)) => Some(local.min(upstream)),
                (Some(local), None) => Some(local),
                (None, Some(upstream)) if saw_upstream_cooldown => Some(upstream),
                (None, _) => None,
            };
            if let Some(wait) = wait {
                let _ = tokio::time::timeout(wait, changed).await;
            } else {
                changed.await;
            }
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
    // Credential hydration reads the current account, not the key snapshot.
    // An intervening balance refresh or 402 must supersede the queued copy.
    route.cached_remaining_credits = loaded.cached_remaining_credits;
    route.cached_balance = loaded.cached_balance;
    route.cached_status = loaded.cached_status;
    route.cached_cache = loaded.cached_cache;
    route.minimum_remaining_credits_before_block = loaded.minimum_remaining_credits_before_block;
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
/// 3. when enabled: lowest in-flight, occupied RPM, then oldest use;
/// 4. fewest bound affinity sessions (global; only active when `session_counts`
///    is supplied for new-session balancing, inert otherwise);
/// 5. pool rank: the key's preferred pool first, then the remaining pools in
///    `KIRO_POOL_STRATEGIES` order;
/// 6. pool-specific tiebreakers — `balanced`: latency band, last-started,
///    remaining credits desc; `credit_first`: remaining credits desc, latency
///    band, last-started;
/// 7. account name, as the deterministic final tiebreaker.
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
        return routes.iter().filter(|route| credit_available(route, scheduler)).collect();
    }

    #[derive(Clone, Copy)]
    struct Candidate<'a> {
        route: &'a ProviderKiroRoute,
        pool_strategy: &'static str,
        proxy_in_cooldown: bool,
        model_preferred: bool,
        session_count: Option<usize>,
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
        .filter(|(_, route)| credit_available(route, scheduler))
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

impl crate::provider::NativeProviderDispatcher for DefaultProviderDispatcher {
    async fn dispatch(
        &self,
        key: AuthenticatedKey,
        request: Request<Body>,
        deps: ProviderDispatchDeps,
    ) -> Response {
        if ProviderType::from_storage_str(&key.provider_type) == Some(ProviderType::Kiro) {
            return dispatch_kiro_proxy(key, request, deps).await;
        }
        (StatusCode::NOT_IMPLEMENTED, "provider dispatch is not wired").into_response()
    }
}
