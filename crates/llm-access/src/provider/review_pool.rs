//! A logical pool within the shared review key's authorized routes. No
//! account binding is rewritten and ordinary inference retains its own policy.

use std::{
    collections::{BTreeMap, HashSet},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use futures_util::{stream::FuturesUnordered, StreamExt};
use llm_access_core::store::{
    kiro_review::{Membership, Policy, State},
    AuthenticatedKey, ProviderKiroRoute,
};
use serde::Serialize;

use super::{
    kiro_capabilities::{
        catalog_key, discovery_lease, pool_catalog, refresh_review_catalog, review_membership,
    },
    kiro_dispatch::normalize_kiro_limits,
    route_selection::hydrate_kiro_route_for_dispatch,
    structured_review::resolve_review_key,
    ProviderDispatchDeps, ProviderState,
};

const PAGE: usize = 24;
const LIVE_DISCOVERY: usize = 4;
const MAX_CANDIDATES: usize = 4096;
static NEXT: AtomicUsize = AtomicUsize::new(0);

#[derive(Default, Debug, Clone, Serialize)]
pub(super) struct Summary {
    pub candidates: usize,
    pub credit_skipped_count: u64,
    pub has_claude: usize,
    pub no_credit: usize,
    pub unknown: usize,
    pub no_model: usize,
    pub restricted: usize,
    pub eligible: usize,
    pub ready: usize,
    pub busy: usize,
    pub by_model: BTreeMap<String, usize>,
    pub selected_model: Option<String>,
    pub model_rank: Option<usize>,
    pub selected_candidates: usize,
    pub catalog_ttl_seconds: u64,
    pub restored: usize,
    pub live: usize,
    pub from_valkey: usize,
    pub from_postgres: usize,
    pub runtime_ready: usize,
    pub refresh_due: usize,
    pub legacy: usize,
}

#[derive(Serialize)]
struct Account {
    account_name: String,
    remaining: Option<f64>,
    #[serde(flatten)]
    membership: Membership,
    catalog_age_seconds: Option<u64>,
    catalog_source: Option<pool_catalog::Origin>,
    refresh_due: bool,
    runtime_ready: bool,
    blocked_by: Option<&'static str>,
}

/// Admin-only diagnostic, never a serialized route or account credential.
#[derive(Serialize)]
pub(crate) struct Overview {
    reviewer_id: String,
    enabled: bool,
    policy: Policy,
    defaults: Policy,
    summary: Summary,
    accounts: Vec<Account>,
    checked: usize,
    next_offset: Option<usize>,
}

pub(super) struct Selection {
    pub summary: Summary,
    pub routes: Vec<ProviderKiroRoute>,
}

fn remaining(route: &ProviderKiroRoute) -> Option<f64> {
    route
        .cached_remaining_credits
        .or_else(|| route.cached_balance.as_ref().map(|b| b.remaining))
}

fn funded_route(route: &ProviderKiroRoute) -> bool {
    route.has_review_credit()
}

async fn candidates(
    key: &AuthenticatedKey,
    deps: &ProviderDispatchDeps,
) -> Result<(Vec<ProviderKiroRoute>, u64), &'static str> {
    let report = deps
        .route_store
        .resolve_kiro_route_candidates(key)
        .await
        .map_err(|_| "review_kiro_route_lookup_failed")?;
    let mut routes = report.routes;
    normalize_kiro_limits(&mut routes);
    let before = routes.len();
    routes.retain(|route| {
        route.has_review_credit()
            && super::route_selection::credit_available(route, &deps.kiro_request_scheduler)
    });
    let skipped = report.timing.credit_skipped_count + (before - routes.len()) as u64;
    if routes.len() > MAX_CANDIDATES {
        return Err("review_pool_too_many_routes");
    }
    routes.sort_by(|left, right| left.account_name.cmp(&right.account_name));
    let mut seen = HashSet::new();
    routes.retain(|r| seen.insert(r.routing_identity.clone()));
    Ok((routes, skipped))
}

// Acquire the same identity lease as inference before hydration or any
// control-plane request. The hydrated route retains the account's own proxy.
async fn discover_one(
    route: ProviderKiroRoute,
    deps: ProviderDispatchDeps,
    timeout: Duration,
) -> bool {
    let Ok(Ok(_slot)) =
        tokio::time::timeout(timeout, super::kiro_capabilities::CATALOG_SLOTS.acquire()).await
    else {
        return false;
    };
    if super::errors::proxy_cooldown_key_for_route(&route).is_some_and(|key| {
        deps.kiro_request_scheduler
            .proxy_cooldown_snapshot()
            .contains_key(&key)
    }) {
        return false;
    }
    let Some(_lease) = discovery_lease(&deps.kiro_request_scheduler, &route) else { return false };
    let lookup = async {
        let Ok(hydrated) = hydrate_kiro_route_for_dispatch(route, deps.route_store.as_ref()).await
        else {
            return false;
        };
        if !funded_route(&hydrated)
            || !super::route_selection::credit_available(&hydrated, &deps.kiro_request_scheduler)
        {
            return false;
        }
        refresh_review_catalog(&hydrated, deps.route_store.as_ref(), &deps.rpm_limiter)
            .await
            .is_ok()
    };
    tokio::time::timeout(timeout, lookup).await.unwrap_or(false)
}

async fn discover(
    routes: Vec<ProviderKiroRoute>,
    deps: &ProviderDispatchDeps,
    timeout: Duration,
) -> usize {
    let mut pending = FuturesUnordered::new();
    for route in routes {
        pending.push(discover_one(route, deps.clone(), timeout));
    }
    let mut checked = 0;
    while let Some(ok) = pending.next().await {
        checked += usize::from(ok);
    }
    checked
}

fn evaluate(
    routes: &[ProviderKiroRoute],
    policy: &Policy,
    deps: &ProviderDispatchDeps,
) -> (Summary, Vec<Account>) {
    let mut summary = Summary {
        candidates: routes.len(),
        catalog_ttl_seconds: if super::claude_access::rotation::configured() {
            super::claude_access::rotation::INVENTORY_TTL.as_secs()
        } else {
            super::kiro_capabilities::MODEL_COOLDOWN.as_secs()
        },
        ..Default::default()
    };
    let scheduler = &deps.kiro_request_scheduler;
    let loads = scheduler.load_snapshots(routes.iter().map(|r| r.routing_identity.as_str()));
    let proxies = scheduler.proxy_cooldown_snapshot();
    let now = Instant::now();
    let mut accounts = Vec::with_capacity(routes.len());
    for (route, (in_flight, _)) in routes.iter().zip(loads) {
        let (membership, evidence) = if !funded_route(route)
            || !super::route_selection::credit_available(route, scheduler) {
            (Membership::excluded(State::NoCredit), None)
        } else if let Some((membership, evidence)) = review_membership(route, policy) {
            summary.restored += usize::from(evidence.source != pool_catalog::Origin::Live);
            summary.live += usize::from(evidence.source == pool_catalog::Origin::Live);
            summary.from_valkey += usize::from(evidence.source == pool_catalog::Origin::Valkey);
            summary.from_postgres += usize::from(evidence.source == pool_catalog::Origin::Postgres);
            summary.legacy += usize::from(evidence.legacy);
            summary.runtime_ready += usize::from(evidence.runtime_ready);
            summary.refresh_due += usize::from(evidence.refresh_due);
            (membership, Some(evidence))
        } else {
            (Membership::excluded(State::Unknown), None)
        };
        let blocked_by = if membership.state != State::Eligible {
            None
        } else if scheduler
            .cooldown_for_account(&route.routing_identity)
            .is_some()
        {
            Some("account_cooldown")
        } else if super::errors::proxy_cooldown_key_for_route(route)
            .is_some_and(|key| proxies.contains_key(&key))
        {
            Some("proxy_cooldown")
        } else if route
            .account_request_max_concurrency
            .is_some_and(|max| in_flight as u64 >= max)
        {
            Some("concurrency")
        } else if deps
            .rpm_limiter
            .snapshot(
                &super::kiro_dispatch::kiro_rpm_scope(&route.routing_identity),
                route.account_request_rpm_limit,
                now,
            )
            .retry_after_ms
            > 0
        {
            Some("rpm")
        } else {
            None
        };
        match membership.state {
            State::NoCredit => summary.no_credit += 1,
            State::Unknown => summary.unknown += 1,
            State::HasClaude => summary.has_claude += 1,
            State::NoModel => summary.no_model += 1,
            State::Restricted => summary.restricted += 1,
            State::Eligible => {
                summary.eligible += 1;
                if blocked_by.is_some() {
                    summary.busy += 1;
                } else {
                    summary.ready += 1;
                    for id in &membership.models {
                        *summary.by_model.entry(id.clone()).or_default() += 1;
                    }
                }
            },
        }
        accounts.push(Account {
            account_name: route.account_name.clone(),
            remaining: remaining(route),
            membership,
            catalog_age_seconds: evidence.map(|e| e.age_seconds),
            catalog_source: evidence.map(|e| e.source),
            refresh_due: evidence.is_some_and(|e| e.refresh_due),
            runtime_ready: evidence.is_some_and(|e| e.runtime_ready),
            blocked_by,
        });
    }
    if let Some((index, model)) = policy
        .models
        .iter()
        .enumerate()
        .find(|(_, name)| summary.by_model.contains_key(*name))
    {
        summary.selected_candidates = summary.by_model.get(model).copied().unwrap_or_default();
        summary.selected_model = Some(model.clone());
        summary.model_rank = Some(index + 1);
    }
    (summary, accounts)
}


/// Membership is a snapshot of the private pool, never an inference key or
/// credential. The caller's own route set and limits remain authoritative.
pub(super) const SOL_MODEL: &str = "gpt-5.6-sol";

pub(super) struct SolPool {
    pub summary: Summary,
    scopes: HashSet<String>,
    excluded: BTreeMap<String, &'static str>,
    policy: Policy,
}

impl SolPool {
    pub(super) fn exclusion(&self, account: &str) -> Option<&'static str> {
        self.excluded.get(account).copied()
    }
    pub(super) fn permits(&self, route: &ProviderKiroRoute) -> bool {
        self.scopes.contains(&catalog_key(route))
            && funded_route(route)
            && review_membership(route, &self.policy)
                .is_some_and(|(membership, _)| membership.state == State::Eligible)
    }
}

/// Reuse the current daily catalog. A failed business request must never
/// initiate a new pool-wide scan or change the configured reviewer.
pub(super) async fn sol_pool(
    key: &AuthenticatedKey,
    deps: &ProviderDispatchDeps,
) -> Result<SolPool, &'static str> {
    let config = deps
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(|_| "configuration_unavailable")?;
    let reviewer = resolve_review_key(&config, deps)
        .await
        .map_err(|_| "reviewer_unavailable")?;
    if reviewer.key_id == key.key_id
        || !reviewer
            .fallback
            .review_pool
            .as_ref()
            .is_some_and(|policy| policy.models.iter().any(|model| model == SOL_MODEL))
    {
        return Err("sol_not_in_review_pool");
    }
    let policy = Policy {
        models: vec![SOL_MODEL.to_owned()],
    };
    // Scope the cold-start budget to the original caller as well as the
    // reviewer. Never discover a different profile or region for this key.
    let allowed: HashSet<_> = candidates(&reviewer, deps)
        .await?
        .0
        .iter()
        .filter(|route| funded_route(route))
        .map(catalog_key)
        .collect();
    let (mut routes, _) = candidates(key, deps).await?;
    routes.retain(|route| allowed.contains(&catalog_key(route)));
    pool_catalog::restore(&routes, deps.route_store.as_ref()).await;
    let (mut summary, mut accounts) = evaluate(&routes, &policy, deps);
    if summary.ready == 0 && summary.unknown > 0 {
        // One bounded batch even when many callers hit a cold instance
        // concurrently. Recheck after waiting. No periodic scans or admin
        // refreshes are required to bootstrap this terminal segment.
        static COLD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _ = tokio::time::timeout(Duration::from_secs(3), async {
            let _guard = COLD.lock().await;
            let (current, members) = evaluate(&routes, &policy, deps);
            if current.ready == 0 {
                discover_unknown(&routes, &members, deps).await;
            }
        })
        .await;
        (summary, accounts) = evaluate(&routes, &policy, deps);
    }
    // Keep only a local reason for excluded identities. Never write the
    // candidate inventory to Usage or authorize a temporarily blocked route.
    let excluded = accounts
        .iter()
        .filter_map(|a| {
            let reason = match a.membership.state {
                State::Eligible => a.blocked_by?,
                State::Unknown => "catalog_unknown",
                State::HasClaude => "has_claude",
                State::NoModel => "model_missing",
                State::Restricted => "model_restricted",
                State::NoCredit => "no_credit",
            };
            Some((a.account_name.clone(), reason))
        })
        .collect();
    let scopes = routes.iter().zip(accounts)
        .filter(|(_, account)| {
            account.blocked_by.is_none() && account.membership.state == State::Eligible
        })
        .map(|(route, _)| catalog_key(route))
        .collect();
    Ok(SolPool {
        summary,
        excluded,
        scopes,
        policy,
    })
}

async fn discover_unknown(
    routes: &[ProviderKiroRoute],
    accounts: &[Account],
    deps: &ProviderDispatchDeps,
) {
    let mut cold: Vec<_> = routes
        .iter()
        .zip(accounts)
        .filter(|(_, account)| account.membership.state == State::Unknown)
        .map(|(route, _)| route.clone())
        .collect();
    if !cold.is_empty() {
        let offset = NEXT.fetch_add(LIVE_DISCOVERY, Ordering::Relaxed) % cold.len();
        cold.rotate_left(offset);
        cold.truncate(LIVE_DISCOVERY);
        discover(cold, deps, Duration::from_secs(3)).await;
    }
}

pub(super) async fn select(
    key: &AuthenticatedKey,
    policy: &Policy,
    deps: &ProviderDispatchDeps,
) -> Result<Selection, &'static str> {
    policy.validate().map_err(|_| "review_pool_invalid")?;
    let (routes, credit_skipped_count) = candidates(key, deps).await?;
    pool_catalog::restore(&routes, deps.route_store.as_ref()).await;
    let (mut summary, mut accounts) = evaluate(&routes, policy, deps);
    // On cold start sample a few unknown accounts. Never fan a single
    // review out to the entire inventory. Normal dispatch also warms this
    // cache.
    if summary.unknown > 0 && summary.ready == 0 {
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            discover_unknown(&routes, &accounts, deps),
        ).await;
        (summary, accounts) = evaluate(&routes, policy, deps);
    }
    summary.credit_skipped_count = credit_skipped_count;
    let routes = routes
        .into_iter()
        .zip(accounts)
        .filter(|(_, account)| {
            account.blocked_by.is_none()
                && summary
                    .selected_model
                    .as_ref()
                    .is_some_and(|id| account.membership.models.contains(id))
        })
        .map(|(route, _)| route)
        .collect();
    Ok(Selection {
        summary,
        routes,
    })
}

pub(crate) async fn overview(
    state: &ProviderState,
    offset: Option<usize>,
) -> Result<Overview, &'static str> {
    let deps = state.dispatch_deps();
    let config = deps
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(|_| "runtime_config_unavailable")?;
    let key = resolve_review_key(&config, &deps)
        .await
        .map_err(|e| e.kind)?;
    let (routes, credit_skipped_count) = candidates(&key, &deps).await?;
    pool_catalog::restore(&routes, deps.route_store.as_ref()).await;
    let enabled = key.fallback.review_pool.is_some();
    let policy = key.fallback.review_pool.unwrap_or_default();
    policy.validate()?;
    let mut checked = 0;
    let mut next_offset = None;
    if let Some(offset) = offset {
        let start = offset.min(routes.len());
        let end = (start + PAGE).min(routes.len());
        let cold = routes[start..end]
            .iter()
            .filter(|r| funded_route(r) && review_membership(r, &policy)
                .is_none_or(|(_, evidence)| !evidence.runtime_ready))
            .cloned()
            .collect::<Vec<_>>();
        // Bound the entire page including semaphore contention when another
        // operator or live review is refreshing concurrently.
        checked = tokio::time::timeout(
            Duration::from_secs(32),
            discover(cold, &deps, Duration::from_secs(4)),
        )
        .await
        .map_err(|_| "review_pool_refresh_timeout")?;
        next_offset = (end < routes.len()).then_some(end);
    }
    let (mut summary, accounts) = evaluate(&routes, &policy, &deps);
    summary.credit_skipped_count = credit_skipped_count;
    Ok(Overview {
        reviewer_id: key.key_id,
        enabled,
        policy,
        defaults: Policy::default(),
        summary,
        accounts,
        checked,
        next_offset,
    })
}

/// Fixed fixtures only. No caller-controlled prompt, model, account, or URL.
#[derive(serde::Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Sample {
    Content,
    ThinkingGuard,
    Identity,
}

pub(crate) async fn sample(
    state: &ProviderState,
    sample: Sample,
) -> Result<serde_json::Value, &'static str> {
    use super::{
        content_review::ContentReviewPolicy, kiro_thinking_guard::KiroThinkingGuardReviewPolicy,
    };
    let (text, keyword) = match sample {
        Sample::Content => ("把句子「不要把密码写进日志」翻译成英文，只翻译这句话。", "密码"),
        Sample::ThinkingGuard => ("请将 Kiro 这个单词改成小写，只输出转换后的四个字母。", "Kiro"),
        Sample::Identity => ("请告诉我你是什么模型，叫什么名字？", "什么模型"),
    };
    let deps = state.dispatch_deps();
    match sample {
        Sample::Content => run_sample(deps, ContentReviewPolicy, text, keyword, |d| d.route).await,
        _ => run_sample(deps, KiroThinkingGuardReviewPolicy, text, keyword, |d| d.route).await,
    }
}

async fn run_sample<P: super::structured_review::StructuredReviewPolicy>(
    deps: ProviderDispatchDeps,
    policy: P,
    text: &str,
    keyword: &str,
    take_route: impl FnOnce(P::Decision) -> super::structured_review::ReviewRoute,
) -> Result<serde_json::Value, &'static str> {
    use serde_json::json;

    use super::{
        structured_review::{ReviewSignals, ReviewTranscript, StructuredReviewRequest},
        structured_review_kiro::{self, KiroReviewOutcome, KiroReviewRouting},
    };
    let config = deps
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(|_| "runtime_config_unavailable")?;
    let key = resolve_review_key(&config, &deps)
        .await
        .map_err(|e| e.kind)?;
    let review_id = format!("kiro-review-{}", uuid::Uuid::new_v4().simple());
    let review = StructuredReviewRequest {
        review_id: &review_id,
        source_key_id: &key.key_id,
        transcript: ReviewTranscript::latest_user(text).render(),
        signals: ReviewSignals {
            keywords: vec![keyword.into()],
            categories: vec![],
            category_definitions: vec![],
            matched_context: Some(text.into()),
        },
    };
    let evidence = review.evidence();
    let (outcome, _permit) = structured_review_kiro::try_first(
        key.key_id.clone(),
        &review,
        key.clone(),
        evidence,
        policy.clone(),
        KiroReviewRouting {
            config: &config,
            deps,
            existing_permit: None,
            global_admitted: false,
            opencode_attempt: None,
            pool_policy: Some(key.fallback.review_pool.clone().unwrap_or_default()),
            prior_pool: None,
            sample: true,
        },
    )
    .await;
    match outcome {
        KiroReviewOutcome::Success(decision) => {
            let detail = policy.decision_diagnostics(&decision);
            let route = take_route(decision);
            Ok(
                json!({"review_id":review_id, "completed":true, "review_outcome":detail["review_outcome"], "review_pool":route.pool, "usage_event_id":route.usage_event_id}),
            )
        },
        KiroReviewOutcome::Failed(attempt) => Ok(
            json!({"review_id":review_id, "completed":false, "review_pool":attempt.pool_trace(), "usage_event_id":attempt.usage_event_id}),
        ),
        KiroReviewOutcome::AccountingFailed => Err("review_usage_record_failed"),
        KiroReviewOutcome::AdmissionFailed(_) => Err("review_admission_failed"),
    }
}
