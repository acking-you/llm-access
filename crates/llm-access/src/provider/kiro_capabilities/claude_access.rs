//! Per-account evidence for the private Kiro inventory. A merged registry,
//! another account's permissions or an individual runtime denial cannot
//! establish the absence of the Claude family.

mod credits;
pub(crate) mod handover;
pub(crate) mod rotation;
use std::{
    collections::{BTreeMap, HashSet},
    time::{Duration, Instant},
};

pub(crate) use credits::credit_overview;
use futures_util::{stream, StreamExt};
use llm_access_core::{
    rpm_limiter::RpmLoadSnapshot,
    store::{
        kiro_review::is_claude, AdminKiroAccount, AdminLatestAccountUsage, KiroCatalogObservation,
        KiroCatalogOrigin, KiroClaudeAbsence, KiroClaudeDenial, KiroClaudeHistories,
        KiroClaudeUpdate, ProviderKiroRoute, ProviderRouteStore,
    },
};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::{
    catalog_entry, catalog_key_for, consent_granted, control_plane_isolated, discovery_lease,
    fetch_model_catalog, CatalogState, ListAvailableModelsResponse, CATALOG_SLOTS,
    EMPTY_CATALOG_TTL, MODEL_CATALOG_CACHE, MODEL_COOLDOWN,
};
use crate::provider::{
    errors::proxy_cooldown_key_for_route, kiro_dispatch::kiro_rpm_scope, kiro_suspension,
    upstream_protocol, ProviderState, RpmLimiter,
};

pub(crate) const BATCH: usize = 12;
// Reserve at least one of the four discovery slots for on-path reviews even
// when several operators launch a scan at the same time.
const PARALLEL: usize = 3;
static MANUAL_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(PARALLEL);
const TIMEOUT: Duration = Duration::from_secs(7);

pub(crate) fn identity_digest(identity: &str) -> String {
    format!("{:x}", Sha256::digest(identity.as_bytes()))
}

async fn record(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    update: KiroClaudeUpdate,
) {
    let digest = identity_digest(&route.routing_identity);
    let write = store.update_kiro_claude_history(&route.account_name, &digest, update);
    if !matches!(tokio::time::timeout(Duration::from_secs(1), write).await, Ok(Ok(_))) {
        tracing::warn!("failed to persist Kiro catalog evidence");
    }
}

pub(super) async fn observe(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    catalog: &ListAvailableModelsResponse,
    origin: KiroCatalogOrigin,
) {
    if catalog.models.is_empty() {
        return;
    }
    let listing = Listing::from_catalog(catalog);
    record(
        route,
        store,
        KiroClaudeUpdate::Catalog(KiroCatalogObservation {
            at_ms: crate::provider::util::now_millis(),
            observed_via: Some(origin),
            runtime_v1: super::pool_catalog::pack(catalog),
            model_count: listing.count,
            claude: listing.consent,
            scope_digest: Some(identity_digest(&super::catalog_key(route))),
            restricted: catalog.models.iter().filter(|m| !consent_granted(m)).map(|m| m.model_id.clone()).collect(),
            listed: catalog
                .models
                .iter()
                .map(|model| model.model_id.clone())
                .collect(),
            ..Default::default()
        }),
    )
    .await;
}

pub(in crate::provider) async fn observe_rejection(
    route: &ProviderKiroRoute,
    store: &dyn ProviderRouteStore,
    model: &str,
) {
    let at_ms = crate::provider::util::now_millis();
    if model != crate::provider::kiro_decision::MODEL {
        record(route, store, KiroClaudeUpdate::ModelRejected {
            scope_digest: identity_digest(&super::catalog_key(route)),
            model: model.to_owned(),
            at_ms,
        })
        .await;
    }
    if is_claude(model) {
        record(
            route,
            store,
            KiroClaudeUpdate::Denial(KiroClaudeDenial {
                at_ms,
                model: model.to_owned(),
            }),
        )
        .await;
    }
}

/// Original Claude IDs and consent flags, prior to runtime rejection.
#[derive(Default)]
pub(super) struct Listing {
    count: usize,
    pub(super) consent: BTreeMap<String, bool>,
}

impl Listing {
    pub(super) fn from_catalog(catalog: &ListAvailableModelsResponse) -> Self {
        let mut consent = BTreeMap::new();
        for model in &catalog.models {
            if is_claude(&model.model_id)
                || model.model_name.as_deref().is_some_and(is_claude)
                || model.model_provider.as_deref().is_some_and(is_claude)
            {
                let granted = consent_granted(model);
                // Repeated pages must not override a consent requirement.
                consent
                    .entry(model.model_id.clone())
                    .and_modify(|old| *old &= granted)
                    .or_insert(granted);
            }
        }
        Self {
            count: catalog.models.len(),
            consent,
        }
    }

    pub(super) fn has_claude(&self) -> bool {
        !self.consent.is_empty()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Condition {
    Available,
    Consent,
    Cooldown,
}

#[derive(Serialize)]
struct Model {
    id: String,
    condition: Condition,
}

#[derive(Serialize)]
struct Catalog {
    age_ms: u64,
    model_count: usize,
    claude: Vec<Model>,
}

fn describe(state: &CatalogState, now: Instant) -> Option<Catalog> {
    let (at, _) = state.snapshot.as_ref()?;
    let claude = state
        .listing
        .consent
        .iter()
        .map(|(id, granted)| {
            let condition = if !granted {
                Condition::Consent
            } else if state.availability(id, now) == Some(false) {
                Condition::Cooldown
            } else {
                Condition::Available
            };
            Model {
                id: id.clone(),
                condition,
            }
        })
        .collect();
    Some(Catalog {
        age_ms: millis(now.saturating_duration_since(*at)),
        model_count: state.listing.count,
        claude,
    })
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

fn identity(account: &AdminKiroAccount) -> &str {
    account
        .balance
        .as_ref()
        .and_then(|b| b.user_id.as_deref())
        .or(account.upstream_user_id.as_deref())
        .unwrap_or(&account.name)
}

fn account_key(account: &AdminKiroAccount) -> String {
    let region = account
        .api_region
        .as_deref()
        .or(account.region.as_deref())
        .unwrap_or("us-east-1");
    catalog_key_for(identity(account), region, account.profile_arn.as_deref())
}

fn account_catalog(account: &AdminKiroAccount) -> Option<Catalog> {
    let key = account_key(account);
    // Reading a page does not allocate cache entries or hydrate credentials.
    let entry = MODEL_CATALOG_CACHE.lock().ok()?.get(&key)?.clone();
    let state = entry.state.lock().ok()?;
    describe(&state, Instant::now())
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Skip {
    Disabled,
    UnknownBalance,
    Depleted,
    Unhealthy,
}

fn skip(disabled: bool, remaining: Option<f64>, status: Option<&str>) -> Option<Skip> {
    if disabled {
        return Some(Skip::Disabled);
    }
    if status == Some("quota_exhausted") {
        return Some(Skip::Depleted);
    }
    let Some(credits) = remaining.filter(|n| n.is_finite()) else {
        return Some(Skip::UnknownBalance);
    };
    if credits <= 0.0 {
        return Some(Skip::Depleted);
    }
    (status != Some("ready")).then_some(Skip::Unhealthy)
}

/// Explicit allowlist. Do not serialize the full admin account, proxy, raw
/// errors, identity, contact details or auth metadata into the dashboard.
#[derive(Serialize)]
pub(crate) struct Row {
    name: String,
    auth_method: String,
    provider: Option<String>,
    enabled: bool,
    issue_kind: Option<&'static str>,
    issue_at_ms: Option<i64>,
    cache_status: &'static str,
    last_checked_at: Option<i64>,
    last_success_at: Option<i64>,
    remaining: Option<f64>,
    credit_floor: f64,
    skip_reason: Option<Skip>,
    catalog: Option<Catalog>,
    first_claude_absence: Option<KiroClaudeAbsence>,
    next_catalog_check_at_ms: Option<i64>,
    last_claude_denial: Option<KiroClaudeDenial>,
    in_flight: usize,
    concurrency_limit: u64,
    sessions: llm_access_kiro::scheduler::SessionLoad,
    rpm: RpmLoadSnapshot,
    rpm_limit: u64,
    account_cooldown_ms: u64,
    refusal_hold: Option<llm_access_kiro::scheduler::refusals::Hold>,
    proxy_cooldown_ms: u64,
    pacing_ms: u64,
    last_metered: Option<AdminLatestAccountUsage>,
    last_request: Option<upstream_protocol::Recent>,
}

fn evidence_for(
    account: &AdminKiroAccount,
    observations: &mut KiroClaudeHistories,
) -> (llm_access_core::store::KiroClaudeHistory, Option<Catalog>) {
    let mut evidence = observations
        .remove(&(account.name.clone(), identity_digest(identity(account))))
        .unwrap_or_default();
    if evidence
        .latest
        .as_ref()
        .and_then(|row| row.scope_digest.as_ref())
        .is_some_and(|scope| *scope != identity_digest(&account_key(account)))
    {
        evidence.latest = None;
    }
    let live = account_catalog(account);
    let catalog = match (live, evidence.latest.take()) {
        (Some(live), _) if live.model_count > 0 => Some(live),
        (_, Some(snapshot)) => Some(Catalog {
            age_ms: crate::provider::util::now_millis()
                .saturating_sub(snapshot.at_ms)
                .max(0) as u64,
            model_count: snapshot.model_count,
            claude: snapshot
                .claude
                .into_iter()
                .map(|(id, granted)| Model {
                    id,
                    condition: if granted { Condition::Available } else { Condition::Consent },
                })
                .collect(),
        }),
        (live, None) => live,
    };
    (evidence, catalog)
}

pub(crate) fn rows(
    provider: &ProviderState,
    accounts: Vec<AdminKiroAccount>,
    mut history: BTreeMap<String, AdminLatestAccountUsage>,
    mut observations: KiroClaudeHistories,
    rotation: &rotation::Status,
) -> Vec<Row> {
    let scheduler = &provider.kiro_request_scheduler;
    let loads = scheduler.load_snapshots(accounts.iter().map(identity));
    let now = Instant::now();
    let rpm = provider.rpm_limiter.load_snapshots(
        "kiro:",
        accounts
            .iter()
            .map(|a| (identity(a), a.kiro_channel_rpm_limit)),
        now,
    );
    let proxies = scheduler.proxy_cooldown_snapshot();
    accounts
        .into_iter()
        .zip(loads)
        .zip(rpm)
        .map(|((account, (in_flight, started)), rpm)| {
            let remaining = account.balance.as_ref().map(|b| b.remaining);
            let issue_kind =
                match (account.disabled_reason.as_deref(), account.issue_kind.as_deref()) {
                    (Some("TEMPORARILY_SUSPENDED"), _) if account.disabled => Some("suspended"),
                    (Some("invalid_refresh_token"), _) if account.disabled => Some("reauth"),
                    (_, Some("auth_401")) => Some("auth_401"),
                    (_, Some("disabled")) => Some("disabled"),
                    (_, Some(_)) => Some("error"),
                    _ => None,
                };
            let cache_status = match account.cache.status.as_str() {
                "ready" => "ready",
                "disabled" => "disabled",
                "loading" => "loading",
                "quota_exhausted" => "quota_exhausted",
                "degraded" => "degraded",
                "error" => "error",
                _ => "unknown",
            };
            let (evidence, catalog) = evidence_for(&account, &mut observations);
            Row {
                sessions: scheduler.session_load(identity(&account)),
                next_catalog_check_at_ms: rotation.estimate(&account.name),
                first_claude_absence: evidence.first,
                last_claude_denial: evidence.denial,
                last_request: upstream_protocol::latest(&account.name),
                last_metered: history.remove(&account.name),
                refusal_hold: scheduler.refusals.account(identity(&account)),
                account_cooldown_ms: scheduler
                    .cooldown_for_account(identity(&account))
                    .map_or(0, |c| millis(c.remaining)),
                proxy_cooldown_ms: account
                    .effective_proxy_url
                    .as_ref()
                    .and_then(|url| proxies.get(&format!("url:{url}")))
                    .map_or(0, |c| millis(c.remaining)),
                pacing_ms: started.map_or(0, |at| {
                    account
                        .kiro_channel_min_start_interval_ms
                        .saturating_sub(millis(now.saturating_duration_since(at)))
                }),
                in_flight,
                concurrency_limit: account.kiro_channel_max_concurrency.max(1),
                rpm,
                rpm_limit: account.kiro_channel_rpm_limit,
                enabled: !account.disabled,
                issue_kind,
                issue_at_ms: account.issue_at_ms,
                cache_status,
                last_checked_at: account.cache.last_checked_at,
                last_success_at: account.cache.last_success_at,
                catalog,
                skip_reason: skip(account.disabled, remaining, Some(&account.cache.status)),
                name: account.name,
                auth_method: account.auth_method,
                provider: account.provider,
                credit_floor: account.minimum_remaining_credits_before_block,
                remaining,
            }
        })
        .collect()
}

pub(crate) const TTL_SECONDS: u64 = MODEL_COOLDOWN.as_secs();
pub(crate) const EMPTY_SECONDS: u64 = EMPTY_CATALOG_TTL.as_secs();

/// Account for every physical management request, including retries and
/// pagination, without charging a cache hit or running a generation.
pub(super) struct CatalogBudget<'a> {
    limiter: &'a RpmLimiter,
    scope: String,
    limit: u64,
}

#[derive(Debug)]
pub(super) struct Limited;
impl std::fmt::Display for Limited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Kiro catalog rate limit")
    }
}
impl std::error::Error for Limited {}

impl<'a> CatalogBudget<'a> {
    pub(super) fn new(route: &ProviderKiroRoute, limiter: &'a RpmLimiter) -> Self {
        Self {
            limiter,
            scope: kiro_rpm_scope(&route.routing_identity),
            limit: route.account_request_rpm_limit,
        }
    }
    pub(super) fn start(&self) -> anyhow::Result<()> {
        self.limiter
            .try_reserve(&self.scope, self.limit, Instant::now())
            .map_err(|_| Limited)?
            .commit();
        Ok(())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Refreshed,
    Cached,
    Skipped,
    Busy,
    Cooldown,
    Rpm,
    Unavailable,
    Failed,
    Suspended,
    Timeout,
}

#[derive(Serialize)]
pub(crate) struct Check {
    name: String,
    outcome: Outcome,
    catalog: Option<Catalog>,
}

pub(crate) async fn refresh(
    provider: &ProviderState,
    enabled: &HashSet<String>,
    names: Vec<String>,
    force: bool,
) -> Vec<Check> {
    let force_after = force.then(Instant::now);
    let results: Vec<_> = stream::iter(names)
        .map(|name| async move {
            let result = if enabled.contains(&name) {
                tokio::time::timeout(TIMEOUT, refresh_one(provider, &name, None, force_after))
                    .await
                    .unwrap_or(Err(Outcome::Timeout))
            } else {
                Err(Outcome::Skipped)
            };
            let (outcome, catalog) = match result {
                Ok((outcome, catalog)) => (outcome, Some(catalog)),
                Err(outcome) => (outcome, None),
            };
            (Instant::now(), Check {
                name,
                outcome,
                catalog,
            })
        })
        .buffer_unordered(PARALLEL)
        .collect()
        .await;
    let now = Instant::now();
    results
        .into_iter()
        .map(|(at, mut result)| {
            if let Some(catalog) = result.catalog.as_mut() {
                catalog.age_ms = catalog
                    .age_ms
                    .saturating_add(millis(now.saturating_duration_since(at)));
            }
            result
        })
        .collect()
}

async fn refresh_one(
    provider: &ProviderState,
    name: &str,
    night: Option<i64>,
    force_after: Option<Instant>,
) -> Result<(Outcome, Catalog), Outcome> {
    if control_plane_isolated() {
        return Err(Outcome::Unavailable);
    }
    let _manual = MANUAL_SLOTS.try_acquire().map_err(|_| Outcome::Busy)?;
    let _slot = CATALOG_SLOTS.try_acquire().map_err(|_| Outcome::Busy)?;
    let store = provider.route_store();
    let route = store
        .resolve_kiro_account_route(name)
        .await
        .ok()
        .flatten()
        .filter(|r| r.account_name == name)
        .ok_or(Outcome::Unavailable)?;
    check_route(provider, &route, night, force_after).await
}

async fn check_route(
    provider: &ProviderState,
    route: &ProviderKiroRoute,
    night: Option<i64>,
    force_after: Option<Instant>,
) -> Result<(Outcome, Catalog), Outcome> {
    let remaining = route
        .cached_remaining_credits
        .or_else(|| route.cached_balance.as_ref().map(|b| b.remaining));
    if skip(false, remaining, route.cached_status.as_deref()).is_some()
        || !route.has_review_credit()
        || !crate::provider::route_selection::credit_available(
            route,
            &provider.kiro_request_scheduler,
        )
    {
        return Err(Outcome::Skipped);
    }
    let entry = catalog_entry(route);
    let _refresh = entry.refresh.lock().await;
    {
        let state = entry.state.lock().map_err(|_| Outcome::Failed)?;
        if let Some((at, _)) = &state.snapshot {
            let ttl = if state.listing.count == 0 { EMPTY_CATALOG_TTL } else { MODEL_COOLDOWN };
            // A manual refresh ignores an old snapshot, but reuses a lookup
            // that finished while this request waited on the same identity.
            if at.elapsed() < ttl && force_after.is_none_or(|start| *at >= start) {
                return Ok((
                    Outcome::Cached,
                    describe(&state, Instant::now()).ok_or(Outcome::Failed)?,
                ));
            }
        }
    }
    let scheduler = &provider.kiro_request_scheduler;
    if night.is_some() && !rotation::quiet(provider) {
        return Err(Outcome::Busy);
    }
    if scheduler
        .cooldown_for_account(&route.routing_identity)
        .is_some()
        || proxy_cooldown_key_for_route(route)
            .is_some_and(|key| scheduler.proxy_cooldown_snapshot().contains_key(&key))
    {
        return Err(Outcome::Cooldown);
    }
    if night.is_some()
        && scheduler
            .load_snapshots(std::iter::once(route.routing_identity.as_str()))
            .first()
            .is_some_and(|(in_flight, _)| *in_flight > 0)
    {
        return Err(Outcome::Busy);
    }
    let _lease = discovery_lease(scheduler, route).ok_or(Outcome::Busy)?;
    let budget = CatalogBudget::new(route, &provider.rpm_limiter);
    let load = budget
        .limiter
        .snapshot(&budget.scope, budget.limit, Instant::now());
    if load.retry_after_ms > 0
        || (night.is_some() && budget.limit > 1 && load.observed >= budget.limit - 1)
    {
        return Err(Outcome::Rpm);
    }
    if let Some(midnight) = night {
        let claimed = provider
            .route_store
            .update_kiro_claude_history(
                &route.account_name,
                &identity_digest(&route.routing_identity),
                KiroClaudeUpdate::ClaimNight(midnight),
            )
            .await
            .map_err(|_| Outcome::Failed)?;
        if !claimed {
            return Err(Outcome::Skipped);
        }
    }
    let origin =
        if night.is_some() { KiroCatalogOrigin::Nightly } else { KiroCatalogOrigin::Manual };
    let catalog = fetch_model_catalog(route, provider.route_store.as_ref(), &budget, origin)
        .await
        .map_err(catalog_failure)?;
    let now = Instant::now();
    let mut state = entry.state.lock().map_err(|_| Outcome::Failed)?;
    state.publish(now, &catalog);
    Ok((Outcome::Refreshed, describe(&state, now).ok_or(Outcome::Failed)?))
}

fn catalog_failure(err: anyhow::Error) -> Outcome {
    if err.is::<Limited>() {
        Outcome::Rpm
    } else if err.is::<kiro_suspension::Outcome>() {
        Outcome::Suspended
    } else {
        Outcome::Failed
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn claude_access_cannot_exceed_shared_rpm_on_catalog_retry() {
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let app = axum::Router::new().fallback(move || {
            observed.fetch_add(1, Ordering::Relaxed);
            async { axum::http::StatusCode::TOO_MANY_REQUESTS }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let url = format!("http://{}/List-Available-Models", listener.local_addr().expect("local"));
        let peer = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        let limiter = RpmLimiter::default();
        let budget = CatalogBudget {
            limiter: &limiter,
            scope: kiro_rpm_scope("dashboard-retry"),
            limit: 2,
        };
        limiter
            .try_reserve(&budget.scope, 2, Instant::now())
            .expect("model request")
            .commit();
        let error = super::super::send_list_available_models(
            &reqwest::Client::builder()
                .no_proxy()
                .build()
                .expect("client"),
            &url,
            &[],
            "fixture",
            &llm_access_kiro::auth_file::KiroAuthRecord {
                machine_id: Some("b".repeat(64)),
                ..Default::default()
            },
            Some(&budget),
        )
        .await
        .expect_err("retry should not start");
        peer.abort();
        assert!(error.is::<Limited>());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(limiter.snapshot(&budget.scope, 2, Instant::now()).observed, 2);
    }

    #[test]
    fn claude_access_does_not_confuse_consent_cooldown_or_no_evidence_with_absence() {
        let mut state = CatalogState::default();
        let now = Instant::now();
        assert!(describe(&state, now).is_none());
        state.publish(now, &ListAvailableModelsResponse::default());
        assert_eq!(describe(&state, now).expect("empty").model_count, 0);
        let catalog = serde_json::from_value(json!({"models":[
            {"modelId":"claude-a"},
            {"modelId":"claude-b", "consentStatus":"REQUIRED"},
            {"modelId":"claude-b", "consentStatus":"ACCEPTED"},
            {"modelId":"other", "modelProvider":"Anthropic"},
            {"modelId":"glm-5"}
        ]}))
        .expect("catalog");
        state.publish(now, &catalog);
        state.reject("claude-a", now);
        let view = json!(describe(&state, now));
        assert_eq!(view["model_count"], 5);
        assert_eq!(
            view["claude"],
            json!([
                {"id":"claude-a","condition":"cooldown"},
                {"id":"claude-b","condition":"consent"},
                {"id":"other","condition":"available"}
            ])
        );
        assert_eq!(json!(describe(&state, now + MODEL_COOLDOWN))["age_ms"], 180_000);
    }
}
