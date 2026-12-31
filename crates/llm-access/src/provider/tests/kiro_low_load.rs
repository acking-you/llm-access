use llm_access_core::rpm_limiter::RpmLimiter;
use llm_access_kiro::scheduler::{KiroRequestLease, KiroRequestScheduler};

use super::*;
use crate::provider::route_selection::{
    select_kiro_route_with_account_permit, KiroSelectionPolicy,
};

fn routes() -> Vec<ProviderKiroRoute> {
    ["alpha", "beta", "gamma"]
        .map(|name| {
            let mut route = kiro_route_for_selection(name, name, 50.0, None);
            route.account_request_max_concurrency = Some(100);
            route.account_request_min_start_interval_ms = Some(0);
            route.account_request_rpm_limit = 10;
            route
        })
        .to_vec()
}

async fn select(
    scheduler: &Arc<KiroRequestScheduler>,
    rpm: &RpmLimiter,
    routes: &[ProviderKiroRoute],
    low_load: bool,
) -> (ProviderKiroRoute, KiroRequestLease) {
    select_kiro_route_with_account_permit(
        scheduler,
        routes,
        &HashSet::new(),
        &crate::kiro_latency::KiroLatencyRanker::default(),
        None,
        None,
        KiroSelectionPolicy {
            low_load,
            rpm: Some(rpm),
            session_counts: None,
            session: None,
        },
    )
    .await
    .expect("valid scheduling fixture")
}

#[tokio::test]
async fn low_load_prefers_concurrency_then_rpm_then_oldest_use() {
    let scheduler = KiroRequestScheduler::new();
    let rpm = RpmLimiter::default();
    let routes = routes();
    // An idle account wins over a busy one even with more recent starts.
    let held = scheduler
        .try_acquire("alpha", 100, 0, Instant::now())
        .expect("valid scheduling fixture");
    rpm.try_reserve("kiro:beta", 10, Instant::now())
        .expect("valid scheduling fixture")
        .commit();
    let (selected, permit) = select(&scheduler, &rpm, &routes[..2], true).await;
    assert_eq!(selected.account_name, "beta");
    drop((held, permit));
    // Once both are idle, real RPM precedes the last-use tiebreaker.
    let (selected, permit) = select(&scheduler, &rpm, &routes[..2], true).await;
    assert_eq!(selected.account_name, "alpha");
    drop(permit);
    // Both alpha and gamma have zero RPM; never-used gamma beats alpha.
    let (selected, permit) = select(&scheduler, &rpm, &routes, true).await;
    assert_eq!(selected.account_name, "gamma");
    drop(permit);
    let (selected, _) = select(&scheduler, &rpm, &routes, true).await;
    assert_eq!(selected.account_name, "alpha");
}

#[tokio::test]
async fn low_load_shares_identity_across_aliases_and_overrides_pool_preference() {
    let scheduler = KiroRequestScheduler::new();
    let rpm = RpmLimiter::default();
    let mut routes = routes();
    routes[0].routing_identity = "shared".into();
    routes[1].routing_identity = "shared".into();
    routes[0].pool_strategy = "credit_first".into();
    routes[1].pool_strategy = "credit_first".into();
    for route in &mut routes {
        route.preferred_pool_strategy = "credit_first".into();
    }
    rpm.try_reserve("kiro:shared", 10, Instant::now())
        .expect("valid scheduling fixture")
        .commit();
    let (selected, permit) = select(&scheduler, &rpm, &routes, true).await;
    assert_eq!(selected.account_name, "gamma");
    drop(permit);
    let (selected, _) = select(&scheduler, &rpm, &routes, false).await;
    assert_ne!(selected.account_name, "gamma", "disabled mode retains pool preference");
}

#[tokio::test]
async fn low_load_skips_full_rpm_before_dispatch_and_does_not_count_selection() {
    let scheduler = KiroRequestScheduler::new();
    let rpm = RpmLimiter::default();
    let mut routes = routes();
    routes[0].account_request_rpm_limit = 1;
    rpm.try_reserve("kiro:alpha", 1, Instant::now())
        .expect("valid scheduling fixture")
        .commit();
    let held = scheduler
        .try_acquire("beta", 100, 0, Instant::now())
        .expect("valid scheduling fixture");
    // Alpha would win on concurrency, but has no start capacity.
    let (selected, permit) = select(&scheduler, &rpm, &routes[..2], true).await;
    assert_eq!(selected.account_name, "beta");
    drop((held, permit));
    assert_eq!(rpm.snapshot("kiro:beta", 10, Instant::now()).observed, 0);
    let (selected, _) = select_kiro_route_with_account_permit(
        &scheduler,
        &routes[..2],
        &HashSet::new(),
        &crate::kiro_latency::KiroLatencyRanker::default(),
        Some("alpha"),
        None,
        KiroSelectionPolicy {
            low_load: true,
            rpm: Some(&rpm),
            session_counts: None,
            session: None,
        },
    )
    .await
    .expect("valid scheduling fixture");
    assert_eq!(selected.account_name, "beta", "a preferred account still needs RPM capacity");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn low_load_reserves_fairly_under_simultaneous_cold_sessions() {
    let scheduler = KiroRequestScheduler::new();
    let rpm = RpmLimiter::default();
    let routes = Arc::new(routes());
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..60 {
        let scheduler = scheduler.clone();
        let rpm = rpm.clone();
        let routes = routes.clone();
        tasks.spawn(async move { select(&scheduler, &rpm, &routes, true).await });
    }
    let mut permits = Vec::new();
    let mut counts = HashMap::new();
    while let Some(result) = tasks.join_next().await {
        let (route, permit) = result.expect("valid scheduling fixture");
        *counts.entry(route.account_name).or_insert(0) += 1;
        permits.push(permit);
    }
    assert_eq!(counts.len(), 3);
    assert!(counts.values().all(|count| *count == 20), "{counts:?}");
}

#[tokio::test]
async fn low_load_all_rpm_full_returns_retry_after_without_waiting_for_concurrency() {
    let scheduler = KiroRequestScheduler::new();
    let rpm = RpmLimiter::default();
    let mut routes = routes();
    for route in &mut routes {
        route.account_request_rpm_limit = 1;
        rpm.try_reserve(&format!("kiro:{}", route.routing_identity), 1, Instant::now())
            .expect("valid scheduling fixture")
            .commit();
    }
    let response = tokio::time::timeout(
        Duration::from_millis(100),
        select_kiro_route_with_account_permit(
            &scheduler,
            &routes,
            &HashSet::new(),
            &crate::kiro_latency::KiroLatencyRanker::default(),
            None,
            None,
            KiroSelectionPolicy {
                low_load: true,
                rpm: Some(&rpm),
                session_counts: None,
                session: None,
            },
        ),
    )
    .await
    .expect("no pointless concurrency wait")
    .expect_err("all RPM capacity exhausted");
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(response.headers().get(header::RETRY_AFTER).is_some());
}
