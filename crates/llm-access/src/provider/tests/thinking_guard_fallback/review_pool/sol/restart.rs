//! Carried-over inventory must survive process loss, never identity changes.
use llm_access_core::store::{KiroCatalogObservation, KiroClaudeHistories, KiroClaudeHistory};

use super::*;
use crate::provider::{
    kiro_capabilities::{
        catalog_key, claude_access::identity_digest, clear_kiro_runtime_capability_cache_for_tests,
    },
    review_pool::{sol_pool, SOL_MODEL},
};

struct RestartStore {
    routes: Vec<ProviderKiroRoute>,
    reads: AtomicUsize,
}

impl llm_access_core::store::native::ProviderRouteStore for RestartStore {
    async fn resolve_kiro_route(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self.routes.first().cloned())
    }
    async fn resolve_kiro_route_candidates(
        &self,
        _key: &AuthenticatedKey,
    ) -> anyhow::Result<llm_access_core::store::KiroRouteResolveReport> {
        Ok(llm_access_core::store::KiroRouteResolveReport::from_routes(self.routes.clone()))
    }
    async fn resolve_kiro_account_route(
        &self,
        name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self.routes.iter().find(|r| r.account_name == name).cloned())
    }
    async fn save_kiro_auth_update(&self, _: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }
    async fn kiro_claude_history(&self, names: &[String]) -> anyhow::Result<KiroClaudeHistories> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let mut result = KiroClaudeHistories::new();
        for r in self
            .routes
            .iter()
            .filter(|r| names.contains(&r.account_name))
        {
            let mut digest = identity_digest(&r.routing_identity);
            let mut row = KiroCatalogObservation {
                at_ms: 1000,
                model_count: 1,
                listed: vec![SOL_MODEL.to_owned()],
                scope_digest: Some(identity_digest(&catalog_key(r))),
                claude: Default::default(),
                restricted: Vec::new(),
                ..Default::default()
            };
            match r.account_name.as_str() {
                "current" | "damaged" | "expired" => {
                    let catalog = serde_json::from_value(serde_json::json!({
                        "models":[{"modelId":SOL_MODEL,"tokenLimits":{"maxInputTokens":272000}}]
                    }))
                    .expect("runtime");
                    row.runtime_v1 =
                        crate::provider::kiro_capabilities::pool_catalog::pack(&catalog);
                    if r.account_name != "expired" {
                        row.at_ms = crate::provider::util::now_millis();
                    }
                    if r.account_name == "damaged" {
                        row.runtime_v1 = Some("corrupt".into());
                    }
                },
                "other-user" => digest = identity_digest("previous"),
                "other-profile" => row.scope_digest = Some(identity_digest("different scope")),
                "projected" => row.listed.clear(),
                "legacy" => row.scope_digest = None,
                "not-consented" => row.restricted.push(SOL_MODEL.to_owned()),
                "has-claude" => {
                    row.claude.insert("claude-extra".into(), true);
                    row.listed.push("claude-extra".into());
                    row.model_count += 1;
                },
                _ => {},
            }
            result.insert((r.account_name.clone(), digest), KiroClaudeHistory {
                latest: Some(row),
                ..Default::default()
            });
        }
        Ok(result)
    }
}

fn route(name: &str) -> ProviderKiroRoute {
    ProviderKiroRoute {
        routing_identity: name.into(),
        account_name: name.into(),
        cached_remaining_credits: Some(12.0),
        account_request_rpm_limit: 10,
        account_request_max_concurrency: Some(5),
        account_request_min_start_interval_ms: Some(0),
        ..static_kiro_route()
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn cold_restore_loads_the_whole_pool_without_upstream_io_and_ignores_foreign_observations() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(true, false, Verdict::RateLimit).await;
    let mut setup = business(&peers, Entry::Grok, false).await;
    clear_kiro_runtime_capability_cache_for_tests();
    // Force a full 200-identity batch and a tail batch. The three cold
    // callers must share both reads, including the negative lookups.
    let mut routes = (0..244)
        .map(|n| route(&format!("ok-{n}")))
        .collect::<Vec<_>>();
    routes.extend(
        ["other-user", "other-profile", "projected", "legacy", "not-consented", "has-claude"]
            .map(route),
    );
    let store = Arc::new(RestartStore {
        routes,
        reads: AtomicUsize::new(0),
    });
    setup.state.route_store = store.clone();
    let key = setup
        .store
        .authenticate_bearer_secret("valid-secret")
        .await
        .expect("lookup")
        .expect("business");
    let deps = setup.state.dispatch_deps();
    let before = peers.catalogs.load(Ordering::SeqCst);
    let (first, second, third) =
        tokio::join!(sol_pool(&key, &deps), sol_pool(&key, &deps), overview(&setup.state, None));
    third.expect("dashboard");
    for pool in [first, second] {
        let pool = pool.expect("pool");
        let s = pool.summary;
        assert_eq!(s.candidates, 250);
        assert_eq!((s.ready, s.unknown, s.has_claude, s.restricted), (245, 3, 1, 1));
        assert_eq!(
            (s.restored, s.from_postgres, s.from_valkey, s.legacy, s.refresh_due),
            (247, 247, 0, 1, 247)
        );
    }
    overview(&setup.state, None).await.expect("warm dashboard");
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    assert_eq!(peers.catalogs.load(Ordering::SeqCst), before);
    assert!(peers.calls.lock().expect("no sends").is_empty());
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn first_use_rechecks_the_selected_restored_route_and_honors_recovered_claude() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (name, claude, lookups) in [
        ("legacy", true, 1),
        ("legacy", false, 1),
        ("current", false, 0),
        ("damaged", true, 1),
        ("expired", true, 1),
    ] {
        let peers = Peers::start(true, claude, Verdict::RateLimit).await;
        let mut setup = business(&peers, Entry::Grok, false).await;
        clear_kiro_runtime_capability_cache_for_tests();
        setup.state.route_store = Arc::new(RestartStore {
            routes: vec![route(name)],
            reads: AtomicUsize::new(0),
        });
        let before = peers.catalogs.load(Ordering::SeqCst);
        let (status, body) = execute(&setup, false).await;
        assert_eq!(status.is_success(), !claude, "{body}");
        let calls = peers.calls.lock().expect("calls").clone();
        assert_eq!(
            calls
                .iter()
                .filter(|model| model.as_str() == SOL_MODEL)
                .count(),
            usize::from(!claude)
        );
        assert_eq!(peers.catalogs.load(Ordering::SeqCst), before + lookups, "{name}");
        let dashboard = serde_json::to_value(overview(&setup.state, None).await.expect("overview"))
            .expect("serialize");
        assert_eq!(dashboard["summary"]["has_claude"], usize::from(claude));
        assert_eq!(dashboard["summary"]["restored"], usize::from(lookups == 0));
        assert_eq!(dashboard["summary"]["runtime_ready"], 1);
    }
}
