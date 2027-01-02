//! `ProviderState` + `ForcedProxyRouteStore` (forced-proxy route store).

use std::{sync::Arc, time::Instant};

use axum::{
    body::Body,
    http::{Request, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_core::store::{
    AdminConfigStore, AdminKeyStore, AdminKiroStatusCacheUpdate, AuthenticatedKey, ControlStore,
    EmptyAdminConfigStore, EmptyAdminKeyStore, KiroRouteResolveReport,
    ProviderAnthropicUpstreamRoute, ProviderKiroAuthUpdate, ProviderKiroRoute, ProviderProxyConfig,
    ProviderRouteStore,
};
use llm_access_kiro::{
    cache_sim::{KiroCacheRuntimeStats, KiroCacheSimulationConfig, KiroCacheSimulator},
    scheduler::KiroRequestScheduler,
};

use super::{
    entry::{is_active_key, is_quota_exhausted, key_matches_route, quota_exhausted_response},
    kiro_session_affinity::KiroSessionAffinity,
    AnthropicChannelCooldowns, DefaultProviderDispatcher, ForcedProxyRouteStore,
    ProviderDispatchDeps, ProviderDispatcher, ProviderState, RequestLimiter, RpmLimiter,
};
use crate::{
    activity::RequestActivityTracker, geoip::GeoIpResolver, kiro_latency::KiroLatencyRanker,
    moderation::ModerationGate,
};

fn kiro_account_limiter(setting: Option<&std::ffi::OsStr>) -> RpmLimiter {
    let Some(value) = setting else { return RpmLimiter::default() };
    match value
        .to_str()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
    {
        Some(0) => RpmLimiter::default(),
        Some(limit) => RpmLimiter::with_scope_ceiling("kiro:", limit),
        None => {
            tracing::error!("invalid LLM_ACCESS_KIRO_ACCOUNT_MAX_RPM, Kiro dispatch is blocked");
            RpmLimiter::with_scope_ceiling("kiro:", 0)
        },
    }
}

#[test]
fn account_ceiling_is_opt_in_and_invalid_limits_cannot_open_the_window() {
    let ceiling = |input: Option<&str>| {
        kiro_account_limiter(input.map(std::ffi::OsStr::new)).scope_ceiling("kiro:example")
    };
    assert_eq!(ceiling(None), None);
    assert_eq!(ceiling(Some("0")), None);
    assert_eq!(ceiling(Some("10")), Some(10));
    assert_eq!(ceiling(Some("-1")), Some(0));
}

impl ProviderState {
    /// Shared idle-GC wheel for runtime components. Pass this same Arc to new
    /// consumers so they share the existing memory structure and driver task.
    pub fn gc_wheel(&self) -> Arc<llm_access_support::gc::GcWheel> {
        self.gc_wheel.clone()
    }


    pub(crate) fn refusal_book(&self) -> &Arc<llm_access_kiro::scheduler::refusals::Book> {
        &self.kiro_request_scheduler.refusals
    }

    pub(crate) fn session_affinity(&self) -> Arc<KiroSessionAffinity> {
        Arc::clone(&self.kiro_session_affinity)
    }

    /// Create provider request state.
    pub fn new(
        control_store: Arc<dyn ControlStore>,
        route_store: Arc<dyn ProviderRouteStore>,
    ) -> Self {
        Self::with_dispatcher(control_store, route_store, Arc::new(DefaultProviderDispatcher))
    }

    /// Create provider request state with an explicit admin runtime config
    /// source.
    pub fn new_with_config_store(
        control_store: Arc<dyn ControlStore>,
        route_store: Arc<dyn ProviderRouteStore>,
        admin_config_store: Arc<dyn AdminConfigStore>,
    ) -> Self {
        Self::new_with_config_store_and_activity(
            control_store,
            route_store,
            admin_config_store,
            Arc::new(RequestActivityTracker::new()),
            GeoIpResolver::disabled(),
        )
    }

    pub(crate) fn new_with_config_store_and_activity(
        control_store: Arc<dyn ControlStore>,
        route_store: Arc<dyn ProviderRouteStore>,
        admin_config_store: Arc<dyn AdminConfigStore>,
        request_activity: Arc<RequestActivityTracker>,
        geoip: GeoIpResolver,
    ) -> Self {
        Self::new_with_config_store_activity_and_latency(
            control_store,
            route_store,
            admin_config_store,
            request_activity,
            geoip,
            Arc::new(KiroLatencyRanker::default()),
        )
    }

    pub(crate) fn new_with_config_store_activity_and_latency(
        control_store: Arc<dyn ControlStore>,
        route_store: Arc<dyn ProviderRouteStore>,
        admin_config_store: Arc<dyn AdminConfigStore>,
        request_activity: Arc<RequestActivityTracker>,
        geoip: GeoIpResolver,
        kiro_latency_ranker: Arc<KiroLatencyRanker>,
    ) -> Self {
        Self::with_dispatcher_and_config_store(
            control_store,
            route_store,
            admin_config_store,
            Arc::new(DefaultProviderDispatcher),
            request_activity,
            geoip,
            kiro_latency_ranker,
        )
    }

    /// Create provider request state with an explicit dispatcher.
    pub fn with_dispatcher(
        control_store: Arc<dyn ControlStore>,
        route_store: Arc<dyn ProviderRouteStore>,
        dispatcher: Arc<dyn ProviderDispatcher>,
    ) -> Self {
        Self::with_dispatcher_and_config_store(
            control_store,
            route_store,
            Arc::new(EmptyAdminConfigStore),
            dispatcher,
            Arc::new(RequestActivityTracker::new()),
            GeoIpResolver::disabled(),
            Arc::new(KiroLatencyRanker::default()),
        )
    }

    fn with_dispatcher_and_config_store(
        control_store: Arc<dyn ControlStore>,
        route_store: Arc<dyn ProviderRouteStore>,
        admin_config_store: Arc<dyn AdminConfigStore>,
        dispatcher: Arc<dyn ProviderDispatcher>,
        request_activity: Arc<RequestActivityTracker>,
        geoip: GeoIpResolver,
        kiro_latency_ranker: Arc<KiroLatencyRanker>,
    ) -> Self {
        let gc_wheel = llm_access_support::gc::GcWheel::new();
        Self {
            block_unknown_with_system: crate::harness_gate::enabled(),
            kiro_native_tools: std::env::var_os("LLM_ACCESS_KIRO_NATIVE_TOOLS")
                .is_some_and(|value| value == "1"),
            control_store,
            route_store,
            geoip,
            global_request_limiter: crate::global_request_limiter::GlobalRequestLimiter::local(
                admin_config_store.clone(),
            ),
            admin_config_store,
            dispatcher,
            kiro_cache_simulator: Arc::new(KiroCacheSimulator::default()),
            kiro_credit_floor_bursts: Arc::new(super::kiro_credit_floor_burst::BurstTracker::new(
                gc_wheel.clone(),
            )),
            request_limiter: Arc::new(RequestLimiter::default()),
            rpm_limiter: Arc::new(kiro_account_limiter(
                std::env::var_os("LLM_ACCESS_KIRO_ACCOUNT_MAX_RPM").as_deref(),
            )),
            gc_wheel,
            anthropic_channel_cooldowns: Arc::new(AnthropicChannelCooldowns::default()),
            recent_refusals: Arc::default(),
            kiro_request_scheduler: KiroRequestScheduler::with_protection(
                std::env::var("LLM_ACCESS_KIRO_SESSIONS_PER_ACCOUNT")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(KiroRequestScheduler::DEFAULT_SESSION_LIMIT),
                std::env::var("LLM_ACCESS_KIRO_SESSION_IDLE_SECONDS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(KiroRequestScheduler::DEFAULT_SESSION_IDLE_SECONDS),
                std::env::var_os("LLM_ACCESS_KIRO_REFUSAL_PROTECTION").is_none_or(|v| v!="0"),
            ),
            kiro_session_affinity: Arc::new(KiroSessionAffinity::from_env()),
            kiro_latency_ranker,
            request_activity,
            admin_key_store: Arc::new(EmptyAdminKeyStore),
            moderation_gate: ModerationGate::disabled(),
            kiro_model_registry: Arc::new(crate::kiro_models::KiroModelRegistry::default()),
        }
    }

    /// Install the shared keyword moderation gate used by provider dispatch.
    pub fn set_moderation_gate(&mut self, moderation_gate: Arc<ModerationGate>) {
        self.moderation_gate = moderation_gate;
    }

    pub(crate) fn set_kiro_model_registry(
        &mut self,
        registry: Arc<crate::kiro_models::KiroModelRegistry>,
    ) {
        self.kiro_model_registry = registry;
    }

    pub(crate) fn set_admin_key_store(&mut self, store: Arc<dyn AdminKeyStore>) {
        self.admin_key_store = store;
    }

    pub(crate) fn kiro_probe_lease(
        &self,
        route: &llm_access_core::store::ProviderKiroRoute,
    ) -> Option<llm_access_kiro::scheduler::KiroRequestLease> {
        super::kiro_capabilities::discovery_lease(&self.kiro_request_scheduler, route)
    }

    pub(crate) fn route_store(&self) -> Arc<dyn ProviderRouteStore> {
        Arc::clone(&self.route_store)
    }

    pub(crate) fn rpm_limiter(&self) -> Arc<RpmLimiter> {
        Arc::clone(&self.rpm_limiter)
    }

    /// Shared Kiro cache simulator, exposed so the serve loop can snapshot it
    /// to Valkey and restore it on startup.
    pub(crate) fn kiro_cache_simulator(&self) -> Arc<KiroCacheSimulator> {
        Arc::clone(&self.kiro_cache_simulator)
    }

    pub(crate) async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        self.control_store.authenticate_bearer_secret(secret).await
    }

    pub(crate) async fn dispatch_admin_probe_with_proxy(
        &self,
        key: AuthenticatedKey,
        request: Request<Body>,
        proxy: ProviderProxyConfig,
    ) -> Response {
        if !is_active_key(&key) {
            return (StatusCode::FORBIDDEN, "llm key is not active").into_response();
        }
        if !key_matches_route(&key, request.uri().path()) {
            return (StatusCode::FORBIDDEN, "llm key does not match provider route")
                .into_response();
        }
        if is_quota_exhausted(&key) {
            return quota_exhausted_response(&key);
        }

        let mut deps = self.dispatch_deps();
        deps.route_store = Arc::new(ForcedProxyRouteStore {
            inner: Arc::clone(&self.route_store),
            proxy,
        });
        let _activity_guard = self.request_activity.start(&key.key_id);
        self.dispatcher.dispatch(key, request, deps).await
    }

    pub(crate) fn kiro_cache_stats(
        &self,
        config: KiroCacheSimulationConfig,
    ) -> KiroCacheRuntimeStats {
        self.kiro_cache_simulator
            .snapshot_stats(config, Instant::now())
    }

    pub(crate) fn liftgate_limiter(&self) -> &crate::global_request_limiter::GlobalRequestLimiter {
        &self.global_request_limiter
    }

    pub(crate) fn set_global_request_limiter(
        &mut self,
        limiter: Arc<crate::global_request_limiter::GlobalRequestLimiter>,
    ) {
        self.global_request_limiter = limiter;
    }


    pub(super) fn dispatch_deps(&self) -> ProviderDispatchDeps {
        ProviderDispatchDeps {
            native_tools: None,
            route_store: Arc::clone(&self.route_store),
            control_store: Arc::clone(&self.control_store),
            independent_control_store: Arc::clone(&self.control_store),
            geoip: self.geoip.clone(),
            admin_config_store: Arc::clone(&self.admin_config_store),
            kiro_cache_simulator: Arc::clone(&self.kiro_cache_simulator),
            kiro_credit_floor_bursts: Arc::clone(&self.kiro_credit_floor_bursts),
            request_limiter: Arc::clone(&self.request_limiter),
            rpm_limiter: Arc::clone(&self.rpm_limiter),
            global_request_limiter: Arc::clone(&self.global_request_limiter),
            anthropic_channel_cooldowns: Arc::clone(&self.anthropic_channel_cooldowns),
            kiro_request_scheduler: Arc::clone(&self.kiro_request_scheduler),
            kiro_session_affinity: Arc::clone(&self.kiro_session_affinity),
            kiro_latency_ranker: Arc::clone(&self.kiro_latency_ranker),
            request_activity: Arc::clone(&self.request_activity),
            admin_key_store: Arc::clone(&self.admin_key_store),
            moderation_gate: Arc::clone(&self.moderation_gate),
            kiro_model_registry: Arc::clone(&self.kiro_model_registry),
        }
    }
}
impl ForcedProxyRouteStore {

    fn force_kiro_proxy(&self, mut route: ProviderKiroRoute) -> ProviderKiroRoute {
        route.proxy = Some(self.proxy.clone());
        route
    }

    fn force_anthropic_upstream_proxy(
        &self,
        mut route: ProviderAnthropicUpstreamRoute,
    ) -> ProviderAnthropicUpstreamRoute {
        route.proxy = Some(self.proxy.clone());
        route
    }
}
impl llm_access_core::store::native::ProviderRouteStore for ForcedProxyRouteStore {
    async fn update_kiro_claude_history(
        &self,
        name: &str,
        digest: &str,
        update: llm_access_core::store::KiroClaudeUpdate,
    ) -> anyhow::Result<bool> {
        self.inner
            .update_kiro_claude_history(name, digest, update)
            .await
    }

    async fn kiro_claude_history(
        &self,
        names: &[String],
    ) -> anyhow::Result<llm_access_core::store::KiroClaudeHistories> {
        self.inner.kiro_claude_history(names).await
    }

    async fn kiro_pool_catalogs(
        &self,
        lookups: &[llm_access_core::store::KiroCatalogLookup],
    ) -> anyhow::Result<llm_access_core::store::KiroPoolCatalogs> {
        self.inner.kiro_pool_catalogs(lookups).await
    }

    async fn warm_kiro_pool_catalogs(
        &self,
        lookups: &[llm_access_core::store::KiroCatalogLookup],
    ) -> anyhow::Result<llm_access_core::store::KiroPoolCatalogs> {
        self.inner.warm_kiro_pool_catalogs(lookups).await
    }

    async fn resolve_kiro_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self
            .inner
            .resolve_kiro_route(key)
            .await?
            .map(|route| self.force_kiro_proxy(route)))
    }

    async fn resolve_kiro_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<KiroRouteResolveReport> {
        let report = self.inner.resolve_kiro_route_candidates(key).await?;
        Ok(KiroRouteResolveReport {
            admission_only: report.admission_only,
            routes: report
                .routes
                .into_iter()
                .map(|route| self.force_kiro_proxy(route))
                .collect(),
            timing: report.timing,
        })
    }

    async fn resolve_anthropic_upstream_route_candidates(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderAnthropicUpstreamRoute>> {
        Ok(self
            .inner
            .resolve_anthropic_upstream_route_candidates(key)
            .await?
            .into_iter()
            .map(|route| self.force_anthropic_upstream_proxy(route))
            .collect())
    }

    async fn resolve_anthropic_upstream_pool_mode(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<String> {
        self.inner.resolve_anthropic_upstream_pool_mode(key).await
    }

    async fn resolve_kiro_account_route(
        &self,
        account_name: &str,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(self
            .inner
            .resolve_kiro_account_route(account_name)
            .await?
            .map(|route| self.force_kiro_proxy(route)))
    }

    async fn save_kiro_auth_update(&self, update: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        self.inner.save_kiro_auth_update(update).await
    }


    async fn suspend_kiro_account(
        &self,
        account_name: &str,
        expected_auth_json: &str,
        checked_at_ms: i64,
    ) -> anyhow::Result<bool> {
        self.inner
            .suspend_kiro_account(account_name, expected_auth_json, checked_at_ms)
            .await
    }

    async fn mark_kiro_account_quota_exhausted(
        &self,
        account_name: &str,
        error_message: &str,
        checked_at_ms: i64,
    ) -> anyhow::Result<()> {
        self.inner
            .mark_kiro_account_quota_exhausted(account_name, error_message, checked_at_ms)
            .await
    }

    async fn save_kiro_status_cache_update(
        &self,
        update: AdminKiroStatusCacheUpdate,
    ) -> anyhow::Result<()> {
        self.inner.save_kiro_status_cache_update(update).await
    }
}
