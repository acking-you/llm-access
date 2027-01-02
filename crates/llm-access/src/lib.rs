//! Standalone HTTP service shell for LLM access.

mod activity;
mod admin;
/// Process allocator tuning.
pub mod allocator;
mod anthropic_upstream_probe;
pub mod cluster;
/// Command-line and environment configuration.
pub mod config;
mod email;
mod fallback_service;
/// Shared early inference admission across API and Cursor/Grok.
pub use llm_access_admission::global_request_limiter;
use llm_access_geoip as geoip;
#[cfg(feature = "cursor-providers")]
pub mod grok_reset_credit;
mod harness_gate;
mod keyed_locks;
/// Local Kiro endpoints.
pub mod kiro;
mod kiro_cache_snapshot;
mod kiro_headers;
mod kiro_latency;
mod kiro_models;
mod kiro_refresh;
mod kiro_status;
/// Account-scoped managed OAuth refresh coordination.
pub mod managed_credential_refresh;
/// Low-frequency managed account metadata snapshots.
pub mod managed_snapshot_refresh;
mod model_catalog_sync;
/// Keyword moderation gate.
pub mod moderation;
/// Unified OAuth management, independent of account routing policy.
pub mod oauth;
mod process_memory;
/// Provider request entrypoints.
pub mod provider;
mod public;
mod request_context;
pub mod rollup_backlog;
/// LLM-owned route classification.
pub mod routes;
/// Runtime startup validation.
pub mod runtime;
mod submission;
mod support;
/// Usage-event helpers.
pub mod usage;
use llm_access_admission::usage_admission;
mod usage_budget;
/// Shared producer-side usage journal used by every llm-access data plane.
pub use llm_usage_journal::sink as usage_journal;
pub mod usage_query;
mod usage_retention;
#[cfg(feature = "duckdb-runtime")]
pub mod usage_worker;

#[cfg(feature = "duckdb-runtime")]
use std::sync::RwLock;
use std::{path::PathBuf, sync::Arc};

use anyhow::Context;
use axum::{
    body::Body,
    extract::State,
    http::{HeaderValue, Request},
    middleware,
    response::Response,
    routing::{delete, get, post},
    Json, Router,
};
use config::{CliCommand, ServeConfig, StorageConfig};
use llm_access_core::store::{
    AdminAccountGroupStore, AdminAccountUsageStore, AdminAnthropicUpstreamStore, AdminConfigStore,
    AdminKeyStore, AdminKiroAccountStore, AdminModerationStore, AdminProxyStore,
    AdminReviewQueueStore, ManagedAccountStore, PublicAccessStore, PublicCommunityStore,
    PublicSubmissionStore, PublicUsageStore,
};
use moderation::ModerationGate;
use serde::Serialize;
use tokio::sync::Semaphore;
use tower_http::cors::{Any, CorsLayer};


#[cfg(test)]
pub(crate) static KIRO_UPSTREAM_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Clone)]
struct HttpState {
    provider_state: provider::ProviderState,
    cluster_state: Option<Arc<crate::cluster::ClusterRuntimeState>>,
    geoip: geoip::GeoIpResolver,
    request_activity: Arc<activity::RequestActivityTracker>,
    admin_config_store: Arc<dyn AdminConfigStore>,
    admin_key_store: Arc<dyn AdminKeyStore>,
    admin_account_group_store: Arc<dyn AdminAccountGroupStore>,
    admin_account_usage_store: Arc<dyn AdminAccountUsageStore>,
    admin_proxy_store: Arc<dyn AdminProxyStore>,
    admin_kiro_account_store: Arc<dyn AdminKiroAccountStore>,
    admin_kiro_model_store: Arc<dyn llm_access_core::store::AdminKiroModelStore>,
    kiro_model_registry: Arc<kiro_models::KiroModelRegistry>,
    admin_model_catalog_store: Arc<dyn llm_access_core::store::AdminModelCatalogStore>,
    admin_anthropic_upstream_store: Arc<dyn AdminAnthropicUpstreamStore>,
    admin_moderation_store: Arc<dyn AdminModerationStore>,
    moderation_gate: Arc<ModerationGate>,
    admin_review_queue_store: Arc<dyn AdminReviewQueueStore>,
    public_access_store: Arc<dyn PublicAccessStore>,
    public_community_store: Arc<dyn PublicCommunityStore>,
    public_usage_store: Arc<dyn PublicUsageStore>,
    usage_journal_dir: Option<PathBuf>,
    #[cfg(feature = "duckdb-runtime")]
    usage_journal_sink: Option<Arc<usage_journal::JournalUsageEventSink>>,
    admin_usage_query_gate: Arc<Semaphore>,
    admin_usage_http_client: reqwest::Client,
    public_submission_store: Arc<dyn PublicSubmissionStore>,
    public_submit_guard: Arc<submission::PublicSubmitGuard>,
    email_notifier: Option<Arc<email::EmailNotifier>>,
}

/// Provider scope for managed account administration.
///
/// The durable account table is intentionally shared because keys, groups,
/// OAuth sessions, and usage rows reference one stable account identity.  The
/// HTTP/admin state is still provider-scoped so an account can never leak from
/// one gateway inventory into another.
pub use llm_access_core::store::AccountScope;

/// Provider-scoped managed-account administration state.
///
/// The main API and the Cursor data plane share the same durable control
/// repository; each standalone binary mounts its provider-scoped HTTP router.
#[derive(Clone)]
pub struct ManagedAccountAdminState {
    admin_config_store: Arc<dyn AdminConfigStore>,
    admin_key_store: Arc<dyn AdminKeyStore>,
    admin_account_group_store: Arc<dyn AdminAccountGroupStore>,
    admin_account_usage_store: Arc<dyn AdminAccountUsageStore>,
    managed_account_store: Arc<dyn ManagedAccountStore>,
    managed_credential_refresher: Arc<managed_credential_refresh::ManagedCredentialRefresher>,
    #[cfg(feature = "cursor-providers")]
    grok_reset_service: Option<Arc<grok_reset_credit::GrokResetService>>,
    scope: AccountScope,
}

impl ManagedAccountAdminState {
    /// Assemble the Cursor administration surface from shared store traits.
    pub fn new(
        admin_config_store: Arc<dyn AdminConfigStore>,
        admin_key_store: Arc<dyn AdminKeyStore>,
        admin_account_group_store: Arc<dyn AdminAccountGroupStore>,
        admin_account_usage_store: Arc<dyn AdminAccountUsageStore>,
        managed_account_store: Arc<dyn ManagedAccountStore>,
    ) -> Self {
        let managed_credential_refresher =
            managed_credential_refresh::ManagedCredentialRefresher::new(Arc::clone(
                &managed_account_store,
            ));
        Self {
            #[cfg(feature = "cursor-providers")]
            grok_reset_service: None,
            admin_config_store,
            admin_key_store,
            admin_account_group_store,
            admin_account_usage_store,
            managed_account_store,
            managed_credential_refresher,
            scope: AccountScope::Cursor,
        }
    }

    /// Restrict this state to one gateway's account namespace.
    pub fn with_scope(mut self, scope: AccountScope) -> Self {
        self.scope = scope;
        self
    }

    pub(crate) fn scope(&self) -> AccountScope {
        self.scope
    }

    /// Enable Grok reset mutations with durable claim storage.
    #[cfg(feature = "cursor-providers")]
    pub fn with_grok_reset_store(
        mut self,
        store: Arc<dyn llm_access_core::store::GrokResetCreditStore>,
    ) -> Self {
        self.grok_reset_service = Some(grok_reset_credit::GrokResetService::new(
            self.managed_account_store.clone(),
            self.managed_credential_refresher.clone(),
            store,
        ));
        self
    }

    /// Share Grok reset coordination with the maintenance loop.
    #[cfg(feature = "cursor-providers")]
    pub fn grok_reset_service(&self) -> Option<Arc<grok_reset_credit::GrokResetService>> {
        self.grok_reset_service.clone()
    }

    /// Share the account-scoped refresh coordinator with the Cursor data plane.
    pub fn credential_refresher(
        &self,
    ) -> Arc<managed_credential_refresh::ManagedCredentialRefresher> {
        Arc::clone(&self.managed_credential_refresher)
    }
}

/// Build the local-only Cursor administration router.
#[cfg(feature = "cursor-providers")]
pub fn cursor_admin_router(state: ManagedAccountAdminState) -> Router {
    admin::cursor_admin_router(state)
}


/// Build the scoped OpenCode key, account, group and usage admin surface.
pub fn opencode_admin_router(state: ManagedAccountAdminState) -> Router {
    admin::opencode_admin_router(state)
}

/// Run `llm-access` from process arguments.
pub fn run_from_env() -> anyhow::Result<()> {
    match CliCommand::parse(std::env::args_os())? {
        CliCommand::Init(storage) => bootstrap_storage(&storage),
        CliCommand::Serve(config) => {
            bootstrap_api_storage(&config.storage)?;
            let runtime =
                tokio::runtime::Runtime::new().context("failed to create tokio runtime")?;
            runtime.block_on(serve(config))
        },
    }
}

/// Initialize llm-access storage paths.
pub fn bootstrap_api_storage(config: &StorageConfig) -> anyhow::Result<()> {
    runtime::validate_state_root(config)?;
    let database_url =
        std::env::var(&config.control_store.database_url_env).with_context(|| {
            format!("missing control database env `{}`", config.control_store.database_url_env)
        })?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("failed to create bootstrap runtime for postgres control")?
        .block_on(llm_access_store::initialize_postgres_target(&database_url))?;
    Ok(())
}

/// Initialize only the storage paths required by the standalone usage worker.
pub fn bootstrap_usage_worker_storage(config: &StorageConfig) -> anyhow::Result<()> {
    runtime::validate_usage_worker_state_root(config)?;
    let database_url =
        std::env::var(&config.control_store.database_url_env).with_context(|| {
            format!("missing control database env `{}`", config.control_store.database_url_env)
        })?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("failed to create bootstrap runtime for postgres control")?
        .block_on(llm_access_store::initialize_postgres_target(&database_url))?;
    Ok(())
}

/// Initialize llm-access storage paths, including analytics storage.
pub fn bootstrap_storage(config: &StorageConfig) -> anyhow::Result<()> {
    bootstrap_api_storage(config)?;
    #[cfg(feature = "duckdb-runtime")]
    if let Some(tiered) = &config.duckdb_tiered {
        let database_url =
            std::env::var(&config.control_store.database_url_env).with_context(|| {
                format!("missing control database env `{}`", config.control_store.database_url_env)
            })?;
        let request_cache_config = crate::config::resolve_request_cache_config(config)?;
        llm_access_store::duckdb::DuckDbUsageRepository::open_tiered_with_postgres_catalog_with_connection_config(
            llm_access_store::duckdb::TieredDuckDbUsageConfig {
                active_dir: tiered.active_dir.clone(),
                archive_dir: tiered.archive_dir.clone(),
                rollover_bytes: tiered.rollover_bytes,
                details_dir: tiered.details_dir.clone(),
            },
            Arc::new(RwLock::new(
                llm_access_store::duckdb::DuckDbUsageConnectionConfig::default(),
            )),
            &database_url,
            request_cache_config,
        )?;
    } else {
        llm_access_store::initialize_duckdb_target_path(&config.duckdb)?;
    }
    llm_access_store::write_duckdb_schema_file(duckdb_schema_output_path(config))?;
    Ok(())
}

fn duckdb_schema_output_path(config: &StorageConfig) -> PathBuf {
    if let Some(tiered) = &config.duckdb_tiered {
        if let Some(parent) = tiered.archive_dir.parent() {
            return parent.join("usage.schema.sql");
        }
        return tiered.archive_dir.join("usage.schema.sql");
    }
    config.duckdb.with_extension("schema.sql")
}

/// Build the HTTP router and hand back the shared Kiro cache simulator so the
/// serve loop can snapshot it to Valkey and restore it on startup.
pub fn router_with_simulator(
    runtime: runtime::LlmAccessRuntime,
) -> (Router, Arc<llm_access_kiro::cache_sim::KiroCacheSimulator>) {
    let limiter = global_request_limiter::GlobalRequestLimiter::local(runtime.admin_config_store());
    let (app, simulator, _, _) = router_with_global_limiter(runtime, limiter);
    (app, simulator)
}

fn router_with_global_limiter(
    runtime: runtime::LlmAccessRuntime,
    limiter: Arc<global_request_limiter::GlobalRequestLimiter>,
) -> (
    Router,
    Arc<llm_access_kiro::cache_sim::KiroCacheSimulator>,
    Arc<provider::KiroSessionAffinity>,
    provider::ProviderState,
) {
    let request_activity = Arc::new(activity::RequestActivityTracker::new());
    let geoip = runtime.geoip();
    let mut provider_state = provider::ProviderState::new_with_config_store_activity_and_latency(
        runtime.control_store(),
        runtime.provider_route_store(),
        runtime.admin_config_store(),
        Arc::clone(&request_activity),
        geoip.clone(),
        runtime.kiro_latency_ranker(),
    );
    provider_state.set_global_request_limiter(limiter);
    let moderation_gate = ModerationGate::new(runtime.admin_moderation_store());
    provider_state.set_moderation_gate(Arc::clone(&moderation_gate));
    provider_state.set_kiro_model_registry(runtime.kiro_model_registry());
    provider_state.set_admin_key_store(runtime.admin_key_store());
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(Arc::clone(&moderation_gate).run_refresh_loop());
    }
    let kiro_cache_simulator = provider_state.kiro_cache_simulator();
    let session_persistence = provider_state.session_affinity();
    let state = HttpState {
        provider_state: provider_state.clone(),
        cluster_state: runtime.cluster_state(),
        geoip,
        request_activity,
        admin_config_store: runtime.admin_config_store(),
        admin_key_store: runtime.admin_key_store(),
        admin_account_group_store: runtime.admin_account_group_store(),
        admin_account_usage_store: runtime.admin_account_usage_store(),
        admin_proxy_store: runtime.admin_proxy_store(),
        admin_kiro_account_store: runtime.admin_kiro_account_store(),
        admin_kiro_model_store: runtime.admin_kiro_model_store(),
        kiro_model_registry: runtime.kiro_model_registry(),
        admin_model_catalog_store: runtime.admin_model_catalog_store(),
        admin_anthropic_upstream_store: runtime.admin_anthropic_upstream_store(),
        admin_moderation_store: runtime.admin_moderation_store(),
        moderation_gate,
        admin_review_queue_store: runtime.admin_review_queue_store(),
        public_access_store: runtime.public_access_store(),
        public_community_store: runtime.public_community_store(),
        public_usage_store: runtime.public_usage_store(),
        usage_journal_dir: runtime.usage_journal_dir(),
        #[cfg(feature = "duckdb-runtime")]
        usage_journal_sink: runtime.usage_journal_sink(),
        admin_usage_query_gate: Arc::new(Semaphore::new(1)),
        admin_usage_http_client: reqwest::Client::new(),
        public_submission_store: runtime.public_submission_store(),
        public_submit_guard: Arc::new(submission::PublicSubmitGuard::default()),
        email_notifier: runtime.email_notifier(),
    };
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/admin/llm-gateway/dispatch-cache", get(admin::get_admin_dispatch_cache))
        .route("/version", get(version))
        .route(
            "/admin/llm-gateway/fallback-services",
            get(admin::list_fallback_services).post(admin::save_fallback_service),
        )
        .route(
            "/admin/llm-gateway/fallback-services/{id}/models",
            post(admin::probe_fallback_models),
        )
        .route(
            "/admin/llm-gateway/liftgate-recoveries/{id}",
            get(admin::liftgate_recovery_detail),
        )
        .route(
            "/admin/llm-gateway/fallback-model-mappings",
            post(admin::save_family_mappings).layer(axum::extract::DefaultBodyLimit::max(512 * 1024)),
        )
        .route(
            "/admin/llm-gateway/fallback-managed-models/{provider}",
            post(admin::probe_managed_fallback_models),
        )
        .route("/admin/llm-gateway/review-keys", get(admin::review_keys))
        .route("/admin/llm-gateway/review-pool", get(admin::review_pool).post(admin::update_review_pool))
        .route("/admin/llm-gateway/review-pool/refresh", post(admin::refresh_review_pool))
        .route("/admin/llm-gateway/review-pool/sample", post(admin::sample_review_pool))
        .route(
            "/admin/llm-gateway/config",
            get(admin::get_llm_gateway_config).post(admin::post_llm_gateway_config),
        )
        .route(
            "/admin/llm-access/model-prices",
            get(admin::list_admin_model_token_prices).post(admin::upsert_admin_model_token_price),
        )
        .route("/admin/kiro-gateway/refusals", get(admin::kiro_refusals))
        .route("/admin/kiro-gateway/claude-access", get(admin::list_claude_access))
        .route("/admin/kiro-gateway/security-brief", get(admin::kiro_security_brief))
        .route("/admin/kiro-gateway/credit-overview", get(admin::kiro_credit_overview))
        .route("/admin/kiro-gateway/chat/keys", get(admin::chat_keys))
        .route("/admin/kiro-gateway/chat/models",
            post(admin::chat_models).layer(axum::extract::DefaultBodyLimit::max(1024)))
        .route("/admin/kiro-gateway/chat/turn",
            post(admin::chat_turn).layer(axum::extract::DefaultBodyLimit::max(512 * 1024)))
        .route(
            "/admin/kiro-gateway/claude-access/refresh",
            post(admin::refresh_claude_access).layer(axum::extract::DefaultBodyLimit::max(16 * 1024)),
        )
        .route("/admin/kiro-gateway/model-catalog", get(admin::get_admin_kiro_model_catalog))
        .route("/admin/kiro-gateway/model-catalog/sync", post(admin::sync_admin_kiro_model_catalog))
        .route(
            "/admin/llm-access/model-prices/{provider_type}/{model}",
            delete(admin::delete_admin_model_token_price),
        )
        .route(
            "/admin/llm-gateway/proxy-configs",
            get(admin::list_llm_gateway_proxy_configs).post(admin::create_llm_gateway_proxy_config),
        )
        .route(
            "/admin/llm-gateway/proxy-configs/{proxy_id}",
            axum::routing::patch(admin::patch_llm_gateway_proxy_config)
                .delete(admin::delete_llm_gateway_proxy_config),
        )
        .route(
            "/admin/llm-gateway/proxy-configs/{proxy_id}/check/{provider_type}",
            post(admin::check_llm_gateway_proxy_config),
        )
        .route(
            "/admin/llm-gateway/proxy-configs/{proxy_id}/traffic-refresh",
            post(admin::refresh_llm_gateway_proxy_traffic),
        )
        .route(
            "/admin/llm-gateway/proxy-configs/{proxy_id}/override",
            delete(admin::reset_llm_gateway_proxy_config_override),
        )
        .route(
            "/admin/llm-gateway/proxy-configs/import-legacy-kiro",
            post(admin::import_legacy_kiro_proxy_configs),
        )
        .route("/admin/llm-gateway/proxy-bindings", get(admin::list_llm_gateway_proxy_bindings))
        .route(
            "/admin/llm-gateway/proxy-bindings/{provider_type}",
            post(admin::update_llm_gateway_proxy_binding),
        )
        .route("/admin/llm-gateway/usage", get(admin::list_llm_gateway_usage_events))
        .route(
            "/admin/llm-gateway/usage/filter-options",
            get(admin::get_llm_gateway_usage_filter_options),
        )
        .route("/admin/llm-gateway/usage/metrics", get(admin::get_llm_gateway_usage_metrics))
        .route("/admin/llm-gateway/usage/kiro-credits", get(admin::get_llm_gateway_usage_metrics))
        .route("/admin/llm-gateway/usage/proxy-traffic", get(admin::get_llm_gateway_proxy_traffic))
        .route("/admin/llm-gateway/usage/{event_id}", get(admin::get_llm_gateway_usage_event))
        .route("/admin/llm-access/usage-journal/status", get(admin::get_usage_journal_status))
        .route("/admin/llm-gateway/usage-journal/status", get(admin::get_usage_journal_status))
        .route("/admin/llm-access/usage-journal/preview", get(admin::get_usage_journal_preview))
        .route("/admin/llm-gateway/usage-journal/preview", get(admin::get_usage_journal_preview))
        .route("/admin/llm-gateway/token-requests", get(admin::list_llm_gateway_token_requests))
        .route(
            "/admin/llm-gateway/token-requests/{request_id}/approve-and-issue",
            post(admin::approve_and_issue_llm_gateway_token_request),
        )
        .route(
            "/admin/llm-gateway/token-requests/{request_id}/reject",
            post(admin::reject_llm_gateway_token_request),
        )
        .route("/admin/llm-gateway/sponsor-requests", get(admin::list_llm_gateway_sponsor_requests))
        .route(
            "/admin/llm-gateway/sponsor-requests/{request_id}/approve",
            post(admin::approve_llm_gateway_sponsor_request),
        )
        .route(
            "/admin/llm-gateway/sponsor-requests/{request_id}",
            axum::routing::delete(admin::delete_llm_gateway_sponsor_request),
        )
        .route(
            "/admin/kiro-gateway/account-groups",
            get(admin::list_admin_kiro_account_groups).post(admin::create_admin_kiro_account_group),
        )
        .route(
            "/admin/kiro-gateway/account-group-options",
            get(admin::list_admin_kiro_account_group_options),
        )
        .route(
            "/admin/kiro-gateway/account-groups/{group_id}",
            axum::routing::patch(admin::patch_admin_kiro_account_group)
                .delete(admin::delete_admin_kiro_account_group),
        )
        .route(
            "/admin/kiro-gateway/keys",
            get(admin::list_admin_kiro_keys).post(admin::create_admin_kiro_key),
        )
        .route(
            "/admin/kiro-gateway/keys/{key_id}",
            axum::routing::patch(admin::patch_admin_kiro_key).delete(admin::delete_admin_kiro_key),
        )
        .route(
            "/admin/kiro-gateway/models",
            get(admin::list_admin_kiro_models).post(admin::create_admin_kiro_model),
        )
        .route(
            "/admin/kiro-gateway/models/{model_id}",
            get(admin::get_admin_kiro_model)
                .patch(admin::patch_admin_kiro_model)
                .delete(admin::delete_admin_kiro_model),
        )
        .route("/admin/kiro-gateway/usage", get(admin::list_admin_kiro_usage_events))
        .route("/admin/kiro-gateway/usage/{event_id}", get(admin::get_admin_kiro_usage_event))
        .route(
            "/admin/kiro-gateway/accounts/statuses",
            get(admin::list_admin_kiro_account_statuses),
        )
        .route("/admin/kiro-gateway/cache-stats", get(admin::get_admin_kiro_cache_stats))
        .route(
            "/admin/kiro-gateway/anthropic-upstreams",
            get(admin::list_admin_anthropic_upstream_channels)
                .post(admin::create_admin_anthropic_upstream_channel),
        )
        .route(
            "/admin/kiro-gateway/anthropic-upstreams/{name}",
            axum::routing::patch(admin::patch_admin_anthropic_upstream_channel)
                .delete(admin::delete_admin_anthropic_upstream_channel),
        )
        .route(
            "/admin/kiro-gateway/anthropic-upstreams/{name}/refresh-models",
            post(admin::refresh_admin_anthropic_upstream_models),
        )
        .route(
            "/admin/kiro-gateway/anthropic-upstreams/{name}/test",
            post(admin::test_admin_anthropic_upstream_model),
        )
        .route(
            "/admin/llm-gateway/moderation/categories",
            get(admin::list_admin_moderation_categories)
                .post(admin::add_admin_moderation_categories),
        )
        .route(
            "/admin/llm-gateway/moderation/categories/{code}",
            delete(admin::delete_admin_moderation_category),
        )
        .route(
            "/admin/llm-gateway/moderation/keywords",
            get(admin::list_admin_moderation_keywords).post(admin::add_admin_moderation_keywords),
        )
        .route(
            "/admin/llm-gateway/moderation/keywords/{id}",
            delete(admin::delete_admin_moderation_keyword),
        )
        .route(
            "/admin/llm-gateway/moderation/allowlist",
            get(admin::list_admin_moderation_allowlist_keywords)
                .post(admin::add_admin_moderation_allowlist_keywords),
        )
        .route(
            "/admin/llm-gateway/moderation/allowlist/{id}",
            delete(admin::delete_admin_moderation_allowlist_keyword),
        )
        .route(
            "/admin/llm-gateway/moderation/banned-sessions",
            get(admin::list_admin_moderation_banned_sessions),
        )
        .route(
            "/admin/llm-gateway/moderation/banned-sessions/{id}",
            get(admin::get_admin_moderation_banned_session),
        )
        .route(
            "/admin/llm-gateway/moderation/banned-sessions/{id}/review",
            post(admin::review_admin_moderation_banned_session),
        )
        .route(
            "/admin/llm-gateway/moderation/content-groups/review",
            post(admin::review_admin_moderation_content_group),
        )
        .route(
            "/admin/kiro-gateway/accounts",
            get(admin::list_admin_kiro_accounts).post(admin::create_admin_kiro_manual_account),
        )
        .route(
            "/admin/kiro-gateway/accounts/import-auth",
            post(admin::import_admin_kiro_auth_account),
        )
        .route("/admin/kiro-gateway/accounts/import-local", post(admin::import_admin_kiro_account))
        .route(
            "/admin/kiro-gateway/accounts/{name}",
            axum::routing::patch(admin::patch_admin_kiro_account)
                .delete(admin::delete_admin_kiro_account),
        )
        .route(
            "/admin/kiro-gateway/accounts/{name}/usage-rollup",
            get(admin::get_admin_kiro_account_usage),
        )
        .route(
            "/admin/kiro-gateway/accounts/{name}/balance",
            get(admin::get_admin_kiro_account_balance)
                .post(admin::refresh_admin_kiro_account_balance),
        )
        .route(
            "/admin/kiro-gateway/accounts/{name}/probe-model",
            post(admin::probe_admin_kiro_account_model),
        )
        .route("/api/llm-gateway/access", get(public::get_llm_gateway_access))
        .route("/api/llm-gateway/public-page", get(public::get_llm_gateway_public_page))
        .route(
            "/api/llm-gateway/public-usage/query",
            post(public::post_llm_gateway_public_usage_query),
        )
        .route("/api/llm-gateway/support-config", get(public::get_llm_gateway_support_config))
        .route("/api/llm-gateway/sponsors", get(public::get_llm_gateway_sponsors))
        .route(
            "/api/llm-gateway/token-requests/submit",
            post(submission::submit_public_token_request),
        )
        .route(
            "/api/llm-gateway/sponsor-requests/submit",
            post(submission::submit_public_sponsor_request),
        )
        .route(
            "/api/llm-gateway/support-assets/{file_name}",
            get(public::get_llm_gateway_support_asset),
        )
        .route("/api/kiro-gateway/access", get(public::get_kiro_gateway_access))
        .merge(kiro_api())
        .layer(middleware::from_fn_with_state(
            state.provider_state.clone(),
            provider::request_usage::middleware,
        ))
        .with_state(state)
        .layer(middleware::from_fn(request_context::request_context_middleware))
        .layer(cors_layer());
    (app, kiro_cache_simulator, session_persistence, provider_state)
}

/// Build the HTTP router, discarding the cache simulator handle. Retained for
/// callers that do not need snapshot persistence (e.g. tests).
pub fn router(runtime: runtime::LlmAccessRuntime) -> Router {
    router_with_simulator(runtime).0
}

fn cors_layer() -> CorsLayer {
    let allowed_origins = std::env::var("LLM_ACCESS_ALLOWED_ORIGINS")
        .ok()
        .or_else(|| std::env::var("ALLOWED_ORIGINS").ok())
        .and_then(|value| parse_allowed_origins(&value));

    let layer = CorsLayer::new()
        .allow_methods(Any)
        .allow_headers(Any)
        .expose_headers([axum::http::HeaderName::from_static("x-llm-usage-id")]);
    match allowed_origins {
        Some(origins) => layer.allow_origin(origins),
        None => layer.allow_origin(Any),
    }
}

fn parse_allowed_origins(value: &str) -> Option<Vec<HeaderValue>> {
    let origins = value
        .split(',')
        .filter_map(|origin| {
            let origin = origin.trim();
            if origin.is_empty() {
                None
            } else {
                origin.parse::<HeaderValue>().ok()
            }
        })
        .collect::<Vec<_>>();

    if origins.is_empty() {
        None
    } else {
        Some(origins)
    }
}

/// Preserve the incoming URL for usage accounting. Unlike the public aliases,
/// root model discovery is scoped to the authenticated key.
fn kiro_api() -> Router<HttpState> {
    let mut api = Router::new()
        .route("/v1/models", get(provider_entry_handler))
        .route("/v1/messages", post(provider_entry_handler))
        .route("/v1/messages/count_tokens", post(kiro::count_tokens))
        .route("/v1/responses", post(provider_entry_handler))
        .route("/cc/v1/messages", post(provider_entry_handler))
        .route("/cc/v1/messages/count_tokens", post(provider_entry_handler))
        .route("/api/kiro-gateway/cc/v1/messages", post(provider_entry_handler))
        .route("/api/kiro-gateway/cc/v1/messages/count_tokens", post(kiro::count_tokens));
    for prefix in llm_access_core::routes::KIRO_API_PREFIXES {
        api = api
            .route(&format!("{prefix}/v1/models"), get(kiro::get_models))
            .route(&format!("{prefix}/v1/messages"), post(provider_entry_handler))
            .route(&format!("{prefix}/v1/messages/count_tokens"), post(kiro::count_tokens))
            .route(&format!("{prefix}/v1/responses"), post(provider_entry_handler));
    }
    api
}

async fn provider_entry_handler(
    State(state): State<HttpState>,
    request: Request<Body>,
) -> Response {
    provider::provider_entry(state.provider_state, request).await
}



/// Run the HTTP server until interrupted.
pub async fn serve(config: ServeConfig) -> anyhow::Result<()> {
    provider::liftgate::initialize(config::resolve_request_cache_config(&config.storage)?)?;
    let service_runtime = runtime::LlmAccessRuntime::from_storage_config(&config.storage).await?;
    allocator::collect_process_allocator();
    let cluster_role = match service_runtime.cluster_state() {
        Some(cluster) => Some(cluster.runtime_role().await),
        None => None,
    };
    let background_enabled = background_status_refresh_enabled_with_role(
        config.storage.node_identity.as_ref(),
        cluster_role,
    );
    let shutdown_runtime = service_runtime.clone();
    let admin_config_store = service_runtime.admin_config_store();
    let listener = tokio::net::TcpListener::bind(config.bind_addr)
        .await
        .with_context(|| format!("failed to bind {}", config.bind_addr))?;
    spawn_allocator_collector();
    let global_limiter = global_request_limiter::GlobalRequestLimiter::connect(
        config::resolve_request_cache_config(&config.storage)?,
        admin_config_store.clone(),
    )
    .await?;
    let (app, kiro_cache_simulator, session_persistence, provider_state) =
        router_with_global_limiter(service_runtime.clone(), global_limiter);
    provider_state
        .refusal_book()
        .open(config.storage.usage_journal_dir.clone())
        .await?;
    provider::claude_access::handover::restore(
        &provider_state,
        service_runtime.admin_kiro_account_store().as_ref(),
    )
    .await?;
    let mut status_workers = tokio::task::JoinSet::new();
    #[cfg(unix)]
    if let Err(error) = provider::managed_review::start(
        &provider::managed_review::socket_dir(&config.storage.usage_journal_dir),
        provider_state.clone(),
        &mut status_workers,
    )
    .await
    {
        tracing::error!(%error,"managed keyword matches will fail closed: local reviewer unavailable");
    }
    if background_enabled {
        if provider::claude_access::rotation::configured() {
            status_workers.spawn(provider::claude_access::rotation::run(
                provider_state, service_runtime.admin_kiro_account_store(),
            ));
        }
        status_workers.spawn(llm_access_refresh::run(
            kiro_status::refresh_provider(&service_runtime),
            llm_access_refresh::RefreshSchedulerConfig::from_env(),
        ));
        kiro_latency::spawn_kiro_latency_refresher(
            service_runtime.admin_config_store(),
            service_runtime.kiro_latency_ranker(),
        );
    } else {
        tracing::info!(
            "background provider status refresh is disabled by \
             LLM_ACCESS_BACKGROUND_STATUS_REFRESH_ENABLED"
        );
    }

    if let Some(cache_config) = config::resolve_request_cache_config(&config.storage)? {
        session_persistence.configure(&cache_config)?;
    }
    let snapshot_handle =
        setup_kiro_cache_snapshot(&config.storage, admin_config_store, kiro_cache_simulator).await;
    let app = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
    allocator::collect_process_allocator();
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("llm-access server failed");
    status_workers.shutdown().await;
    if let Some(handle) = snapshot_handle {
        // Bound the final flush so a stuck Valkey cannot block process exit.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), handle.shutdown()).await;
    }
    shutdown_runtime.shutdown_usage_events().await;
    result
}

/// Wire up cross-node Kiro cache snapshot persistence. Returns the periodic
/// task handle when a request cache is configured, restoring the simulator
/// before serving when the feature is enabled. Best-effort throughout: a
/// missing or broken cache simply yields `None`.
async fn setup_kiro_cache_snapshot(
    storage: &StorageConfig,
    admin_config_store: Arc<dyn AdminConfigStore>,
    simulator: Arc<llm_access_kiro::cache_sim::KiroCacheSimulator>,
) -> Option<kiro_cache_snapshot::KiroCacheSnapshotHandle> {
    let cache_config = match config::resolve_request_cache_config(storage) {
        Ok(Some(cache_config)) => cache_config,
        Ok(None) => return None,
        Err(error) => {
            tracing::warn!(%error, "failed to resolve request cache for kiro cache snapshot");
            return None;
        },
    };
    let node_id = storage
        .node_identity
        .as_ref()
        .map(|identity| identity.node_id.clone());
    let store = match kiro_cache_snapshot::KiroCacheSnapshotStore::new(&cache_config, node_id) {
        Ok(store) => store,
        Err(error) => {
            tracing::warn!(%error, "failed to open kiro cache snapshot store");
            return None;
        },
    };
    match admin_config_store.get_admin_runtime_config().await {
        Ok(config) if config.kiro_cache_snapshot_enabled => {
            // Bound the restore so a slow/black-holed Valkey cannot stall
            // startup and health checks: the listener is already bound but not
            // yet serving. On timeout we start empty and the periodic task
            // re-warms on the next tick.
            match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                kiro_cache_snapshot::restore_simulator(&store, &simulator, &config),
            )
            .await
            {
                Ok(outcome) => {
                    tracing::info!(?outcome, "restored kiro cache snapshot from valkey");
                },
                Err(_) => {
                    tracing::warn!("kiro cache snapshot restore timed out; starting empty");
                },
            }
        },
        Ok(_) => {},
        Err(error) => {
            tracing::warn!(%error, "failed to read runtime config for kiro cache snapshot restore");
        },
    }
    Some(kiro_cache_snapshot::spawn(store, simulator, admin_config_store))
}

fn background_status_refresh_enabled_with_role(
    node_identity: Option<&crate::cluster::NodeIdentity>,
    runtime_role: Option<crate::cluster::NodeRuntimeRole>,
) -> bool {
    background_status_refresh_enabled_for_role(
        runtime_role.or_else(|| node_identity.and_then(background_status_refresh_runtime_role)),
        std::env::var("LLM_ACCESS_BACKGROUND_STATUS_REFRESH_ENABLED")
            .ok()
            .as_deref(),
    )
}

fn background_status_refresh_enabled_for_role(
    role: Option<crate::cluster::NodeRuntimeRole>,
    raw: Option<&str>,
) -> bool {
    if matches!(
        role,
        Some(
            crate::cluster::NodeRuntimeRole::EdgeSecondary
                | crate::cluster::NodeRuntimeRole::Degraded
        )
    ) {
        return false;
    }
    background_status_refresh_enabled_from_raw(raw)
}

fn background_status_refresh_enabled_from_raw(raw: Option<&str>) -> bool {
    let Some(raw) = raw else {
        return true;
    };
    !matches!(raw.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no" | "off")
}

fn background_status_refresh_runtime_role(
    node_identity: &crate::cluster::NodeIdentity,
) -> Option<crate::cluster::NodeRuntimeRole> {
    match node_identity.node_class {
        crate::cluster::NodeClass::Core => Some(crate::cluster::NodeRuntimeRole::Primary),
        crate::cluster::NodeClass::Edge => Some(crate::cluster::NodeRuntimeRole::EdgeSecondary),
    }
}

fn spawn_allocator_collector() {
    tokio::spawn(async {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            allocator::collect_process_allocator();
        }
    });
}

/// Shared shutdown trigger for the API and standalone data-plane binaries.
/// systemd sends SIGTERM; Ctrl-C sends SIGINT. Both must drain usage batches.
pub async fn shutdown_signal() {
    let interrupt = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::warn!(%error, "failed to listen for shutdown signal");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            },
            Err(error) => tracing::warn!(%error, "failed to listen for SIGTERM"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! { _ = interrupt => {}, _ = terminate => {} }
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    service: &'static str,
}

#[derive(Serialize)]
struct VersionResponse {
    service: &'static str,
    version: &'static str,
    revision: Option<&'static str>,
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "llm-access",
    })
}

/// Liveness is always ok. Dispatch stats are included when the replica is
/// attached so operators can see layer fills without the admin UI.
async fn readyz() -> axum::response::Response {
    use axum::response::IntoResponse;
    use llm_access_store::local_dispatch_cache::LocalDispatchCache;
    match LocalDispatchCache::live() {
        None => Json(serde_json::json!({
            "status": "ok",
            "service": "llm-access",
            "dispatch_cache": "detached",
        }))
        .into_response(),
        Some(cache) => {
            let stats = cache.stats();
            Json(serde_json::json!({
                "status": "ok",
                "service": "llm-access",
                "hydrated": stats.hydrated,
                "algorithm": stats.algorithm,
                "estimated_bytes": stats.estimated_bytes,
                "max_bytes": stats.max_bytes,
                "routing_lag_ms": stats.routing_lag_ms,
                "routing_errors": stats.kiro_routing_errors
                    .saturating_add(stats.anthropic_routing_errors),
                "auth_hits": stats.auth_hits,
                "auth_misses": stats.auth_misses,
                "valkey_fills": stats.valkey_fills,
                "postgres_fills": stats.postgres_fills,
                "inventory_lists_local": stats.inventory_lists_local,
                "inventory_lists_valkey": stats.inventory_lists_valkey,
                "inventory_lists_postgres": stats.inventory_lists_postgres,
                "last_fill_layer": stats.last_fill_layer,
                "hydrate_skips": stats.hydrate_skips,
                "last_hydrate_source": stats.last_hydrate_source,
                "last_hydrate_error": stats.last_hydrate_error,
            }))
            .into_response()
        },
    }
}

async fn version() -> Json<VersionResponse> {
    Json(VersionResponse {
        service: "llm-access",
        version: env!("CARGO_PKG_VERSION"),
        revision: option_env!("LLM_ACCESS_BUILD_REVISION"),
    })
}

#[cfg(test)]
#[allow(
    clippy::await_holding_lock,
    reason = "router tests serialize process-wide support and Kiro upstream env var overrides"
)]
mod tests {
    use std::{
        net::SocketAddr,
        sync::{Arc, Mutex},
    };

    use axum::{
        body::{to_bytes, Body},
        extract::connect_info::ConnectInfo,
        http::{header, Request, StatusCode},
    };
    use llm_access_core::store::AuthenticatedKey;
    use tower::util::ServiceExt;

    static SUPPORT_ENV_LOCK: Mutex<()> = Mutex::new(());

    #[derive(Default)]
    pub(crate) struct EmptyStore;

    impl llm_access_core::store::native::ControlStore for EmptyStore {
        async fn authenticate_bearer_secret(
            &self,
            _secret: &str,
        ) -> anyhow::Result<Option<AuthenticatedKey>> {
            Ok(None)
        }

        async fn apply_usage_rollup(
            &self,
            _event: &llm_access_core::usage::UsageEvent,
        ) -> anyhow::Result<()> {
            Ok(())
        }


        async fn record_anthropic_upstream_channel_usage(
            &self,
            _channel_name: &str,
            _delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn test_router() -> axum::Router {
        let runtime = crate::runtime::LlmAccessRuntime::new(Arc::new(EmptyStore));
        super::router(runtime)
    }

    #[tokio::test]
    async fn inference_rejections_do_not_poll_unauthorized_or_rate_limited_bodies() {
        let runtime = crate::runtime::LlmAccessRuntime::new(Arc::new(EmptyStore));
        let limiter = crate::global_request_limiter::GlobalRequestLimiter::local(
            runtime.admin_config_store(),
        );
        for _ in 0..240 {
            limiter.admit().await.expect("fill admission budget");
        }
        let (app, _, _, _) = super::router_with_global_limiter(runtime, limiter);
        for path in llm_access_core::routes::PUBLIC_PROVIDER_ROUTES
            .iter()
            .map(|route| route.path)
            .filter(|path| path.ends_with("/messages") || path.ends_with("/responses"))
        {
            let stream = futures_util::stream::poll_fn(
                |_| -> std::task::Poll<Option<Result<axum::body::Bytes, std::io::Error>>> {
                    panic!("a rejected request must not poll its body")
                },
            );
            let response = app
                .clone()
                .oneshot(
                    Request::post(path)
                        .header("content-length", 80 * 1024 * 1024)
                        .body(Body::from_stream(stream))
                        .expect("request"),
                )
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
            to_bytes(response.into_body(), 4096).await.expect("body");
        }
        for path in ["/healthz", "/admin/llm-gateway/moderation/keywords?limit=1"] {
            let response = app
                .clone()
                .oneshot(
                    Request::get(path)
                        .header(header::HOST, "localhost")
                        .extension(ConnectInfo(
                            "127.0.0.1:12345".parse::<SocketAddr>().expect("loopback"),
                        ))
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::OK, "management stays accessible: {path}");
        }
    }

    #[test]
    fn background_status_refresh_env_defaults_to_enabled() {
        assert!(super::background_status_refresh_enabled_for_role(None, None));
        assert!(super::background_status_refresh_enabled_for_role(None, Some("1")));
        assert!(super::background_status_refresh_enabled_for_role(None, Some("true")));
    }

    #[test]
    fn background_status_refresh_env_accepts_false_values() {
        assert!(!super::background_status_refresh_enabled_for_role(None, Some("0")));
        assert!(!super::background_status_refresh_enabled_for_role(None, Some("false")));
        assert!(!super::background_status_refresh_enabled_for_role(None, Some(" OFF ")));
    }

    #[test]
    fn background_status_refresh_requires_primary_runtime_role() {
        assert!(super::background_status_refresh_enabled_for_role(
            Some(crate::cluster::NodeRuntimeRole::Primary),
            Some("1")
        ));
        assert!(!super::background_status_refresh_enabled_for_role(
            Some(crate::cluster::NodeRuntimeRole::EdgeSecondary),
            Some("1")
        ));
        assert!(!super::background_status_refresh_enabled_for_role(
            Some(crate::cluster::NodeRuntimeRole::Degraded),
            Some("1")
        ));
    }

    #[tokio::test]
    async fn router_answers_llm_gateway_cors_preflight() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/api/llm-gateway/access")
                    .header(header::ORIGIN, "https://acking-you.github.io")
                    .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
                    .header(
                        header::ACCESS_CONTROL_REQUEST_HEADERS,
                        "x-sf-client,x-sf-page,cache-control,pragma",
                    )
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert!(response
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN));
        assert!(response
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_HEADERS));
    }


    #[tokio::test]
    async fn removed_provider_endpoints_have_no_handler() {
        for path in [
            "/v1/chat/completions",
            "/v1/images/generations",
            "/v1/responses/compact",
            "/api/llm-gateway/account-contribution-requests/submit",
        ] {
            let response = test_router()
                .oneshot(Request::post(path).body(Body::empty()).expect("request"))
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn router_attaches_request_and_trace_headers() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .header("x-request-id", "req-existing")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("x-request-id"),
            Some(&header::HeaderValue::from_static("req-existing"))
        );
        let trace_id = response
            .headers()
            .get("x-trace-id")
            .and_then(|value| value.to_str().ok())
            .expect("trace header");
        assert!(trace_id.starts_with("trace-"));
    }

    #[tokio::test]
    async fn public_kiro_bases_share_discovery_and_token_counting() {
        let app = test_router();
        for prefix in llm_access_core::routes::KIRO_API_PREFIXES {
            let response = app
                .clone()
                .oneshot(
                    Request::get(format!("{prefix}/v1/models"))
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("models");
            assert_eq!(response.status(), StatusCode::OK, "{prefix}");
            let body = to_bytes(response.into_body(), 1 << 20).await.expect("body");
            let models: serde_json::Value = serde_json::from_slice(&body).expect("model list");
            assert_eq!(models["object"], "list");
            assert!(models["data"]
                .as_array()
                .expect("models")
                .iter()
                .any(|model| model["id"] == "claude-sonnet-4-6"));
            let response = app.clone()
                .oneshot(Request::post(format!("{prefix}/v1/messages/count_tokens"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hello"}]}"#))
                    .expect("request"))
                .await.expect("count");
            assert_eq!(response.status(), StatusCode::OK, "{prefix}");
            let body = to_bytes(response.into_body(), 4096).await.expect("body");
            let tokens: serde_json::Value = serde_json::from_slice(&body).expect("token count");
            assert!(tokens["input_tokens"]
                .as_u64()
                .is_some_and(|count| count > 0));
        }
    }

    #[tokio::test]
    async fn router_serves_kiro_public_access_without_provider_key() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/kiro-gateway/access")
                    .header(header::HOST, "example.test")
                    .header("x-forwarded-proto", "https")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains(r#""base_url":"https://example.test/api/kiro-gateway""#));
        assert!(body.contains(r#""accounts":[]"#));
    }

    #[tokio::test]
    async fn router_serves_llm_gateway_public_access_without_provider_key() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/llm-gateway/access")
                    .header(header::HOST, "example.test")
                    .header("x-forwarded-proto", "https")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains(r#""base_url":"https://example.test/api/llm-gateway/v1""#));
        assert!(body.contains(r#""model_catalog_path":"/api/kiro-gateway/v1/models""#));
        assert!(body.contains(r#""keys":[]"#));
    }

    #[tokio::test]
    async fn router_serves_llm_gateway_public_page_without_provider_key() {
        let _guard = SUPPORT_ENV_LOCK.lock().expect("support env lock");
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let root = std::env::temp_dir()
            .join(format!("llm-access-public-page-{}-{unique}", std::process::id()));
        std::fs::create_dir_all(&root).expect("create support dir");
        std::fs::write(
            root.join("config.json"),
            r#"{
                "owner_display_name":"StaticFlow",
                "sponsor_title":"Support StaticFlow",
                "sponsor_intro":"Keep the shared LLM pool healthy.",
                "group_name":"StaticFlow Group",
                "qq_group_number":"123456",
                "group_invite_text":"Join the group",
                "payment_email_subject":"Payment instructions",
                "payment_email_signature":"StaticFlow"
            }"#,
        )
        .expect("write support config");
        std::env::set_var("LLM_ACCESS_SUPPORT_DIR", &root);

        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/llm-gateway/public-page")
                    .header(header::HOST, "example.test")
                    .header("x-forwarded-proto", "https")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        std::env::remove_var("LLM_ACCESS_SUPPORT_DIR");
        std::fs::remove_dir_all(&root).expect("cleanup support dir");

        assert_eq!(response.status(), StatusCode::OK);
        let cache_control = response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["access"]["base_url"], "https://example.test/api/llm-gateway/v1");
        assert_eq!(value["access"]["model_catalog_path"], "/api/kiro-gateway/v1/models");
        assert!(value["access"]["keys"].as_array().expect("keys").is_empty());
        assert!(value["sponsors"]["sponsors"]
            .as_array()
            .expect("sponsors")
            .is_empty());
        assert_eq!(cache_control.as_deref(), Some("public, max-age=10, stale-while-revalidate=30"));
    }


    #[tokio::test]
    async fn private_credit_and_chat_routes_require_admin_and_reject_unknown_keys() {
        let app = test_router();
        for (path, local) in [
            ("/admin/kiro-gateway/credit-overview", StatusCode::OK),
            ("/admin/kiro-gateway/chat/keys", StatusCode::OK),
            ("/admin/kiro-gateway/chat/models", StatusCode::FORBIDDEN),
            ("/admin/kiro-gateway/chat/turn", StatusCode::FORBIDDEN),
            ("/admin/llm-gateway/usage/kiro-credits", StatusCode::SERVICE_UNAVAILABLE),
        ] {
            for host in ["localhost", "outside.invalid"] {
                if host == "localhost" && path.contains("/llm-gateway/") {
                    continue;
                }
                let post = path.ends_with("/models") || path.ends_with("/turn");
                let body = if path.ends_with("/models") {
                    r#"{"key_id":"absent"}"#
                } else {
                    r#"{"key_id":"absent","model":"claude","messages":[{"role":"user","content":"demo"}]}"#
                };
                let request = Request::builder()
                    .uri(path)
                    .method(if post { "POST" } else { "GET" })
                    .header(header::HOST, host)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(if post { Body::from(body) } else { Body::empty() })
                    .expect("fixture");
                let reply = app.clone().oneshot(request).await.expect("route");
                if host == "outside.invalid" {
                    assert_eq!(reply.status(), StatusCode::FORBIDDEN, "{path}");
                } else {
                    assert_eq!(reply.status(), local, "{path}");
                    if local == StatusCode::OK {
                        assert!(reply.headers()["cache-control"]
                            .to_str()
                            .expect("policy")
                            .contains("no-store"));
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn kiro_security_brief_is_private_and_never_reports_missing_storage_as_an_empty_day() {
        let router = test_router();
        for (host, query, expected) in [
            ("public.example", "", StatusCode::FORBIDDEN),
            ("localhost", "?day=2999-01-01", StatusCode::BAD_REQUEST),
            ("localhost", "?day=2026-02-30", StatusCode::BAD_REQUEST),
            ("localhost", "?through_id=-1", StatusCode::BAD_REQUEST),
            ("localhost", "?kind=not_an_event", StatusCode::BAD_REQUEST),
            ("localhost", "", StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(format!("/admin/kiro-gateway/security-brief{query}"))
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("brief");
            assert_eq!(response.status(), expected, "{host} {query}");
        }
    }

    #[tokio::test]
    async fn claude_access_is_private_bounded_and_does_not_expose_unconfigured_accounts() {
        let path = "/admin/kiro-gateway/claude-access";
        let router = test_router();
        for (host, status) in
            [("public.example", StatusCode::FORBIDDEN), ("localhost", StatusCode::OK)]
        {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("list");
            assert_eq!(response.status(), status);
            if status == StatusCode::OK {
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
                let body = to_bytes(response.into_body(), 8192).await.expect("body");
                let json: serde_json::Value = serde_json::from_slice(&body).expect("page");
                assert_eq!(json["total"], 0);
                assert_eq!(json["catalog_ttl_seconds"], 180);
                assert_eq!(json["batch_size"], 12);
            }
        }
        for (host, names, status) in [
            ("public.example", vec!["x".to_string()], StatusCode::FORBIDDEN),
            ("localhost", vec![], StatusCode::BAD_REQUEST),
            ("localhost", vec![String::from(" ")], StatusCode::BAD_REQUEST),
            ("localhost", vec![String::from("a"); 2], StatusCode::BAD_REQUEST),
            ("localhost", vec!["a".repeat(513)], StatusCode::BAD_REQUEST),
            ("localhost", (0..13).map(|n| n.to_string()).collect(), StatusCode::BAD_REQUEST),
            ("localhost", vec!["x".repeat(20_000)], StatusCode::PAYLOAD_TOO_LARGE),
            ("localhost", vec!["missing".to_string()], StatusCode::OK),
        ] {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!("{path}/refresh"))
                        .header(header::HOST, host)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(serde_json::json!({"accounts":names}).to_string()))
                        .expect("request"),
                )
                .await
                .expect("refresh");
            assert_eq!(response.status(), status);
            if status == StatusCode::OK {
                let body = to_bytes(response.into_body(), 8192).await.expect("body");
                let json: serde_json::Value = serde_json::from_slice(&body).expect("checks");
                assert_eq!(json["results"][0]["outcome"], "skipped");
            }
        }
    }

    #[tokio::test]
    async fn router_serves_admin_kiro_model_catalog_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/kiro-gateway/model-catalog")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert!(value["sync"].is_null());
        assert_eq!(value["models"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn router_model_catalog_sync_requires_an_available_account() {
        for (uri, status) in [
            ("/admin/kiro-gateway/model-catalog/sync", StatusCode::SERVICE_UNAVAILABLE),
            ("/admin/kiro-gateway/model-catalog/sync?account_name=missing", StatusCode::NOT_FOUND),
        ] {
            let response = test_router()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header(header::HOST, "localhost")
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("response");

            assert_eq!(response.status(), status, "uri={uri}");
        }
    }

    #[tokio::test]
    async fn router_rejects_remote_admin_model_catalog_sync_without_token() {
        for uri in ["/admin/kiro-gateway/model-catalog/sync"] {
            let response = test_router()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header(header::HOST, "ackingliu.top")
                        .header("x-forwarded-for", "198.51.100.10")
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("response");

            assert_eq!(response.status(), StatusCode::FORBIDDEN, "uri={uri}");
        }
    }


    #[tokio::test]
    async fn router_serves_llm_gateway_support_config_without_provider_key() {
        let _guard = SUPPORT_ENV_LOCK.lock().expect("support env lock");
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let root = std::env::temp_dir()
            .join(format!("llm-access-support-config-{}-{unique}", std::process::id()));
        std::fs::create_dir_all(&root).expect("create support dir");
        std::fs::write(
            root.join("config.json"),
            r#"{
                "owner_display_name":"StaticFlow",
                "sponsor_title":"Support StaticFlow",
                "sponsor_intro":"Keep the shared LLM pool healthy.",
                "group_name":"StaticFlow Group",
                "qq_group_number":"123456",
                "group_invite_text":"Join the group",
                "payment_email_subject":"Payment instructions",
                "payment_email_signature":"StaticFlow"
            }"#,
        )
        .expect("write support config");
        std::env::set_var("LLM_ACCESS_SUPPORT_DIR", &root);

        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/llm-gateway/support-config")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        std::env::remove_var("LLM_ACCESS_SUPPORT_DIR");
        std::fs::remove_dir_all(&root).expect("cleanup support dir");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains(r#""sponsor_title":"Support StaticFlow""#));
        assert!(body.contains(r#""qq_group_number":"123456""#));
        assert!(body.contains(r#""alipay_qr_url":"/api/llm-gateway/support-assets/alipay_qr.png""#));
    }


    #[tokio::test]
    async fn router_serves_llm_gateway_sponsors_without_provider_key() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/api/llm-gateway/sponsors")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains(r#""sponsors":[]"#));
    }

    #[tokio::test]
    async fn router_accepts_llm_gateway_token_request_without_provider_key() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/llm-gateway/token-requests/submit")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-real-ip", "198.51.100.10")
                    .body(Body::from(
                        r#"{
                            "requested_quota_billable_limit": 1000,
                            "request_reason": "please issue a test key",
                            "requester_email": "user@example.com",
                            "frontend_page_url": "https://example.test/llm-access"
                        }"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains(r#""request_id":"llmwish-"#));
        assert!(body.contains(r#""status":"pending""#));
    }

    #[tokio::test]
    async fn router_handles_llm_gateway_public_usage_query_without_provider_key() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/llm-gateway/public-usage/query")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"api_key":"missing"}"#))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains("queryable key not found"));
    }

    #[test]
    fn bootstrap_usage_worker_storage_skips_api_auth_and_log_directories() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let root = std::env::temp_dir()
            .join(format!("llm-access-worker-bootstrap-{}-{unique}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create state root");

        let config = crate::config::StorageConfig {
            state_root: root.clone(),
            node_identity: None,
            control_store: crate::config::ControlStoreConfig {
                database_url_env: "LLM_ACCESS_CONTROL_DATABASE_URL".to_string(),
            },
            request_cache: None,
            duckdb: root.join("analytics/usage.duckdb"),
            usage_journal_dir: root.join("usage-journal"),
            duckdb_tiered: None,
            kiro_auths_dir: root.join("auths/kiro"),
            logs_dir: root.join("logs"),
        };

        crate::runtime::validate_usage_worker_state_root(&config)
            .expect("validate usage worker storage");

        assert!(config.usage_journal_dir.is_dir());
        assert!(!config.kiro_auths_dir.exists());
        assert!(!config.logs_dir.exists());

        std::fs::remove_dir_all(&root).expect("cleanup state root");
    }


    #[tokio::test]
    async fn router_serves_admin_runtime_config_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/llm-gateway/config")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["auth_cache_ttl_seconds"], 60);
        assert_eq!(value["max_request_body_bytes"], 8 * 1024 * 1024);
        assert_eq!(value["kiro_prefix_cache_mode"], "prefix_tree");
        assert_eq!(value["kiro_context_usage_min_request_tokens"], 15_000);
    }

    #[tokio::test]
    async fn main_router_does_not_mount_cursor_admin_routes() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/cursor-gateway/accounts")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }



    #[tokio::test]
    async fn router_serves_admin_kiro_cache_stats_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/kiro-gateway/cache-stats")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["mode"], "prefix_tree");
        assert_eq!(value["page_size_tokens"], 64);
        assert_eq!(
            value["prefix_tree"]["max_tokens"],
            llm_access_core::store::DEFAULT_KIRO_PREFIX_CACHE_MAX_TOKENS
        );
        assert_eq!(value["prefix_tree"]["resident_tokens"], 0);
        assert_eq!(value["conversation_anchors"]["entries"], 0);
        assert!(value["generated_at"].as_i64().unwrap_or_default() > 0);
    }

    #[tokio::test]
    async fn router_rejects_remote_admin_runtime_config_without_token() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/llm-gateway/config")
                    .header(header::HOST, "ackingliu.top")
                    .header("x-forwarded-for", "198.51.100.10")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains("Admin endpoint is local-only"));
    }

    #[tokio::test]
    async fn liftgate_recovery_lookup_is_private_read_only_and_requires_a_scoped_reference() {
        let usage = "llm-usage-d697715c-eb46-4c7e-a50d-3828f41d1346";
        let valid = "8a17b99af44d4e798a6eea94d43fb56c";
        for (host, method, id, usage, status) in [
            ("example.org", "GET", valid, usage, StatusCode::FORBIDDEN),
            ("localhost", "POST", valid, usage, StatusCode::METHOD_NOT_ALLOWED),
            ("localhost", "GET", "not-an-id", usage, StatusCode::BAD_REQUEST),
            ("localhost", "GET", valid, "malformed", StatusCode::BAD_REQUEST),
            ("localhost", "GET", valid, usage, StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let mut request = Request::builder()
                .method(method)
                .header(header::HOST, host)
                .uri(format!("/admin/llm-gateway/liftgate-recoveries/{id}?usage_id={usage}"));
            if host != "localhost" {
                request = request.header("x-forwarded-for", "198.51.100.10");
            }
            let res = test_router()
                .oneshot(request.body(Body::empty()).expect("lookup"))
                .await
                .expect("response");
            assert_eq!(res.status(), status);
            if matches!(status, StatusCode::BAD_REQUEST | StatusCode::SERVICE_UNAVAILABLE) {
                assert_eq!(res.headers()[header::CACHE_CONTROL], "no-store");
            }
        }
    }

    #[tokio::test]
    async fn router_keeps_family_mappings_private_and_rejects_invalid_or_stale_edits() {
        use serde_json::{json, Value};

        async fn request(host: &str, body: Option<Value>) -> (StatusCode, Value) {
            let (method, path) = if body.is_some() {
                ("POST", "/admin/llm-gateway/fallback-model-mappings")
            } else {
                ("GET", "/admin/llm-gateway/fallback-services")
            };
            let mut req = Request::builder()
                .method(method)
                .uri(path)
                .header(header::HOST, host)
                .header(header::CONTENT_TYPE, "application/json");
            if host != "localhost" {
                req = req.header("x-forwarded-for", "198.51.100.10");
            }
            let response = test_router()
                .oneshot(
                    req.body(body.map_or_else(Body::empty, |data| Body::from(data.to_string())))
                        .expect("admin request"),
                )
                .await
                .expect("admin response");
            let status = response.status();
            if status.is_success() {
                assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            }
            let bytes = to_bytes(response.into_body(), 128 * 1024)
                .await
                .expect("bounded response");
            (status, serde_json::from_slice(&bytes).expect("admin JSON"))
        }

        let rules = json!([{"destination":"liftgate-claude-code","family":"gpt-sol","target":"latest:haiku"}]);
        let update = json!({"previous":[], "mappings":rules});
        for body in [None, Some(update.clone())] {
            assert_eq!(request("example.org", body).await.0, StatusCode::FORBIDDEN);
        }
        let (status, inventory) = request("localhost", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(inventory["model_mappings"], json!([]));
        assert_eq!(inventory["liftgate"]["catalog"]["defaults"]["fable"], "latest:opus");
        assert_eq!(inventory["liftgate"]["content_only"], true);
        assert_eq!(inventory["families"], json!(llm_access_core::store::ModelFamily::ALL));
        let (status, saved) = request("localhost", Some(update.clone())).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(saved["model_mappings"], rules);
        let reversed = json!({"previous":rules, "mappings":[]});
        assert_eq!(request("localhost", Some(reversed)).await.0, StatusCode::CONFLICT);
        let mut invalid = update;
        invalid["mappings"][0]["target"] = json!("gpt-5");
        assert_eq!(request("localhost", Some(invalid)).await.0, StatusCode::BAD_REQUEST);
        let (status, noop) =
            request("localhost", Some(json!({"previous":[], "mappings":[]}))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(noop, inventory);
    }

    #[tokio::test]
    async fn router_updates_admin_runtime_config_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/admin/llm-gateway/config")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{
                            "auth_cache_ttl_seconds": 120,
                            "max_request_body_bytes": 2097152,
                            "kiro_prefix_cache_mode": "formula",
                            "kiro_context_usage_min_request_tokens": 12345
                        }"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["auth_cache_ttl_seconds"], 120);
        assert_eq!(value["max_request_body_bytes"], 2 * 1024 * 1024);
        assert_eq!(value["kiro_prefix_cache_mode"], "formula");
        assert_eq!(value["kiro_context_usage_min_request_tokens"], 12_345);
    }

    #[tokio::test]
    async fn router_lists_admin_llm_gateway_keys_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/kiro-gateway/keys")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["auth_cache_ttl_seconds"], 60);
        assert_eq!(value["keys"].as_array().expect("keys array").len(), 0);
        assert_eq!(value["total"], 0);
        assert_eq!(value["limit"], 50);
        assert_eq!(value["offset"], 0);
        assert_eq!(value["has_more"], false);
    }

    #[tokio::test]
    async fn router_creates_admin_llm_gateway_key_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/admin/kiro-gateway/keys")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{
                            "name": "external kiro",
                            "quota_billable_limit": 1000,
                            "public_visible": true,
                            "request_max_concurrency": 2,
                            "request_min_start_interval_ms": 50
                        }"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert!(value["id"].as_str().expect("id").starts_with("kiro-key-"));
        assert_eq!(value["name"], "external kiro");
        assert!(value["secret"]
            .as_str()
            .expect("secret")
            .starts_with("sfk_"));
        assert_eq!(value["status"], "active");
        assert_eq!(value["provider_type"], "kiro");
        assert_eq!(value["public_visible"], false);
        assert_eq!(value["quota_billable_limit"], 1000);
        assert_eq!(value["remaining_billable"], 1000);
        assert!(value["request_max_concurrency"].is_null());
        assert!(value["request_min_start_interval_ms"].is_null());
    }

    #[tokio::test]
    async fn router_routes_admin_llm_gateway_key_patch_to_store() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/admin/kiro-gateway/keys/missing")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"name":"patched"}"#))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains("Kiro gateway key not found"));
    }

    #[tokio::test]
    async fn router_routes_admin_llm_gateway_key_delete_to_store() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/admin/kiro-gateway/keys/missing")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains("Kiro gateway key not found"));
    }

    #[tokio::test]
    async fn router_serves_admin_llm_gateway_account_groups_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/kiro-gateway/account-groups")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["groups"].as_array().expect("groups array").len(), 0);
    }

    #[tokio::test]
    async fn router_creates_admin_llm_gateway_account_group_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/admin/kiro-gateway/account-groups")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"name":"pool","account_names":["beta","alpha","alpha"]}"#))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert!(value["id"].as_str().expect("id").starts_with("kiro-group-"));
        assert_eq!(value["provider_type"], "kiro");
        assert_eq!(value["account_names"], serde_json::json!(["alpha", "beta"]));
    }

    #[tokio::test]
    async fn router_serves_admin_llm_gateway_proxy_configs_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/llm-gateway/proxy-configs")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(
            value["proxy_configs"]
                .as_array()
                .expect("proxy configs array")
                .len(),
            0
        );
    }

    #[tokio::test]
    async fn router_creates_admin_llm_gateway_proxy_config_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/admin/llm-gateway/proxy-configs")
                    .header(header::HOST, "localhost")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"name":"hk","proxy_url":"http://127.0.0.1:11111","proxy_username":" u ","proxy_password":" p "}"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert!(value["id"].as_str().expect("id").starts_with("llm-proxy-"));
        assert_eq!(value["name"], "hk");
        assert_eq!(value["proxy_url"], "http://127.0.0.1:11111");
        assert_eq!(value["proxy_username"], "u");
        assert_eq!(value["proxy_password"], "p");
        assert_eq!(value["status"], "active");
    }

    #[tokio::test]
    async fn router_serves_admin_llm_gateway_proxy_bindings_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/llm-gateway/proxy-bindings")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        let bindings = value["bindings"].as_array().expect("bindings array");
        assert!(bindings
            .iter()
            .any(|binding| binding["provider_type"] == "kiro"));
        assert!(bindings
            .iter()
            .any(|binding| binding["provider_type"] == "kiro"));
    }

    #[tokio::test]
    async fn router_serves_admin_llm_gateway_accounts_for_local_request() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .uri("/admin/kiro-gateway/accounts")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["accounts"].as_array().expect("accounts array").len(), 0);
        assert_eq!(value["total"], 0);
        assert_eq!(value["limit"], 50);
        assert_eq!(value["offset"], 0);
        assert_eq!(value["has_more"], false);
    }

    #[tokio::test]
    async fn router_routes_admin_proxy_check_to_store() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/admin/llm-gateway/proxy-configs/missing/check/kiro")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains("LLM gateway proxy config not found"));
    }


    #[tokio::test]
    async fn router_serves_admin_llm_gateway_review_queues_for_local_request() {
        for (path, field) in [
            ("/admin/llm-gateway/token-requests", "requests"),
            ("/admin/llm-gateway/sponsor-requests", "requests"),
        ] {
            let response = test_router()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header(header::HOST, "localhost")
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("response");

            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
            assert_eq!(value["total"], 0, "{path}");
            assert_eq!(value[field].as_array().expect("requests array").len(), 0);
        }
    }

    #[tokio::test]
    async fn router_routes_admin_llm_gateway_review_queue_actions_for_local_request() {
        for path in [
            "/admin/llm-gateway/token-requests/missing/approve-and-issue",
            "/admin/llm-gateway/token-requests/missing/reject",
            "/admin/llm-gateway/sponsor-requests/missing/approve",
        ] {
            let response = test_router()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .header(header::HOST, "localhost")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(r#"{"admin_note":"checked"}"#))
                        .expect("request"),
                )
                .await
                .expect("response");

            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
            assert_eq!(value["code"], 404, "{path}");
        }

        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/admin/llm-gateway/sponsor-requests/missing")
                    .header(header::HOST, "localhost")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("json body");
        assert_eq!(value["code"], 404);
    }




    #[tokio::test]
    async fn router_accepts_llm_gateway_sponsor_request_without_provider_key() {
        let response = test_router()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/llm-gateway/sponsor-requests/submit")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-real-ip", "198.51.100.12")
                    .body(Body::from(
                        r#"{
                            "requester_email": "user@example.com",
                            "sponsor_message": "thanks",
                            "display_name": "Example Sponsor",
                            "github_id": "acking-you",
                            "frontend_page_url": "https://example.test/llm-access"
                        }"#,
                    ))
                    .expect("request"),
            )
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(body.to_vec()).expect("utf8 body");
        assert!(body.contains(r#""request_id":"llmsponsor-"#));
        assert!(body.contains(r#""status":"submitted""#));
        assert!(body.contains(r#""payment_email_sent":false"#));
    }
}

/// Shared managed data-plane policy and runtime primitives.
pub mod managed_data_plane;
