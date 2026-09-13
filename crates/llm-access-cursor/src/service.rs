//! Shared Cursor/Antigravity data-plane bootstrap.
use std::{sync::Arc, time::Duration};

use anyhow::Context;
use llm_access::{
    moderation::ModerationGate, provider::RequestLimiter, rollup_backlog::UsageRollupBacklog,
    usage_journal::JournalUsageEventSink,
};
use llm_access_core::{
    rpm_limiter::RpmLimiter,
    store::{
        AdminAccountGroupStore, AdminAccountUsageStore, AdminConfigStore, AdminCursorAccountStore,
        AdminKeyStore, AdminModerationStore, ProviderRouteStore, UsageRollupBatchSink,
    },
};
use llm_access_cursor_protocol::{monitor::MonitorHandle, registry::Registry};
use llm_access_store::postgres::PostgresControlRepository;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

use crate::{
    AppState,
    config::ServeConfig,
    dispatch_snapshot::{CursorDispatchCache, CursorDispatchSource, MIN_REFRESH_INTERVAL},
    journal_bridge,
};

/// Provider set owned by one data-plane process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayProfile {
    /// Cursor, Grok, and Grok Bot transports.
    Cursor,
    /// Google Antigravity transport only.
    Antigravity,
}

impl GatewayProfile {
    fn allowed_upstreams(self) -> &'static [llm_access_core::store::CursorUpstream] {
        match self {
            Self::Cursor => &[
                llm_access_core::store::CursorUpstream::Cursor,
                llm_access_core::store::CursorUpstream::Grok,
                llm_access_core::store::CursorUpstream::GrokBot,
            ],
            Self::Antigravity => &[llm_access_core::store::CursorUpstream::Antigravity],
        }
    }
}

/// Start the shared managed data plane with the selected OAuth administration
/// namespace.
pub async fn serve(
    config: ServeConfig,
    oauth_plane: llm_access::oauth::OAuthAdminPlane,
) -> anyhow::Result<()> {
    serve_with_profile(config, oauth_plane, GatewayProfile::Cursor).await
}

/// Start a data plane scoped to one provider family.
pub async fn serve_with_profile(
    config: ServeConfig,
    oauth_plane: llm_access::oauth::OAuthAdminPlane,
    profile: GatewayProfile,
) -> anyhow::Result<()> {
    let allowed_upstreams = profile.allowed_upstreams();
    std::fs::create_dir_all(&config.state_root)
        .with_context(|| format!("create Cursor state root `{}`", config.state_root.display()))?;
    let journal_dir = config.journal_dir();
    std::fs::create_dir_all(&journal_dir)
        .with_context(|| format!("create shared usage journal `{}`", journal_dir.display()))?;

    let database_url =
        std::env::var(&config.postgres_control_database_url_env).with_context(|| {
            format!("missing control database env `{}`", config.postgres_control_database_url_env)
        })?;
    let request_cache = match std::env::var(&config.request_cache_url_env) {
        Ok(url) => Some(llm_access_store::request_cache::RequestCacheConfig {
            url,
            key_prefix: config.request_cache_key_prefix.clone(),
        }),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let repository = Arc::new(
        PostgresControlRepository::connect_without_migrations(&database_url, request_cache.clone())
            .await
            .context("connect shared Postgres control repository")?,
    );
    repository
        .verify_cursor_account_schema()
        .await
        .context("verify shared Cursor account schema")?;
    let runtime_config = repository
        .get_admin_runtime_config()
        .await
        .context("load shared runtime configuration")?;
    let moderation_fallback_key_digest =
        (!runtime_config.moderation_fallback_api_key.trim().is_empty()).then(|| {
            Sha256::digest(runtime_config.moderation_fallback_api_key.trim().as_bytes()).into()
        });

    let moderation_store: Arc<dyn AdminModerationStore> = repository.clone();
    let moderation = ModerationGate::new(moderation_store);
    moderation
        .reload()
        .await
        .context("load shared moderation snapshot")?;
    tokio::spawn(Arc::clone(&moderation).run_refresh_loop());

    let usage_journal = Arc::new(
        JournalUsageEventSink::open(journal_dir, &runtime_config)
            .context("open shared usage journal")?,
    );
    // The raw-event journal is intentionally shared with the main API, but
    // each process needs its own rollup writer/claim namespace so concurrent
    // sequence allocation and replay cannot race.
    let rollup_backlog =
        UsageRollupBacklog::open(config.journal_dir().join("cursor"), &runtime_config)
            .context("open Cursor usage rollup backlog")?;
    tokio::spawn({
        let journal = Arc::clone(&usage_journal);
        async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                journal.maintain();
            }
        }
    });

    let (monitor, completions) = MonitorHandle::with_completion_channel();

    let dispatch = CursorDispatchCache::initialize(CursorDispatchSource::new_for_upstreams(
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn ProviderRouteStore>,
        repository.clone() as Arc<dyn AdminCursorAccountStore>,
        allowed_upstreams,
    ))
    .await
    .context("load initial local Cursor dispatch snapshot")?;
    tokio::spawn(journal_bridge::pump_completed_requests(
        completions,
        Arc::clone(&usage_journal),
        repository.clone() as Arc<dyn UsageRollupBatchSink>,
        Arc::clone(&dispatch),
        rollup_backlog,
    ));
    let refresh_interval =
        Duration::from_secs(config.refresh_interval_seconds).max(MIN_REFRESH_INTERVAL);
    let account_store = repository.clone() as Arc<dyn AdminCursorAccountStore>;

    let admin_scope = match profile {
        GatewayProfile::Cursor => llm_access::ManagedAccountScope::Cursor,
        GatewayProfile::Antigravity => llm_access::ManagedAccountScope::Antigravity,
    };
    let admin = llm_access::ManagedAccountAdminState::new(
        repository.clone() as Arc<dyn AdminConfigStore>,
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn AdminAccountGroupStore>,
        repository.clone() as Arc<dyn AdminAccountUsageStore>,
        repository.clone() as Arc<dyn AdminCursorAccountStore>,
    )
    .with_scope(admin_scope);
    let admin = admin.with_grok_reset_store(repository.clone());
    let grok_resets = admin.grok_reset_service();
    if profile == GatewayProfile::Cursor {
        tokio::spawn(run_grok_auto_reset_loop(
            Arc::clone(&account_store),
            Arc::clone(&grok_resets),
        ));
    }
    let credential_refresher = admin.credential_refresher();
    tokio::spawn(run_account_snapshot_refresh_loop(
        grok_resets,
        Arc::clone(&account_store),
        Arc::clone(&credential_refresher),
        Arc::clone(&dispatch),
        refresh_interval,
        allowed_upstreams,
    ));
    let global_request_limiter = llm_access::global_request_limiter::GlobalRequestLimiter::connect(
        request_cache,
        repository.clone(),
    )
    .await?;
    let state = AppState {
        global_request_limiter,
        admin,
        dispatch,
        credential_refresher,
        request_limiter: Arc::new(RequestLimiter::default()),
        rpm_limiter: Arc::new(RpmLimiter::default()),
        moderation,
        moderation_fallback_key_digest,
        monitor,
    };
    llm_access::allocator::collect_process_allocator();
    let listener = TcpListener::bind(config.bind)
        .await
        .with_context(|| format!("bind llm-access data-plane on {}", config.bind))?;
    tracing::info!(
        bind = %config.bind,
        protocol = "managed-cursor-compatible",
        "llm-access Cursor/Grok data plane listening"
    );
    let oauth = llm_access::oauth::router(Arc::clone(&repository), oauth_plane);
    axum::serve(
        listener,
        crate::http::router_with_registry(
            state,
            oauth,
            Arc::new(match profile {
                GatewayProfile::Cursor => Registry::new(),
                GatewayProfile::Antigravity => Registry::antigravity_only(),
            }),
            profile == GatewayProfile::Cursor,
            profile == GatewayProfile::Antigravity,
        )
        .into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .context("serve llm-access-cursor")
}

async fn run_grok_auto_reset_loop(
    accounts: Arc<dyn AdminCursorAccountStore>,
    resets: Arc<llm_access::grok_reset_credit::GrokResetService>,
) {
    // The general catalog/snapshot loop runs every 30 minutes. Low-allowance
    // reset policies need a separate cadence without polling other providers.
    loop {
        if !llm_access_cursor_protocol::grok_reset::grok_reset_status()
            .await
            .is_available()
        {
            // Process configuration is immutable; a failed solver is never
            // probed again by this timer. Normal account maintenance continues.
            return;
        }
        let accounts = match accounts.list_admin_cursor_accounts().await {
            Ok(accounts) => accounts,
            Err(error) => {
                tracing::warn!(%error, "failed to load Grok automatic reset policies");
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            },
        };
        for account in accounts.into_iter().filter(|account| {
            account.upstream_provider == llm_access_core::store::CursorUpstream::Grok
                && account.status == "active"
                && account.auto_reset_rate_limit_enabled
        }) {
            if !llm_access_cursor_protocol::grok_reset::grok_reset_status()
                .await
                .is_available()
            {
                return;
            }
            if let Err(error) = resets.refresh(&account.name, true).await {
                tracing::warn!(account_name = %account.name, %error, "Grok automatic reset check failed");
            }
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}

async fn run_account_snapshot_refresh_loop(
    grok_resets: Arc<llm_access::grok_reset_credit::GrokResetService>,
    accounts: Arc<dyn AdminCursorAccountStore>,
    credential_refresher: Arc<llm_access::cursor_credential_refresh::CursorCredentialRefresher>,
    dispatch: Arc<CursorDispatchCache>,
    interval: Duration,
    allowed_upstreams: &'static [llm_access_core::store::CursorUpstream],
) {
    loop {
        tokio::time::sleep(interval).await;
        let report = match llm_access::cursor_snapshot_refresh::refresh_active_accounts_for(
            accounts.as_ref(),
            credential_refresher.as_ref(),
            Some(grok_resets.as_ref()),
            allowed_upstreams,
        )
        .await
        {
            Ok(report) => report,
            Err(error) => {
                tracing::warn!(%error, "failed to list accounts for Cursor snapshot refresh");
                continue;
            },
        };
        match dispatch.refresh_now().await {
            Ok(stats) => tracing::info!(
                attempted_accounts = report.attempted,
                refreshed_accounts = report.refreshed,
                failed_accounts = report.failed,
                dispatch_generation = stats.generation,
                advertised_models = stats.model_count,
                "completed Cursor/Grok account maintenance pass"
            ),
            Err(error) => tracing::warn!(
                %error,
                attempted_accounts = report.attempted,
                refreshed_accounts = report.refreshed,
                failed_accounts = report.failed,
                "account snapshots refreshed but Cursor dispatch rebuild failed; retaining last-good view"
            ),
        }
    }
}

async fn shutdown_signal() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::error!(%error, "failed to install Cursor shutdown signal");
    }
}
