//! Cursor/Grok data-plane process backed by the shared llm-access control
//! plane.

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use clap::Parser;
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
use llm_access_cursor::{
    config::{Cli, Command, ServeConfig},
    dispatch_snapshot::{CursorDispatchCache, CursorDispatchSource, MIN_REFRESH_INTERVAL},
    journal_bridge, AppState,
};
use llm_access_cursor_protocol::monitor::MonitorHandle;
use llm_access_store::postgres::PostgresControlRepository;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

#[global_allocator]
static GLOBAL_ALLOCATOR: better_mimalloc_rs::MiMalloc = better_mimalloc_rs::MiMalloc;

fn main() -> anyhow::Result<()> {
    // Configure before Tokio creates worker threads or loads moderation and
    // dispatch snapshots; glibc retained those transient allocations in arenas.
    llm_access::allocator::configure_process_allocator_for_low_rss();
    run()
}

#[tokio::main]
async fn run() -> anyhow::Result<()> {
    let _guards = llm_access_support::runtime_logging::init_runtime_logging(
        "llm-access-cursor",
        "warn,llm_access_cursor=info,llm_access_cursor_protocol=info",
    )?;
    match Cli::parse().command {
        Command::Serve(config) => serve(config).await,
    }
}

async fn serve(config: ServeConfig) -> anyhow::Result<()> {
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

    let dispatch = CursorDispatchCache::initialize(CursorDispatchSource::new(
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn ProviderRouteStore>,
        repository.clone() as Arc<dyn AdminCursorAccountStore>,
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

    let admin = llm_access::CursorAdminState::new(
        repository.clone() as Arc<dyn AdminConfigStore>,
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn AdminAccountGroupStore>,
        repository.clone() as Arc<dyn AdminAccountUsageStore>,
        repository.clone() as Arc<dyn AdminCursorAccountStore>,
    );
    let admin = admin.with_grok_reset_store(repository.clone());
    let grok_resets = admin.grok_reset_service();
    tokio::spawn(run_grok_auto_reset_loop(Arc::clone(&account_store), Arc::clone(&grok_resets)));
    let credential_refresher = admin.credential_refresher();
    tokio::spawn(run_account_snapshot_refresh_loop(
        grok_resets,
        Arc::clone(&account_store),
        Arc::clone(&credential_refresher),
        Arc::clone(&dispatch),
        refresh_interval,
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
        .with_context(|| format!("bind llm-access-cursor on {}", config.bind))?;
    tracing::info!(
        bind = %config.bind,
        protocol = "cursor-agent-run",
        "llm-access Cursor/Grok data plane listening"
    );
    let oauth = llm_access::oauth::router(repository, llm_access::oauth::OAuthAdminPlane::Cursor);
    axum::serve(
        listener,
        llm_access_cursor::http::router_with_admin(state, oauth)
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
) {
    loop {
        tokio::time::sleep(interval).await;
        let report = match llm_access::cursor_snapshot_refresh::refresh_active_accounts(
            accounts.as_ref(),
            credential_refresher.as_ref(),
            Some(grok_resets.as_ref()),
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
