//! Cursor/Grok data-plane process backed by the shared llm-access control
//! plane.

use std::{sync::Arc, time::Duration};

use anyhow::Context;
use clap::Parser;
use llm_access::{
    moderation::ModerationGate, provider::RequestLimiter, usage_journal::JournalUsageEventSink,
};
use llm_access_core::{
    rpm_limiter::RpmLimiter,
    store::{
        AdminAccountGroupStore, AdminAccountUsageStore, AdminConfigStore, AdminCursorAccountStore,
        AdminKeyStore, AdminModerationStore, ControlStore, ProviderRouteStore,
    },
};
use llm_access_cursor::{
    config::{Cli, Command, ServeConfig},
    journal_bridge, AppState,
};
use llm_access_cursor_protocol::monitor::MonitorHandle;
use llm_access_store::postgres::PostgresControlRepository;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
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
    let repository = Arc::new(
        PostgresControlRepository::connect_without_migrations(&database_url, None)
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
    tokio::spawn(journal_bridge::pump_completed_requests(completions, Arc::clone(&usage_journal)));

    let admin = llm_access::CursorAdminState::new(
        repository.clone() as Arc<dyn AdminConfigStore>,
        repository.clone() as Arc<dyn AdminKeyStore>,
        repository.clone() as Arc<dyn AdminAccountGroupStore>,
        repository.clone() as Arc<dyn AdminAccountUsageStore>,
        repository.clone() as Arc<dyn AdminCursorAccountStore>,
    );
    let state = AppState {
        admin,
        control_store: repository.clone() as Arc<dyn ControlStore>,
        route_store: repository.clone() as Arc<dyn ProviderRouteStore>,
        account_store: repository.clone() as Arc<dyn AdminCursorAccountStore>,
        request_limiter: Arc::new(RequestLimiter::default()),
        rpm_limiter: Arc::new(RpmLimiter::default()),
        moderation,
        monitor,
    };
    let listener = TcpListener::bind(config.bind)
        .await
        .with_context(|| format!("bind llm-access-cursor on {}", config.bind))?;
    tracing::info!(
        bind = %config.bind,
        protocol = "cursor-agent-run",
        "llm-access Cursor/Grok data plane listening"
    );
    axum::serve(listener, llm_access_cursor::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serve llm-access-cursor")
}

async fn shutdown_signal() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::error!(%error, "failed to install Cursor shutdown signal");
    }
}
