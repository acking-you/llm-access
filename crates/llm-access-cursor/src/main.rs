//! Standalone Cursor Anthropic Messages adapter (Cursor AgentService/Run).

use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use llm_access_cursor::{
    account_pool::PostgresCursorAccountRegistry,
    config::{Cli, Command, ServeConfig},
    journal_bridge,
    limit::CursorLimiter,
    usage::CursorUsageJournal,
    AppState,
};
use llm_access_cursor_protocol::{
    monitor::MonitorHandle, providers,
    providers::cursor::account_registry::install_cursor_account_registry,
};
use llm_access_store::postgres::PostgresControlRepository;
use tokio::{net::TcpListener, sync::RwLock};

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
    std::fs::create_dir_all(&config.state_root)?;
    std::fs::create_dir_all(config.journal_dir())?;
    let _ = config.auth_token()?;

    let database_url =
        std::env::var(&config.postgres_control_database_url_env).with_context(|| {
            format!("missing control database env `{}`", config.postgres_control_database_url_env)
        })?;
    let control = Arc::new(
        PostgresControlRepository::connect_without_migrations(&database_url, None)
            .await
            .context("connect postgres control repository")?,
    );
    control
        .verify_cursor_acp_schema()
        .await
        .context("verify cursor runtime schema")?;
    control
        .verify_cursor_account_schema()
        .await
        .context("verify Cursor account-pool schema")?;
    let pool = Arc::new(PostgresCursorAccountRegistry::new(database_url.clone()));
    install_cursor_account_registry(pool.clone());
    match pool.seed_from_cli_if_empty() {
        Ok(true) => tracing::info!("seeded Cursor account pool from local CLI auth"),
        Ok(false) => {},
        Err(error) => tracing::warn!(%error, "failed to seed Cursor account pool"),
    }
    let runtime = control
        .load_cursor_acp_runtime()
        .await
        .context("load cursor runtime")?
        .clamped();

    let monitor = MonitorHandle::new(200);
    let journal = Arc::new(CursorUsageJournal::open(config.journal_dir(), true)?);
    tokio::spawn(journal_bridge::pump_completed_requests(monitor.clone(), Arc::clone(&journal)));
    tokio::spawn(providers::cursor::usage::poll_cursor_account_usage(monitor.clone()));
    tokio::spawn(async {
        providers::cursor::usage::poll_cursor_sand_usage_evidence().await;
    });
    tokio::spawn(async {
        warmup_cursor_catalog().await;
    });

    let state = AppState {
        config: Arc::new(config.clone()),
        runtime: Arc::new(RwLock::new(runtime)),
        limiter: Arc::new(CursorLimiter::default()),
        journal,
        monitor,
        started: std::time::Instant::now(),
    };
    let app = llm_access_cursor::router(state);
    let listener = TcpListener::bind(config.bind)
        .await
        .with_context(|| format!("bind llm-access-cursor on {}", config.bind))?;
    tracing::info!(
        bind = %config.bind,
        protocol = "cursor-agent-run",
        "llm-access-cursor listening"
    );
    axum::serve(listener, app)
        .await
        .context("serve llm-access-cursor")
}

async fn warmup_cursor_catalog() {
    let auth = tokio::task::spawn_blocking(|| match providers::cursor::auth::load_cursor_auth() {
        Ok(Some(auth)) => Some(auth),
        Ok(None) | Err(_) => providers::cursor::auth::load_cursor_desktop_auth()
            .ok()
            .flatten(),
    })
    .await
    .ok()
    .flatten();
    let Some(auth) = auth else {
        return;
    };
    let client = providers::cursor::client::CursorHttpClient::new();
    let _ = client.fetch_usable_models(&auth.access_token).await;
}
