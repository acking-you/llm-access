//! Command-line entrypoint for the local AI review worker.

use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use anyhow::Context;
use clap::{Parser, Subcommand};
use llm_access_store::postgres::PostgresControlRepository;

use crate::{
    actions::AdminClient,
    api,
    config::{AppConfig, RunRequest},
    db::AiReviewStore,
    model::RigModelAdapter,
    worker::ReviewWorker,
};

/// CLI arguments for the AI moderation review worker.
#[derive(Debug, Parser)]
#[command(name = "llm-access-ai-review")]
#[command(about = "Local AI worker for reviewing llm-access moderation hits")]
pub struct Cli {
    /// Optional env file to load before reading configuration.
    #[arg(long, default_value = "/mnt/llm-access/config/neon.env")]
    env_file: PathBuf,
    /// Command to run.
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the local HTTP API used by the TypeScript console.
    Serve {
        /// Bind address.
        #[arg(long, default_value = "127.0.0.1:19190")]
        bind: SocketAddr,
    },
    /// Run one batch from the CLI and wait for completion.
    Run {
        /// Optional model profile id.
        #[arg(long)]
        model_profile_id: Option<i64>,
        /// Session status filter.
        #[arg(long, default_value = "banned")]
        status: String,
        /// Search filter.
        #[arg(long, default_value = "")]
        search: String,
        /// Maximum sessions to process.
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Do not write review actions or keywords.
        #[arg(long)]
        dry_run: bool,
        /// Reprocess hits already completed by AI review.
        #[arg(long)]
        rerun_reviewed: bool,
    },
}

/// Run the CLI.
pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    load_env_file(&cli.env_file)?;
    let config = app_config_from_env()?;
    match cli.command {
        Command::Serve {
            bind,
        } => api::serve(config, bind).await,
        Command::Run {
            model_profile_id,
            status,
            search,
            limit,
            dry_run,
            rerun_reviewed,
        } => {
            run_batch(config, RunRequest {
                model_profile_id,
                status,
                search,
                limit,
                dry_run,
                rerun_reviewed,
            })
            .await
        },
    }
}

async fn run_batch(config: AppConfig, request: RunRequest) -> anyhow::Result<()> {
    let store = AiReviewStore::connect(&config.database_url).await?;
    let moderation_store = Arc::new(
        PostgresControlRepository::connect_without_migrations(&config.database_url, None).await?,
    );
    let admin_client = AdminClient::new(config.admin_base_url, config.admin_token)?;
    let worker =
        ReviewWorker::new(store, moderation_store, admin_client, Arc::new(RigModelAdapter));
    let run = worker.run_batch(request).await?;
    println!("{}", serde_json::to_string_pretty(&run)?);
    Ok(())
}

fn app_config_from_env() -> anyhow::Result<AppConfig> {
    let database_url = std::env::var("LLM_ACCESS_CONTROL_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .context("LLM_ACCESS_CONTROL_DATABASE_URL or DATABASE_URL must be set")?;
    let admin_base_url = std::env::var("LLM_ACCESS_AI_REVIEW_ADMIN_BASE_URL")
        .or_else(|_| std::env::var("LLM_ACCESS_ADMIN_BASE_URL"))
        .unwrap_or_else(|_| "http://127.0.0.1:19182".to_string());
    let admin_token = std::env::var("LLM_ACCESS_ADMIN_TOKEN")
        .ok()
        .or_else(|| std::env::var("ADMIN_TOKEN").ok())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    Ok(AppConfig {
        database_url,
        admin_base_url,
        admin_token,
    })
}

fn load_env_file(path: &PathBuf) -> anyhow::Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("read env file `{}`", path.display()))?;
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || !line.contains('=') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .expect("line contains equals after contains check");
        let key = key.trim();
        if key.is_empty() || std::env::var_os(key).is_some() {
            continue;
        }
        let value = value.trim().trim_matches('"').trim_matches('\'');
        std::env::set_var(key, value);
    }
    Ok(())
}
