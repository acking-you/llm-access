//! Standalone OAuth manager with an embedded web UI.

use std::net::SocketAddr;

use clap::Parser;
use llm_access_oauth::server::{self, GatewayClient, ServerConfig};

#[derive(Parser)]
#[command(
    version,
    about = "Manage Codex, Cursor, Grok and Antigravity OAuth logins for llm-access"
)]
struct Args {
    /// HTTP listener; access requires the startup URL's session secret.
    #[arg(long, default_value = "127.0.0.1:19194")]
    bind: SocketAddr,
    /// Main llm-access admin origin, reachable from this process.
    #[arg(long, env = "LLM_OAUTH_CODEX_ADMIN_URL", default_value = "http://127.0.0.1:19182")]
    codex_admin_url: String,
    /// Cursor/Grok admin origin, reachable from this process.
    #[arg(long, env = "LLM_OAUTH_CURSOR_ADMIN_URL", default_value = "http://127.0.0.1:19183")]
    cursor_admin_url: String,
    /// Standalone Antigravity gateway origin, reachable from this process.
    #[arg(long, env = "LLM_OAUTH_ANTIGRAVITY_ADMIN_URL", default_value = "http://127.0.0.1:19095")]
    antigravity_admin_url: String,
    /// Browser URL of the llm-access account console.
    #[arg(long, default_value = "http://127.0.0.1:19191")]
    console_url: String,
    /// Public HTTPS origin when running behind a reverse proxy.
    #[arg(long)]
    public_origin: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let admin_token = std::env::var("LLM_ACCESS_ADMIN_TOKEN").ok();
    let gateway = GatewayClient::new_with_antigravity(
        &args.codex_admin_url,
        &args.cursor_admin_url,
        &args.antigravity_admin_url,
        admin_token,
    )?;
    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    let config = ServerConfig::new(listener.local_addr()?, args.public_origin, args.console_url)?;
    let (router, launch_url) = server::application(config, gateway)?;
    println!("Open {launch_url}");
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
