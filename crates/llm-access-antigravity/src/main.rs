//! Standalone Antigravity data plane using the shared Cursor-compatible stack.
use clap::Parser;
use llm_access_cursor::{
    config::{Cli, Command},
    service,
};

#[global_allocator]
static GLOBAL_ALLOCATOR: better_mimalloc_rs::MiMalloc = better_mimalloc_rs::MiMalloc;

fn main() -> anyhow::Result<()> {
    llm_access::allocator::configure_process_allocator_for_low_rss();
    run()
}

#[tokio::main]
async fn run() -> anyhow::Result<()> {
    let _guards = llm_access_support::runtime_logging::init_runtime_logging(
        "llm-access-antigravity",
        "warn,llm_access_cursor=info,llm_access_cursor_protocol=info",
    )?;
    let explicit_bind = std::env::args_os().any(|arg| arg == "--bind");
    match Cli::parse().command {
        Command::Serve(mut config) => {
            // Keep the standalone Antigravity process independently
            // deployable beside the Cursor gateway. Operators can still
            // override this with the shared `--bind` flag.
            if !explicit_bind {
                config.bind = "127.0.0.1:19095".parse().expect("valid Antigravity bind");
            }
            service::serve_with_profile(
                config,
                llm_access::oauth::OAuthAdminPlane::Antigravity,
                service::GatewayProfile::Antigravity,
            )
            .await
        },
    }
}
