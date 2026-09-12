//! Cursor/Grok data-plane process backed by the shared llm-access control
//! plane.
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
        "llm-access-cursor",
        "warn,llm_access_cursor=info,llm_access_cursor_protocol=info",
    )?;
    match Cli::parse().command {
        Command::Serve(config) => {
            service::serve(config, llm_access::oauth::OAuthAdminPlane::Cursor).await
        },
    }
}
