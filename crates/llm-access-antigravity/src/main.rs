//! Standalone Antigravity data plane with its own Cloud Code protocol.
use clap::{CommandFactory, FromArgMatches};
mod config;
mod service;
use config::{Cli, Command};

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
        "warn,llm_access_antigravity=info,llm_access_antigravity_protocol=info",
    )?;
    let matches = Cli::command()
        .mut_subcommand("serve", |command| {
            command.mut_arg("bind", |arg| arg.default_value("127.0.0.1:19095"))
        })
        .get_matches();
    match Cli::from_arg_matches(&matches)?.command {
        Command::Serve(config) => service::serve(config).await,
    }
}
