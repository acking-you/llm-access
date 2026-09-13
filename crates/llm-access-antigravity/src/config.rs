//! Antigravity service command-line configuration.
use clap::Parser;
pub use llm_access::managed_data_plane::config::ServeConfig;
/// Command-line interface.
#[derive(Debug, Parser)]
#[command(name = "llm-access-antigravity")]
pub struct Cli {
    /// Command to run.
    #[command(subcommand)]
    pub command: Command,
}

/// Supported process commands.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Serve Antigravity Cloud Code HTTP requests.
    Serve(ServeConfig),
}
