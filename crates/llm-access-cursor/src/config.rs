//! Cursor service command-line configuration.
use clap::Parser;
pub use llm_access::managed_data_plane::config::ServeConfig;
/// Command-line interface.
#[derive(Debug, Parser)]
#[command(name = "llm-access-cursor")]
pub struct Cli {
    /// Command to run.
    #[command(subcommand)]
    pub command: Command,
}

/// Supported process commands.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Serve Cursor AgentService/Run and Grok-compatible HTTP requests.
    Serve(ServeConfig),
}
