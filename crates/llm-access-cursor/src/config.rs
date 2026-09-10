//! Process configuration for the Cursor/Grok data plane.

use std::{net::SocketAddr, path::PathBuf};

use clap::Parser;

/// Default loopback listener. The public Caddy route remains owned by the
/// StaticFlow deployment repository.
pub const DEFAULT_BIND_ADDR: &str = "127.0.0.1:19090";
/// Shared Neon/Postgres connection variable used by the main API service.
pub const DEFAULT_CONTROL_DATABASE_URL_ENV: &str = "LLM_ACCESS_CONTROL_DATABASE_URL";
/// Shared service state root.
pub const DEFAULT_STATE_ROOT: &str = "/var/lib/staticflow/llm-access";
/// Low-frequency local dispatch and upstream-account refresh interval.
pub const DEFAULT_REFRESH_INTERVAL_SECONDS: u64 = 30 * 60;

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

/// Runtime flags for the data-plane service.
#[derive(Debug, Clone, Parser)]
pub struct ServeConfig {
    /// Loopback address to bind.
    #[arg(long, default_value = DEFAULT_BIND_ADDR)]
    pub bind: SocketAddr,
    /// Shared Valkey URL variable; unset means a standalone process-local
    /// quota.
    #[arg(long, default_value = "LLM_ACCESS_REQUEST_CACHE_URL")]
    pub request_cache_url_env: String,
    /// Must match the main API request-cache prefix in a shared deployment.
    #[arg(long, default_value = "llma")]
    pub request_cache_key_prefix: String,
    /// Shared llm-access state root.
    #[arg(long, default_value = DEFAULT_STATE_ROOT)]
    pub state_root: PathBuf,
    /// Environment variable containing the shared Postgres control URL.
    #[arg(long, default_value = DEFAULT_CONTROL_DATABASE_URL_ENV)]
    pub postgres_control_database_url_env: String,
    /// Shared usage-journal root. Defaults to
    /// `$LLM_ACCESS_USAGE_JOURNAL_DIR`, then `<state-root>/usage-journal`.
    #[arg(long)]
    pub usage_journal_dir: Option<PathBuf>,
    /// Seconds between full local dispatch and upstream account snapshot
    /// refreshes. Values below 1800 are clamped to 1800.
    #[arg(long, default_value_t = DEFAULT_REFRESH_INTERVAL_SECONDS)]
    pub refresh_interval_seconds: u64,
}

impl ServeConfig {
    /// Resolve the same producer journal root used by the main API.
    pub fn journal_dir(&self) -> PathBuf {
        self.usage_journal_dir
            .clone()
            .or_else(|| {
                std::env::var_os("LLM_ACCESS_USAGE_JOURNAL_DIR")
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from)
            })
            .unwrap_or_else(|| self.state_root.join("usage-journal"))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::Parser;

    use super::{ServeConfig, DEFAULT_REFRESH_INTERVAL_SECONDS};

    #[test]
    fn explicit_journal_root_is_used_verbatim() {
        let config = ServeConfig::try_parse_from([
            "serve",
            "--state-root",
            "/tmp/cursor-state",
            "--usage-journal-dir",
            "/tmp/shared-journal",
        ])
        .expect("serve config");
        assert_eq!(config.journal_dir(), PathBuf::from("/tmp/shared-journal"));
        assert_eq!(config.refresh_interval_seconds, DEFAULT_REFRESH_INTERVAL_SECONDS);
    }
}
