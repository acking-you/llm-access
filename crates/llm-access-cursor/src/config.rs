//! Serve configuration for `llm-access-cursor`.

use std::{net::SocketAddr, path::PathBuf};

use clap::Parser;
use sha2::{Digest, Sha256};

/// Default bind address (does not collide with `llm-access` `:19080`).
pub const DEFAULT_BIND_ADDR: &str = "127.0.0.1:19090";
/// Default control-database env var (same Neon control plane as the API).
pub const DEFAULT_CONTROL_DATABASE_URL_ENV: &str = "LLM_ACCESS_CONTROL_DATABASE_URL";
/// Default HTTP auth token env var.
pub const DEFAULT_AUTH_TOKEN_ENV: &str = "LLM_ACCESS_CURSOR_AUTH_TOKEN";

/// Command-line interface.
#[derive(Debug, Parser)]
#[command(name = "llm-access-cursor")]
pub struct Cli {
    /// Subcommand.
    #[command(subcommand)]
    pub command: Command,
}

/// Supported subcommands.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Serve the Anthropic Messages adapter.
    Serve(ServeConfig),
}

/// Runtime flags for `serve`.
#[derive(Debug, Clone, Parser)]
pub struct ServeConfig {
    /// HTTP bind address.
    #[arg(long, default_value = DEFAULT_BIND_ADDR)]
    pub bind: SocketAddr,
    /// State root used for the journal and logs.
    #[arg(long)]
    pub state_root: PathBuf,
    /// Env var holding the Postgres control URL.
    #[arg(long, default_value = DEFAULT_CONTROL_DATABASE_URL_ENV)]
    pub postgres_control_database_url_env: String,
    /// Env var holding the Anthropic HTTP bearer / admin token.
    #[arg(long, default_value = DEFAULT_AUTH_TOKEN_ENV)]
    pub auth_token_env: String,
    /// Usage journal root (defaults to `$LLM_ACCESS_USAGE_JOURNAL_DIR` or
    /// `$state_root/cursor-usage-journal`).
    #[arg(long)]
    pub usage_journal_dir: Option<PathBuf>,
}

impl ServeConfig {
    /// Usage journal directory.
    pub fn journal_dir(&self) -> PathBuf {
        if let Some(path) = &self.usage_journal_dir {
            return path.clone();
        }
        if let Ok(shared) = std::env::var("LLM_ACCESS_USAGE_JOURNAL_DIR") {
            let shared = shared.trim();
            if !shared.is_empty() {
                return PathBuf::from(shared);
            }
        }
        self.state_root.join("cursor-usage-journal")
    }

    /// Load the configured HTTP auth token.
    pub fn auth_token(&self) -> anyhow::Result<String> {
        let token = std::env::var(&self.auth_token_env)
            .map_err(|_| anyhow::anyhow!("missing auth token env `{}`", self.auth_token_env))?;
        let token = token.trim().to_string();
        if token.is_empty() {
            anyhow::bail!("auth token env `{}` is empty", self.auth_token_env);
        }
        Ok(token)
    }
}

/// SHA-256 hex fingerprint of a bearer token (never store the secret).
pub fn auth_fingerprint(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn auth_fingerprint_is_stable_hex() {
        let first = super::auth_fingerprint("secret");
        let second = super::auth_fingerprint("secret");
        assert_eq!(first, second);
        assert_eq!(first.len(), 64);
        assert_ne!(first, super::auth_fingerprint("other"));
    }
}
