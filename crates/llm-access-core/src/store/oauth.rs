//! OAuth management contracts shared by the service and standalone client.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Public client registration used by Codex CLI OAuth.
pub const CODEX_OAUTH_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";

/// Antigravity Manager's built-in Google OAuth client.  The Manager ships
/// this public installed-app client, so browser login works out of the box;
/// deployments may still override it for a private client registration.
pub const ANTIGRAVITY_OAUTH_CLIENT_ID: &str =
    "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com";
/// Secret paired with the built-in Antigravity installed-app client.
pub const ANTIGRAVITY_OAUTH_CLIENT_SECRET: &str = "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";

/// Return the configured Antigravity OAuth client, falling back to the
/// desktop client shipped by Antigravity Manager.
pub fn antigravity_oauth_client() -> (String, String) {
    (
        std::env::var("ANTIGRAVITY_OAUTH_CLIENT_ID")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| ANTIGRAVITY_OAUTH_CLIENT_ID.to_owned()),
        std::env::var("ANTIGRAVITY_OAUTH_CLIENT_SECRET")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| ANTIGRAVITY_OAUTH_CLIENT_SECRET.to_owned()),
    )
}

/// Upstream login protocol. Kiro is intentionally outside this registry.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OAuthProvider {
    /// ChatGPT / Codex.
    Codex,
    /// Cursor Desktop.
    Cursor,
    /// Grok Build.
    Grok,
    /// Grok Bot browser pairing, including accounts with linked Grok usage.
    GrokBot,
    /// Google Antigravity Cloud Code OAuth.
    Antigravity,
}

impl OAuthProvider {
    /// Stable storage and HTTP name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Cursor => "cursor",
            Self::Grok => "grok",
            Self::GrokBot => "grok_bot",
            Self::Antigravity => "antigravity",
        }
    }
}

/// A stable routing-account reference, separate from an OAuth session ID.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OAuthBinding {
    /// Provider whose credentials this account accepts.
    pub provider: OAuthProvider,
    /// Immutable account key used by llm-access groups and routes.
    pub account_name: String,
}

/// Operator-visible OAuth state. This type never contains credential material.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OAuthSession {
    /// Registry UUID, retained across token refreshes and account replacement.
    pub id: String,
    /// Login protocol.
    pub provider: OAuthProvider,
    /// Current routing account, if any.
    pub binding: Option<OAuthBinding>,
    /// Last associated account, retained for navigation after replacement.
    pub last_account_name: Option<String>,
    /// `active` or `signed_out`; expiry is separately reported by the provider.
    pub status: String,
    /// Identity and allowance summary, without access or refresh tokens.
    pub metadata: Value,
    /// Last successful identity / allowance check.
    pub checked_at_ms: Option<i64>,
    /// Failure from the last provider check, without discarding last-good data.
    pub last_error: Option<String>,
    /// Upstream revocation outcome, distinct from clearing managed credentials.
    pub revocation: Option<String>,
    /// Registry creation timestamp.
    pub created_at_ms: i64,
    /// Registry modification timestamp.
    pub updated_at_ms: i64,
}
