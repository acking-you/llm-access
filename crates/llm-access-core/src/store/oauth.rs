//! OAuth management contracts shared by the service and standalone client.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Public client registration used by Codex CLI OAuth.
pub const CODEX_OAUTH_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";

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
