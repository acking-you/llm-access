//! Cursor ACP adapter runtime and session-map records.

use serde::{Deserialize, Serialize};

/// Default in-flight `session/prompt` cap for one `cursor-agent acp` child.
pub const DEFAULT_CURSOR_ACP_PROMPT_MAX_CONCURRENCY: u64 = 1;
/// Maximum allowed in-flight prompt cap.
pub const MAX_CURSOR_ACP_PROMPT_MAX_CONCURRENCY: u64 = 8;
/// Default process-local RPM for the Cursor ACP binary.
pub const DEFAULT_CURSOR_ACP_RPM: u64 = 30;
/// Default in-process live ACP session LRU size.
pub const DEFAULT_CURSOR_ACP_LIVE_SESSION_MAX: u64 = 64;
/// Maximum in-process live ACP session LRU size.
pub const MAX_CURSOR_ACP_LIVE_SESSION_MAX: u64 = 4_096;
/// Default Valkey/Postgres mapped session cap.
pub const DEFAULT_CURSOR_ACP_MAPPED_SESSION_MAX: u64 = 4_096;
/// Maximum mapped session cap.
pub const MAX_CURSOR_ACP_MAPPED_SESSION_MAX: u64 = 65_536;
/// Default mapped-session TTL.
pub const DEFAULT_CURSOR_ACP_SESSION_TTL_SECONDS: u64 = 6 * 60 * 60;
/// Minimum mapped-session TTL.
pub const MIN_CURSOR_ACP_SESSION_TTL_SECONDS: u64 = 60;
/// Maximum mapped-session TTL.
pub const MAX_CURSOR_ACP_SESSION_TTL_SECONDS: u64 = 24 * 60 * 60;
/// Default parked-call wait.
pub const DEFAULT_CURSOR_ACP_PARKED_CALL_TIMEOUT_MS: u64 = 5 * 60 * 1_000;
/// Default JSON-RPC request timeout for client→agent calls.
pub const DEFAULT_CURSOR_ACP_RPC_TIMEOUT_MS: u64 = 60_000;
/// Default hung-prompt watchdog.
pub const DEFAULT_CURSOR_ACP_HUNG_PROMPT_TIMEOUT_MS: u64 = 10 * 60 * 1_000;
/// Consecutive hangs before the ACP child is restarted.
pub const DEFAULT_CURSOR_ACP_CHILD_RESTART_HANG_THRESHOLD: u64 = 3;

/// Durable runtime knobs for `llm-access-cursor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorAcpRuntimeConfig {
    /// Global in-flight `session/prompt` cap.
    pub prompt_max_concurrency: u64,
    /// Process-local rolling-window RPM.
    pub rpm: u64,
    /// In-process live session LRU cap.
    pub live_session_max: u64,
    /// Valkey/Postgres mapped session cap.
    pub mapped_session_max: u64,
    /// Mapped session TTL in seconds.
    pub session_ttl_seconds: u64,
    /// Parked ACP client-method timeout in milliseconds.
    pub parked_call_timeout_ms: u64,
    /// Client→agent JSON-RPC timeout in milliseconds.
    pub rpc_timeout_ms: u64,
    /// Hung prompt watchdog in milliseconds.
    pub hung_prompt_timeout_ms: u64,
    /// Consecutive hangs before child restart.
    pub child_restart_hang_threshold: u64,
}

impl Default for CursorAcpRuntimeConfig {
    fn default() -> Self {
        Self {
            prompt_max_concurrency: DEFAULT_CURSOR_ACP_PROMPT_MAX_CONCURRENCY,
            rpm: DEFAULT_CURSOR_ACP_RPM,
            live_session_max: DEFAULT_CURSOR_ACP_LIVE_SESSION_MAX,
            mapped_session_max: DEFAULT_CURSOR_ACP_MAPPED_SESSION_MAX,
            session_ttl_seconds: DEFAULT_CURSOR_ACP_SESSION_TTL_SECONDS,
            parked_call_timeout_ms: DEFAULT_CURSOR_ACP_PARKED_CALL_TIMEOUT_MS,
            rpc_timeout_ms: DEFAULT_CURSOR_ACP_RPC_TIMEOUT_MS,
            hung_prompt_timeout_ms: DEFAULT_CURSOR_ACP_HUNG_PROMPT_TIMEOUT_MS,
            child_restart_hang_threshold: DEFAULT_CURSOR_ACP_CHILD_RESTART_HANG_THRESHOLD,
        }
    }
}

impl CursorAcpRuntimeConfig {
    /// Clamp every field into the supported range.
    pub fn clamped(self) -> Self {
        Self {
            prompt_max_concurrency: self
                .prompt_max_concurrency
                .clamp(1, MAX_CURSOR_ACP_PROMPT_MAX_CONCURRENCY),
            rpm: self.rpm.max(1),
            live_session_max: self
                .live_session_max
                .clamp(1, MAX_CURSOR_ACP_LIVE_SESSION_MAX),
            mapped_session_max: self
                .mapped_session_max
                .clamp(1, MAX_CURSOR_ACP_MAPPED_SESSION_MAX),
            session_ttl_seconds: self
                .session_ttl_seconds
                .clamp(MIN_CURSOR_ACP_SESSION_TTL_SECONDS, MAX_CURSOR_ACP_SESSION_TTL_SECONDS),
            parked_call_timeout_ms: self.parked_call_timeout_ms.max(1_000),
            rpc_timeout_ms: self.rpc_timeout_ms.max(1_000),
            hung_prompt_timeout_ms: self.hung_prompt_timeout_ms.max(5_000),
            child_restart_hang_threshold: self.child_restart_hang_threshold.clamp(1, 32),
        }
    }
}

/// Durable mapping from a Claude Code session to an ACP session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorAcpSessionRecord {
    /// Claude Code session id (client key).
    pub cc_session_id: String,
    /// ACP `sessionId` on the cursor-agent child.
    pub acp_session_id: String,
    /// SHA-256 hex of the HTTP bearer, never the secret.
    pub auth_fingerprint: String,
    /// Last resolved Cursor model id.
    pub model: Option<String>,
    /// Mapping state.
    pub state: CursorAcpSessionState,
    /// Number of parked ACP client methods.
    pub parked_count: i32,
    /// Unix milliseconds when the mapping was created.
    pub created_at_ms: i64,
    /// Unix milliseconds of last HTTP activity.
    pub last_active_at_ms: i64,
    /// Compact parked-call ids (no payloads).
    pub parked_summary: Vec<CursorAcpParkedCallSummary>,
}

/// Lifecycle of a mapped Cursor ACP session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorAcpSessionState {
    /// ACP session exists and may be in the live LRU.
    Live,
    /// No in-flight prompt or parked calls.
    Idle,
    /// Waiting on Claude Code `tool_result`.
    Parked,
    /// Child restarted; `acp_session_id` must not be loaded.
    Stale,
}

impl CursorAcpSessionState {
    /// Parse the Postgres/Valkey storage string.
    pub fn from_storage_str(value: &str) -> Option<Self> {
        match value {
            "live" => Some(Self::Live),
            "idle" => Some(Self::Idle),
            "parked" => Some(Self::Parked),
            "stale" => Some(Self::Stale),
            _ => None,
        }
    }

    /// Canonical storage string.
    pub fn as_storage_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Idle => "idle",
            Self::Parked => "parked",
            Self::Stale => "stale",
        }
    }
}

/// Ids-only parked-call summary stored in Postgres/Valkey.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorAcpParkedCallSummary {
    /// Anthropic `tool_use.id`.
    pub tool_use_id: String,
    /// Claude Code tool name.
    pub claude_tool_name: String,
    /// ACP park kind (`fs_read`, `fs_write`, `terminal_create`, ...).
    pub kind: String,
}

#[cfg(test)]
mod tests {
    #[test]
    fn runtime_config_clamps_prompt_concurrency() {
        let config = super::CursorAcpRuntimeConfig {
            prompt_max_concurrency: 99,
            ..super::CursorAcpRuntimeConfig::default()
        };
        assert_eq!(config.clamped().prompt_max_concurrency, 8);
    }
}
