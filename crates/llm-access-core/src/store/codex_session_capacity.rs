//! Per-upstream-account Codex root-session and overflow limits.

use serde::{Deserialize, Serialize};

/// Limits apply to one upstream identity, including its local account aliases.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CodexSessionCapacityConfig {
    /// Distinct root sessions seen in the rolling window; zero disables
    /// admission.
    pub max_root_sessions: u64,
    /// Rolling root exposure and new-child window, in seconds.
    pub window_seconds: u64,
    /// Allow new conversations beneath an existing root after normal routes
    /// fill.
    pub subagent_fallback_enabled: bool,
    /// Maximum live gateway-created child bindings beneath each root.
    pub max_children_per_root: u64,
    /// Maximum gateway-created children started per account per rolling window.
    pub max_new_children_per_window: u64,
}

impl Default for CodexSessionCapacityConfig {
    fn default() -> Self {
        Self {
            max_root_sessions: 0,
            window_seconds: 600,
            subagent_fallback_enabled: false,
            max_children_per_root: 8,
            max_new_children_per_window: 32,
        }
    }
}

impl CodexSessionCapacityConfig {
    /// Validate operator settings without silently clamping them.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_root_sessions > 100_000 {
            return Err("session_capacity.max_root_sessions must be between 0 and 100000".into());
        }
        if !(1..=86_400).contains(&self.window_seconds) {
            return Err("session_capacity.window_seconds must be between 1 and 86400".into());
        }
        if !(1..=10_000).contains(&self.max_children_per_root) {
            return Err("session_capacity.max_children_per_root must be between 1 and 10000".into());
        }
        if !(1..=100_000).contains(&self.max_new_children_per_window) {
            return Err("session_capacity.max_new_children_per_window must be between 1 and \
                        100000"
                .into());
        }
        Ok(())
    }

    /// Apply the strictest configured policy when aliases share one identity.
    pub fn intersect(self, other: Self) -> Self {
        if self.max_root_sessions == 0 {
            return other;
        }
        if other.max_root_sessions == 0 {
            return self;
        }
        Self {
            max_root_sessions: self.max_root_sessions.min(other.max_root_sessions),
            window_seconds: self.window_seconds.max(other.window_seconds),
            subagent_fallback_enabled: self.subagent_fallback_enabled
                && other.subagent_fallback_enabled,
            max_children_per_root: self.max_children_per_root.min(other.max_children_per_root),
            max_new_children_per_window: self
                .max_new_children_per_window
                .min(other.max_new_children_per_window),
        }
    }
}
