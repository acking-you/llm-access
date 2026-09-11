//! Per-upstream-account Codex root-session and child-mount limits.

use serde::{Deserialize, Serialize};

/// Limits apply to one upstream identity, including its local account aliases.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CodexSessionCapacityConfig {
    /// Distinct root sessions seen in the rolling window; defaults to five.
    /// Zero explicitly disables admission.
    pub max_root_sessions: u64,
    /// Rolling root exposure and new-child window, in seconds.
    pub window_seconds: u64,
    /// Allow new standalone conversations to use an existing root's child
    /// capacity before opening another root. Enabled by default.
    pub subagent_fallback_enabled: bool,
    /// Maximum live gateway-created child bindings beneath each root.
    pub max_children_per_root: u64,
    /// Maximum gateway-created children started per account per rolling window.
    pub max_new_children_per_window: u64,
}

impl Default for CodexSessionCapacityConfig {
    fn default() -> Self {
        Self {
            max_root_sessions: 5,
            window_seconds: 600,
            subagent_fallback_enabled: true,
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

#[cfg(test)]
mod tests {
    use super::CodexSessionCapacityConfig;

    #[test]
    fn omitted_policy_enables_five_roots_and_bounded_overflow() {
        let policy: CodexSessionCapacityConfig = serde_json::from_str("{}").expect("empty policy");
        assert_eq!(policy, CodexSessionCapacityConfig::default());
        assert_eq!(policy.max_root_sessions, 5);
        assert_eq!(policy.window_seconds, 600);
        assert!(policy.subagent_fallback_enabled);
        assert_eq!(policy.max_children_per_root, 8);
        assert_eq!(policy.max_new_children_per_window, 32);
        policy.validate().expect("default policy is valid");
    }

    #[test]
    fn explicit_opt_out_survives_deserialization() {
        let policy: CodexSessionCapacityConfig =
            serde_json::from_str(r#"{"max_root_sessions":0,"subagent_fallback_enabled":false}"#)
                .expect("disabled policy");
        assert_eq!(policy.max_root_sessions, 0);
        assert!(!policy.subagent_fallback_enabled);
        policy.validate().expect("disabled policy is valid");
    }
}
