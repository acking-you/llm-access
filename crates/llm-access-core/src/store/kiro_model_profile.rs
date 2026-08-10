//! Persisted Kiro model aliases and built-in model overrides.

use serde::{Deserialize, Serialize};

/// Row kind for a user-defined public model.
pub const KIRO_MODEL_PROFILE_KIND_CUSTOM: &str = "custom";
/// Row kind for an override of a built-in public model.
pub const KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE: &str = "builtin_override";

/// One persisted model profile row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminKiroModelProfile {
    /// Public model identifier.
    pub model_id: String,
    /// Persisted row kind.
    pub kind: String,
    /// Public display name.
    pub display_name: String,
    /// Built-in model sent to the upstream.
    pub target_model_id: String,
    /// Trusted prompt appended after request and built-in system instructions.
    pub system_prompt: Option<String>,
    /// Whether a custom model accepts requests.
    pub enabled: bool,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

/// Complete row used for create and update operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertAdminKiroModelProfile {
    /// Public model identifier.
    pub model_id: String,
    /// Persisted row kind.
    pub kind: String,
    /// Public display name.
    pub display_name: String,
    /// Built-in model sent to the upstream.
    pub target_model_id: String,
    /// Trusted prompt appended after request and built-in system instructions.
    pub system_prompt: Option<String>,
    /// Whether a custom model accepts requests.
    pub enabled: bool,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}
