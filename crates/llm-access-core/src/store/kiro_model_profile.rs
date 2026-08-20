//! Persisted Kiro model aliases and built-in model overrides.

use serde::{Deserialize, Serialize};

/// Row kind for a user-defined public model.
pub const KIRO_MODEL_PROFILE_KIND_CUSTOM: &str = "custom";
/// Row kind for an override of a built-in public model.
pub const KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE: &str = "builtin_override";
/// Default managed-prompt token offset used when the subtract switch is on.
pub const DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET: u64 = 5_000;
/// Floor after subtracting a managed system-prompt token offset.
pub const MIN_KIRO_INPUT_TOKENS_AFTER_SYSTEM_PROMPT_OFFSET: u64 = 1_000;

fn default_system_prompt_token_offset() -> u64 {
    DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET
}

/// Per-model adjustment that removes a known managed system-prompt size from
/// Kiro's reported/estimated input-token total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KiroSystemPromptTokenOffset {
    /// Whether the final token total should subtract `tokens`.
    pub enabled: bool,
    /// Token amount subtracted from the final input-token calculation.
    pub tokens: u64,
}

impl Default for KiroSystemPromptTokenOffset {
    fn default() -> Self {
        Self {
            enabled: false,
            tokens: DEFAULT_KIRO_SYSTEM_PROMPT_TOKEN_OFFSET,
        }
    }
}

impl KiroSystemPromptTokenOffset {
    /// Subtract `tokens` from `counted`, never inflating a smaller request and
    /// never reporting below 1k when the original count was at least 1k.
    pub fn apply(self, counted: u64) -> u64 {
        if !self.enabled || self.tokens == 0 {
            return counted;
        }
        let counted = counted.max(1);
        let floor = MIN_KIRO_INPUT_TOKENS_AFTER_SYSTEM_PROMPT_OFFSET.min(counted);
        counted.saturating_sub(self.tokens).max(floor)
    }

    /// `i32` wrapper used by stream and usage accounting.
    pub fn apply_i32(self, counted: i32) -> i32 {
        self.apply(counted.max(0) as u64).min(i32::MAX as u64) as i32
    }

    /// Subtract the offset from a cached/uncached split, taking from uncached
    /// tokens first so cache-read counts stay as stable as possible.
    pub fn apply_split(self, uncached: i32, cached: i32) -> (i32, i32) {
        let uncached = uncached.max(0) as u64;
        let cached = cached.max(0) as u64;
        let total = uncached.saturating_add(cached);
        let adjusted = self.apply(total);
        let removed = total.saturating_sub(adjusted);
        let next_uncached = uncached.saturating_sub(removed);
        let leftover = removed.saturating_sub(uncached);
        let next_cached = cached.saturating_sub(leftover);
        (next_uncached as i32, next_cached as i32)
    }
}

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
    /// Subtract the configured managed-prompt token offset from counted input.
    #[serde(default)]
    pub subtract_system_prompt_tokens: bool,
    /// Token amount subtracted when `subtract_system_prompt_tokens` is on.
    #[serde(default = "default_system_prompt_token_offset")]
    pub system_prompt_token_offset: u64,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

impl AdminKiroModelProfile {
    /// Token-offset policy stored on this profile.
    pub fn system_prompt_token_offset_policy(&self) -> KiroSystemPromptTokenOffset {
        KiroSystemPromptTokenOffset {
            enabled: self.subtract_system_prompt_tokens,
            tokens: self.system_prompt_token_offset,
        }
    }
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
    /// Subtract the configured managed-prompt token offset from counted input.
    pub subtract_system_prompt_tokens: bool,
    /// Token amount subtracted when `subtract_system_prompt_tokens` is on.
    pub system_prompt_token_offset: u64,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: i64,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offset_subtracts_from_large_totals_and_floors_at_1k() {
        let offset = KiroSystemPromptTokenOffset {
            enabled: true,
            tokens: 5_000,
        };
        assert_eq!(offset.apply(12_000), 7_000);
        assert_eq!(offset.apply(5_500), 1_000);
        assert_eq!(offset.apply(800), 800);
        assert_eq!(offset.apply_i32(6_000), 1_000);
    }

    #[test]
    fn disabled_or_zero_offset_leaves_count_unchanged() {
        assert_eq!(
            KiroSystemPromptTokenOffset {
                enabled: false,
                tokens: 5_000
            }
            .apply(9_000),
            9_000
        );
        assert_eq!(
            KiroSystemPromptTokenOffset {
                enabled: true,
                tokens: 0
            }
            .apply(9_000),
            9_000
        );
        assert_eq!(
            KiroSystemPromptTokenOffset {
                enabled: false,
                tokens: 5_000
            }
            .apply(0),
            0
        );
    }

    #[test]
    fn split_offset_reduces_uncached_tokens_first() {
        let offset = KiroSystemPromptTokenOffset {
            enabled: true,
            tokens: 5_000,
        };
        assert_eq!(offset.apply_split(8_000, 2_000), (3_000, 2_000));
        assert_eq!(offset.apply_split(3_000, 7_000), (0, 5_000));
    }
}
