//! Per-key managed-provider routing without Codex account dispatch.
use serde::{Deserialize, Serialize};

/// An ordered model choice; credentials remain in the global provider config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodexFallbackTarget {
    /// Managed account pool: cursor or antigravity.
    pub provider_type: String,
    /// Exact model id understood by the selected pool.
    pub model: String,
}

/// Optional Codex key policy. Disabled by default; never falls back to Codex.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CodexFallbackConfig {
    /// Route inference exclusively through the ordered managed model chain.
    pub enabled: bool,
    /// Ordered provider/model choices, independent of the key's Codex group.
    pub targets: Vec<CodexFallbackTarget>,
}

impl Default for CodexFallbackConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            targets: vec![
                CodexFallbackTarget {
                    provider_type: "cursor".into(),
                    model: "grok-4.6".into(),
                },
                CodexFallbackTarget {
                    provider_type: "antigravity".into(),
                    model: "gemini-3.8-flash-tiered".into(),
                },
            ],
        }
    }
}

impl CodexFallbackConfig {
    /// Validate and normalize configuration before storing it.
    pub fn normalize(mut self) -> Result<Self, &'static str> {
        if self.targets.is_empty() || self.targets.len() > 8 {
            return Err("codex_fallback.targets must contain between 1 and 8 targets");
        }
        let mut seen = std::collections::BTreeSet::new();
        for target in &mut self.targets {
            target.provider_type = target.provider_type.trim().to_string();
            target.model = target.model.trim().to_string();
            if !matches!(target.provider_type.as_str(), "cursor" | "antigravity") {
                return Err("codex_fallback provider must be cursor or antigravity");
            }
            if target.model.is_empty()
                || target.model.len() > 200
                || !target.model.chars().all(|ch| ch.is_ascii_graphic())
            {
                return Err("codex_fallback model must be a nonempty model id (up to 200 bytes)");
            }
            if !seen.insert((target.provider_type.clone(), target.model.clone())) {
                return Err("codex_fallback targets must not repeat the same provider and model");
            }
        }
        Ok(self)
    }
}
