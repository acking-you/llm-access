//! Per-key managed-provider fallback after exhausting Codex account dispatch.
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

/// Managed model choices for errors after trying the Codex account pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CodexFallbackConfig {
    /// Optional Kiro API key for a native permission-classifier review before
    /// this Codex key's ordinary review chain. This never affects inference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_kiro_key_id: Option<String>,
    /// Optional OpenCode key for the first Kiro Thinking Guard review node.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_opencode_key_id: Option<String>,
    /// Explicit graph mode. Legacy targets must be empty when a graph is set.
    pub graph: Option<super::FallbackGraph>,
    /// Legacy explicit fallback opt-in. This never bypasses Codex account
    /// selection; configured managed services enable automatic fallback too.
    pub enabled: bool,
    /// Cursor/Grok attempts must receive upstream HTTP response headers within
    /// this many seconds. Receiving headers disarms this deadline; body reads
    /// use an independent idle limit, never a total generation deadline. Null
    /// disables it, and the final Antigravity chain has no such deadline.
    pub first_output_timeout_seconds: Option<u64>,
    /// Ordered provider/model choices, independent of the key's Codex group.
    pub targets: Vec<CodexFallbackTarget>,
}

impl Default for CodexFallbackConfig {
    fn default() -> Self {
        Self {
            review_kiro_key_id: None,
            review_opencode_key_id: None,
            graph: None,
            enabled: false,
            first_output_timeout_seconds: Some(10),
            targets: vec![
                CodexFallbackTarget {
                    provider_type: "cursor".into(),
                    model: super::DEFAULT_MODERATION_FALLBACK_MODEL.into(),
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
    /// Kiro graphs retain Kiro admission and may position their native pool.
    pub fn normalize_for_kiro(self) -> Result<Self, &'static str> {
        self.normalize_for_provider("kiro")
    }

    /// Validate and normalize configuration before storing it.
    pub fn normalize(self) -> Result<Self, &'static str> {
        self.normalize_for_provider("codex")
    }

    fn normalize_for_provider(mut self, provider: &str) -> Result<Self, &'static str> {
        self.review_kiro_key_id = self
            .review_kiro_key_id
            .take()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if let Some(id) = &self.review_kiro_key_id {
            if provider != "codex"
                || id.len() > 200
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err("review_kiro_key_id requires a valid Kiro key id on a Codex key");
            }
        }
        self.review_opencode_key_id = self
            .review_opencode_key_id
            .take()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if let Some(id) = &self.review_opencode_key_id {
            if provider != "codex"
                || id.len() > 200
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err(
                    "review_opencode_key_id requires a valid OpenCode key id on a Codex key"
                );
            }
        }
        if self
            .first_output_timeout_seconds
            .is_some_and(|seconds| seconds == 0 || seconds > 300)
        {
            return Err("first_output_timeout_seconds must be null or between 1 and 300");
        }
        if let Some(graph) = &self.graph {
            if !self.targets.is_empty() {
                return Err("codex_fallback cannot configure both graph and legacy targets");
            }
            graph.validate()?;
            if graph
                .stages
                .iter()
                .flat_map(|stage| &stage.nodes)
                .any(|node| {
                    matches!(node.provider_type.as_str(), "codex" | "kiro")
                        && node.provider_type != provider
                })
            {
                return Err("native fallback pool must match the key provider");
            }
            return Ok(self);
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_graph_pool_must_match_the_key_provider() {
        let config = |provider: &str, direct: bool| {
            serde_json::from_value::<CodexFallbackConfig>(serde_json::json!({
            "enabled":true,"targets":[],"graph":{"start_from_graph":direct,"entry":"first","stages":[{"id":"first","name":"First","nodes":[{"id":"node","name":"Node","provider_type":provider,"models":[{"model":"*"}]}]}]}
        })).expect("graph fixture")
        };
        assert!(config("cursor", false).normalize_for_kiro().is_ok());
        assert!(config("cursor", true).normalize_for_kiro().is_ok());
        assert!(config("kiro", true).normalize_for_kiro().is_ok());
        assert!(config("kiro", false).normalize_for_kiro().is_err());
        assert!(config("kiro", true).normalize().is_err());
        assert!(config("codex", true).normalize_for_kiro().is_err());
        assert!(config("codex", false).normalize_for_kiro().is_err());
        assert!(CodexFallbackConfig::default().normalize_for_kiro().is_ok());
    }

    #[test]
    fn deadline_defaults_and_validation() {
        let old: CodexFallbackConfig =
            serde_json::from_str(r#"{"enabled":true}"#).expect("valid test fixture");
        assert_eq!(old.first_output_timeout_seconds, Some(10));
        for value in [None, Some(1), Some(300)] {
            assert!(CodexFallbackConfig {
                first_output_timeout_seconds: value,
                ..old.clone()
            }
            .normalize()
            .is_ok());
        }
        for value in [0, 301, u64::MAX] {
            assert!(CodexFallbackConfig {
                first_output_timeout_seconds: Some(value),
                ..old.clone()
            }
            .normalize()
            .is_err());
        }
        let disabled: CodexFallbackConfig =
            serde_json::from_str(r#"{"first_output_timeout_seconds":null}"#)
                .expect("valid test fixture");
        assert_eq!(disabled.first_output_timeout_seconds, None);
    }

    #[test]
    fn review_kiro_key_is_optional_and_only_valid_on_codex_keys() {
        let old: CodexFallbackConfig =
            serde_json::from_str(r#"{"enabled":true}"#).expect("old policy");
        assert!(old.review_kiro_key_id.is_none());
        let mut policy = old.clone();
        policy.review_kiro_key_id = Some("  kiro-key-review_1  ".into());
        let policy = policy.normalize().expect("valid review key");
        assert_eq!(policy.review_kiro_key_id.as_deref(), Some("kiro-key-review_1"));
        assert!(policy.clone().normalize_for_kiro().is_err());
        let encoded = serde_json::to_string(&policy).expect("serialize review policy");
        let restored = serde_json::from_str::<CodexFallbackConfig>(&encoded)
            .expect("deserialize review policy");
        assert_eq!(restored, policy);
        for bad in ["key with spaces", "../key", "key?x"] {
            let mut invalid = old.clone();
            invalid.review_kiro_key_id = Some(bad.into());
            assert!(invalid.normalize().is_err());
        }
    }
}
