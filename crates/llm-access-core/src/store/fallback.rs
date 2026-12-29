//! Model choices for Kiro failover. Read the historical names at the storage
//! boundary.
use serde::{Deserialize, Serialize};

/// An ordered model choice; credentials remain in the global provider config.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FallbackTarget {
    /// Cursor / Grok Build managed pool.
    pub provider_type: String,
    /// Exact model id understood by the selected pool.
    pub model: String,
}

/// Managed model choices after exhausting the native account pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FallbackConfig {
    /// Old review records may point to a dedicated Kiro reviewer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_kiro_key_id: Option<String>,
    /// Optional OpenCode key for the first Kiro Thinking Guard review node.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_opencode_key_id: Option<String>,
    /// When configured on the shared private reviewer, prefer verified
    /// non-Claude accounts for both synchronous review kinds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_pool: Option<super::kiro_review::Policy>,
    /// Try verified non-Claude Kiro accounts for gpt-5.6-sol only after
    /// ordinary pre-output failover has exhausted the configured chain.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub sol_pool_fallback: bool,
    /// Explicit graph mode. Legacy targets must be empty when a graph is set.
    pub graph: Option<super::FallbackGraph>,
    /// Opt in to managed failover after native account selection.
    pub enabled: bool,
    /// Cursor/Grok attempts must receive upstream HTTP response headers within
    /// this many seconds. Receiving headers disarms this deadline; body reads
    /// use an independent idle limit, never a total generation deadline. Null
    /// disables it.
    pub first_output_timeout_seconds: Option<u64>,
    /// Ordered targets independent of the native account group.
    pub targets: Vec<FallbackTarget>,
}

impl Default for FallbackConfig {
    fn default() -> Self {
        Self {
            review_kiro_key_id: None,
            review_opencode_key_id: None,
            review_pool: None,
            sol_pool_fallback: false,
            graph: None,
            enabled: false,
            first_output_timeout_seconds: Some(10),
            targets: vec![FallbackTarget {
                provider_type: "cursor".into(),
                model: super::DEFAULT_MODERATION_FALLBACK_MODEL.into(),
            }],
        }
    }
}

impl FallbackConfig {
    /// Validate a newly submitted Kiro inference and review policy.
    pub fn normalize(mut self) -> Result<Self, &'static str> {
        if self.review_kiro_key_id.is_some() {
            return Err("set the shared reviewer through kiro_review_key_id");
        }
        if self.sol_pool_fallback && self.review_pool.is_some() {
            return Err("the private reviewer cannot use the Sol inference fallback");
        }
        if let Some(pool) = &self.review_pool {
            pool.validate()?;
        }
        self.review_opencode_key_id = self
            .review_opencode_key_id
            .take()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        if let Some(id) = &self.review_opencode_key_id {
            if id.len() > 200
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return Err("review_opencode_key_id requires a valid OpenCode key id");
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
                return Err("fallback cannot configure both graph and legacy targets");
            }
            graph.validate()?;
            return Ok(self);
        }
        if self.targets.is_empty() || self.targets.len() > 8 {
            return Err("fallback.targets must contain between 1 and 8 targets");
        }
        let mut seen = std::collections::BTreeSet::new();
        for target in &mut self.targets {
            target.provider_type = target.provider_type.trim().to_string();
            target.model = target.model.trim().to_string();
            if target.provider_type != "cursor" {
                return Err("fallback provider must be cursor");
            }
            if target.model.is_empty()
                || target.model.len() > 200
                || !target.model.chars().all(|ch| ch.is_ascii_graphic())
            {
                return Err("fallback model must be a nonempty model id (up to 200 bytes)");
            }
            if !seen.insert((target.provider_type.clone(), target.model.clone())) {
                return Err("fallback targets must not repeat the same provider and model");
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
            serde_json::from_value::<FallbackConfig>(serde_json::json!({
            "enabled":true,"targets":[],"graph":{"start_from_graph":direct,"entry":"first","stages":[{"id":"first","name":"First","nodes":[{"id":"node","name":"Node","provider_type":provider,"models":[{"model":"*"}]}]}]}
        })).expect("graph fixture")
        };
        assert!(config("cursor", false).normalize().is_ok());
        assert!(config("cursor", true).normalize().is_ok());
        assert!(config("kiro", true).normalize().is_ok());
        assert!(config("kiro", false).normalize().is_err());
        assert!(config("unknown", true).normalize().is_err());
        assert!(FallbackConfig::default().normalize().is_ok());
    }

    #[test]
    fn deadline_defaults_and_validation() {
        let old: FallbackConfig =
            serde_json::from_str(r#"{"enabled":true}"#).expect("valid test fixture");
        assert_eq!(old.first_output_timeout_seconds, Some(10));
        for value in [None, Some(1), Some(300)] {
            assert!(FallbackConfig {
                first_output_timeout_seconds: value,
                ..old.clone()
            }
            .normalize()
            .is_ok());
        }
        for value in [0, 301, u64::MAX] {
            assert!(FallbackConfig {
                first_output_timeout_seconds: Some(value),
                ..old.clone()
            }
            .normalize()
            .is_err());
        }
        let disabled: FallbackConfig =
            serde_json::from_str(r#"{"first_output_timeout_seconds":null}"#)
                .expect("valid test fixture");
        assert_eq!(disabled.first_output_timeout_seconds, None);
    }
}
