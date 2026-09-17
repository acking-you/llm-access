//! Authenticated key policy for inference effort.

use serde::{Deserialize, Serialize};

/// Operator-selected effort. Client input never overrides this policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyReasoningEffort {
    /// Small reasoning budget.
    Low,
    /// Balanced reasoning budget, including for existing keys.
    #[default]
    Medium,
    /// Large reasoning budget.
    High,
    /// Extra-large reasoning budget, clamped by the provider when necessary.
    Xhigh,
    /// Maximum supported reasoning budget.
    Max,
}

impl KeyReasoningEffort {
    /// Enforce effort on a supported public inference body, retaining unrelated
    /// output formatting and reasoning summary controls.
    pub fn apply(self, body: &mut serde_json::Value, messages: bool) {
        use serde_json::{json, Value};
        let Some(root) = body.as_object_mut() else { return };
        root.remove("reasoning_effort");
        let field = if messages { "output_config" } else { "reasoning" };
        let config = root.entry(field).or_insert_with(|| json!({}));
        if !config.is_object() {
            *config = json!({});
        }
        config["effort"] = json!(self.as_str());
        if messages {
            let thinking = root.entry("thinking").or_insert_with(|| json!({}));
            if !thinking.is_object() {
                *thinking = json!({});
            }
            thinking["type"] = json!("adaptive");
            thinking
                .as_object_mut()
                .expect("object")
                .remove("budget_tokens");
        } else {
            root.remove("thinking");
            if let Some(config) = root.get_mut("output_config").and_then(Value::as_object_mut) {
                config.remove("effort");
            }
        }
    }

    /// Stable API and database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
            Self::Max => "max",
        }
    }

    /// Decode a persisted policy, rejecting invalid values.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "low" => Some(Self::Low),
            "medium" => Some(Self::Medium),
            "high" => Some(Self::High),
            "xhigh" => Some(Self::Xhigh),
            "max" => Some(Self::Max),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    #[test]
    fn key_policy_overrides_client_but_preserves_formatting() {
        let mut body = json!({"reasoning":{"effort":"xhigh","summary":"auto"},"reasoning_effort":"high","thinking":{"type":"enabled","budget_tokens":99999},"output_config":{"effort":"max","format":{"type":"json_schema"}}});
        KeyReasoningEffort::default().apply(&mut body, false);
        assert_eq!(body["reasoning"], json!({"effort":"medium","summary":"auto"}));
        assert!(body.get("thinking").is_none());
        assert!(body.get("reasoning_effort").is_none());
        assert!(body["output_config"].get("effort").is_none());
        KeyReasoningEffort::Low.apply(&mut body, true);
        assert_eq!(body["output_config"]["effort"], "low");
        assert_eq!(body["output_config"]["format"]["type"], "json_schema");
        assert_eq!(body["thinking"], json!({"type":"adaptive"}));
        assert!(serde_json::from_value::<KeyReasoningEffort>(json!("auto")).is_err());
    }
}
