//! Authenticated key policy for inference effort.

use serde::{Deserialize, Serialize};

/// How a key's selected effort interacts with client thinking settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyReasoningMode {
    /// Supply effort only when the client has not selected a level or budget.
    #[default]
    Default,
    /// Leave thinking selection to the client and model defaults.
    Passthrough,
    /// Replace client thinking settings with this key's effort.
    Force,
}

impl KeyReasoningMode {
    /// Whether a key may provide effort for this request before provider
    /// adapters. Explicit levels (including none), disabled thinking and
    /// fixed budgets remain authoritative in default mode. Other fields
    /// keep their validation.
    pub fn should_apply(self, body: &serde_json::Value) -> bool {
        match self {
            Self::Force => true,
            Self::Passthrough => false,
            Self::Default => {
                let explicit_effort = body.get("reasoning_effort").is_some_and(|v| !v.is_null())
                    || body
                        .pointer("/reasoning/effort")
                        .is_some_and(|v| !v.is_null())
                    || body
                        .pointer("/thinking/effort")
                        .is_some_and(|v| !v.is_null())
                    || body
                        .pointer("/output_config/effort")
                        .is_some_and(|v| !v.is_null());
                let explicit_thinking = body.get("thinking").is_some_and(|v| {
                    !v.is_null()
                        && v.get("type").and_then(serde_json::Value::as_str) != Some("adaptive")
                });
                !explicit_effort && !explicit_thinking
            },
        }
    }

    /// Apply a selected effort according to this policy without changing
    /// unrelated fields.
    pub fn apply(self, effort: KeyReasoningEffort, body: &mut serde_json::Value, messages: bool) {
        if self.should_apply(body) {
            effort.apply(body, messages);
        }
        if self == Self::Force && !messages {
            if let Some(input) = body
                .get_mut("input")
                .and_then(serde_json::Value::as_array_mut)
            {
                for item in input {
                    if item.get("type").and_then(serde_json::Value::as_str)
                        == Some("configuration_update")
                        && item.pointer("/reasoning/effort").is_some()
                    {
                        item["reasoning"]["effort"] = serde_json::json!(effort.as_str());
                    }
                }
            }
        }
    }

    /// Stable API and database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Passthrough => "passthrough",
            Self::Force => "force",
        }
    }

    /// Decode a persisted policy, rejecting unknown values.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "default" => Some(Self::Default),
            "passthrough" => Some(Self::Passthrough),
            "force" => Some(Self::Force),
            _ => None,
        }
    }
}

/// Operator-selected effort. Each provider may use it as a default or force it
/// by policy.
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
    fn optional_modes_preserve_explicit_client_choices() {
        for input in [
            json!({"reasoning_effort":"low"}),
            json!({"reasoning":{"effort":"none","summary":"auto"}}),
            json!({"output_config":{"effort":"max"}}),
            json!({"thinking":{"type":"adaptive","effort":"low"}}),
            json!({"thinking":{"type":"disabled"}}),
            json!({"thinking":{"type":"enabled","budget_tokens":8192}}),
        ] {
            for mode in [KeyReasoningMode::Default, KeyReasoningMode::Passthrough] {
                for messages in [false, true] {
                    let mut actual = input.clone();
                    mode.apply(KeyReasoningEffort::Medium, &mut actual, messages);
                    assert_eq!(actual, input, "{mode:?}, messages={messages}");
                }
            }
        }
        let original = json!({"thinking":{"type":"adaptive","display":"omitted"}, "output_config":{"format":{"type":"json_schema"}}});
        let mut passthrough = original.clone();
        KeyReasoningMode::Passthrough.apply(KeyReasoningEffort::High, &mut passthrough, true);
        assert_eq!(passthrough, original);
        let mut default = original;
        KeyReasoningMode::Default.apply(KeyReasoningEffort::High, &mut default, true);
        assert_eq!(default["output_config"]["effort"], "high");
        assert_eq!(default["output_config"]["format"]["type"], "json_schema");
        assert_eq!(default["thinking"]["display"], "omitted");
    }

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
