//! Kiro model -> account-group / direct-channel preference helpers.
//!
//! ```text
//! raw request model
//!        |
//!        +-- exact preference hit --> preferred account set
//!        |
//!        +-- no hit ---------------> existing affinity/order rules
//! ```

use std::collections::BTreeMap;

/// Per-key exact model-name to Kiro account-group preference map.
pub type KiroModelGroupPreferences = BTreeMap<String, String>;
/// Per-key exact model-name to direct Anthropic channel preference map.
pub type KiroModelChannelPreferences = BTreeMap<String, String>;

/// Normalize admin-supplied model preference rules.
pub fn normalize_kiro_model_group_preferences(
    input: KiroModelGroupPreferences,
) -> KiroModelGroupPreferences {
    normalize_model_preferences(input)
}

/// Normalize admin-supplied direct-channel preference rules.
pub fn normalize_kiro_model_channel_preferences(
    input: KiroModelChannelPreferences,
) -> KiroModelChannelPreferences {
    normalize_model_preferences(input)
}

fn normalize_model_preferences(input: BTreeMap<String, String>) -> BTreeMap<String, String> {
    input
        .into_iter()
        .filter_map(|(model, target)| {
            let model = model.trim();
            let target = target.trim();
            (!model.is_empty() && !target.is_empty())
                .then(|| (model.to_string(), target.to_string()))
        })
        .collect()
}

/// Resolve one exact model-name preference.
pub fn kiro_model_group_preference<'a>(
    preferences: &'a KiroModelGroupPreferences,
    model: &str,
) -> Option<&'a str> {
    preferences.get(model.trim()).map(String::as_str)
}

/// Resolve one exact direct-channel preference.
pub fn kiro_model_channel_preference<'a>(
    preferences: &'a KiroModelChannelPreferences,
    model: &str,
) -> Option<&'a str> {
    preferences.get(model.trim()).map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_model_group_preferences_by_trimming_and_dropping_empty_entries() {
        let normalized = normalize_kiro_model_group_preferences(BTreeMap::from([
            (" claude-sonnet-4 ".to_string(), " group-sonnet ".to_string()),
            ("".to_string(), "group-empty-model".to_string()),
            ("claude-opus-4".to_string(), " ".to_string()),
        ]));

        assert_eq!(
            normalized,
            BTreeMap::from([("claude-sonnet-4".to_string(), "group-sonnet".to_string())])
        );
    }

    #[test]
    fn normalizes_model_channel_preferences_by_trimming_and_dropping_empty_entries() {
        let normalized = normalize_kiro_model_channel_preferences(BTreeMap::from([
            (" claude-fable-5 ".to_string(), " dario ".to_string()),
            ("".to_string(), "channel-empty-model".to_string()),
            ("claude-opus-4".to_string(), " ".to_string()),
        ]));

        assert_eq!(
            normalized,
            BTreeMap::from([("claude-fable-5".to_string(), "dario".to_string())])
        );
    }

    #[test]
    fn resolves_model_group_preferences_by_exact_model_name() {
        let preferences =
            BTreeMap::from([("claude-sonnet-4".to_string(), "group-sonnet".to_string())]);

        assert_eq!(
            kiro_model_group_preference(&preferences, "claude-sonnet-4"),
            Some("group-sonnet")
        );
        assert_eq!(kiro_model_group_preference(&preferences, "claude-sonnet"), None);
    }

    #[test]
    fn resolves_model_channel_preferences_by_exact_model_name() {
        let preferences = BTreeMap::from([("claude-fable-5".to_string(), "dario".to_string())]);

        assert_eq!(kiro_model_channel_preference(&preferences, "claude-fable-5"), Some("dario"));
        assert_eq!(kiro_model_channel_preference(&preferences, "claude-fable"), None);
    }
}
