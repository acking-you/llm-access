//! Additive Kiro IDE 1.7.54 contracts. UI settings never grant model access.
use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Query parameters for feature discovery. Keep the profile in its header.
/// Optional includes are repeated query parameters, never a comma-joined list.
pub fn feature_query<'a>(version: &'a str, include: &[&'a str]) -> Vec<(&'static str, &'a str)> {
    let mut query = vec![("origin", "AI_EDITOR"), ("version", version)];
    query.extend(include.iter().map(|value| ("include", *value)));
    query
}

/// GET operation for notifications.
pub const LIST_NOTIFICATIONS: &str = "/List-Notifications";
/// GET operation for stored preferences.
pub const GET_USER_PREFERENCE: &str = "/Get-User-Preference";
/// POST operation for explicit preference patches.
pub const SET_USER_PREFERENCE: &str = "/Set-User-Preference";

/// Query parameters for the notification feed.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationQuery<'a> {
    /// Active profile.
    pub profile_arn: &'a str,
    /// Client origin, when provided.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<&'a str>,
    /// Desktop release version, when provided.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_version: Option<&'a str>,
}

/// Optional settings exposed by a profile.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OptInFeatures {
    /// Employee benefit preference, if present.
    pub employee_discount: Option<EmployeeDiscount>,
}

/// Runtime flags. Deliberately discard optional sensitive fields during
/// decoding.
#[derive(Deserialize)]
pub struct FeatureConfiguration {
    /// Feature names use the service's wire keys.
    #[serde(default)]
    pub configuration: HashMap<String, Value>,
}

/// Optional control-plane fields carried by a profile response.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileResponse {
    /// Preserve the account-specific profile without projecting it into a
    /// route.
    pub profile: Value,
    /// Profile governance authority.
    pub governance_authority: Option<String>,
    /// Optional enrollment offer.
    pub em_opt_in_offer: Option<String>,
}

/// Optional employee benefit in OptInFeatures.
#[derive(Deserialize)]
pub struct EmployeeDiscount {
    /// Service-defined toggle value.
    pub toggle: String,
}

/// Read-side model picker settings from Get-User-Preference.
#[derive(Deserialize, Default)]
pub struct StoredModelPicker {
    /// Hidden entries are still eligible for explicit requests.
    #[serde(default)]
    pub hidden: Vec<String>,
    /// User-selected display order.
    #[serde(default)]
    pub order: Vec<String>,
}

/// User preferences are independent of the gateway's authenticated fallback
/// graph.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserPreferences {
    /// Stored model visibility and display order.
    pub model_picker: Option<StoredModelPicker>,
    /// Consent information, unchanged from previous versions.
    pub model_consents: Option<Value>,
    /// Desktop fallback configuration.
    pub model_fallbacks: Option<Value>,
}

/// Write-side picker patch. Omitted fields must stay unchanged.
#[derive(Serialize)]
pub struct ModelPicker {
    /// Visibility keyed by model ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub visibility: Option<HashMap<String, String>>,
    /// Optional user-defined order.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order: Option<Vec<String>>,
}

/// Only explicitly requested preference changes are serialized.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PickerUpdate {
    /// Profile whose picker is being edited.
    pub profile_arn: String,
    /// Patch to apply.
    pub model_picker: ModelPicker,
}

/// List-Notifications response.
#[derive(Deserialize)]
pub struct Notifications {
    /// Notifications in provider order.
    pub notifications: Vec<Notification>,
}

/// A single operator notification. Never log arbitrary message content.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Notification {
    /// Opaque notification identifier.
    pub notification_id: String,
    /// Plain, untrusted text.
    pub content: String,
    /// Provider-defined severity.
    pub severity: String,
    /// Optional link, never followed automatically.
    pub learn_more_url: Option<String>,
}

/// Client conflict details on IdentityInUseException and CrewOfflineException.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientError {
    /// Provider message.
    pub message: String,
    /// Optional service timestamp on a conflict.
    pub takeover_after: Option<Value>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn picker_patch_keeps_other_preferences_and_runtime_flags_separate() {
        assert_eq!(feature_query("1.7.54", &["a", "b"]), [
            ("origin", "AI_EDITOR"),
            ("version", "1.7.54"),
            ("include", "a"),
            ("include", "b")
        ]);
        let prefs: UserPreferences = serde_json::from_value(
            json!({"modelPicker":{"hidden":["a"],"order":["b"]},"extra":true}),
        )
        .expect("preferences");
        let picker = prefs.model_picker.expect("picker");
        assert_eq!(picker.hidden, ["a"]);
        let patch = PickerUpdate {
            profile_arn: "profile".into(),
            model_picker: ModelPicker {
                visibility: None,
                order: Some(picker.order),
            },
        };
        assert_eq!(
            serde_json::to_value(patch).expect("patch"),
            json!({"profileArn":"profile","modelPicker":{"order":["b"]}})
        );
        let flags: FeatureConfiguration = serde_json::from_value(
            json!({"configuration":{"example":true},"attestationSecrets":[]}),
        )
        .expect("flags");
        assert_eq!(flags.configuration["example"], true);
        let notices: Notifications = serde_json::from_value(
            json!({"notifications":[{"notificationId":"1","content":"notice","severity":"INFO"}]}),
        )
        .expect("notices");
        assert_eq!(notices.notifications[0].notification_id, "1");
    }
}
