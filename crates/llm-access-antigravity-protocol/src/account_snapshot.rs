//! Google identity, entitlement and model snapshots.
use std::time::Duration;

use anyhow::{Context, anyhow};
use llm_access_core::store::{
    ManagedAccountCredential, ManagedAccountIdentity, ManagedAccountModel,
    ManagedAccountModelQuota, ManagedAccountPlan, ManagedAccountSnapshot,
};
use llm_access_managed_protocol::account_snapshot::{
    RefreshedManagedAccountSnapshot, SnapshotUpstreamStatus,
};
use serde_json::Value;
#[cfg(test)]
use serde_json::json;
pub async fn fetch_snapshot(
    credential: &ManagedAccountCredential,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
    let auth: Value = serde_json::from_str(&credential.auth_json)?;
    let token = json_string(auth.get("tokens").unwrap_or(&auth), &[
        "accessToken",
        "access_token",
        "access",
    ])
    .ok_or_else(|| anyhow!("managed account has no access token"))?;
    let client = llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30)),
        credential.proxy.as_ref(),
    )?
    .build()?;
    fetch_antigravity_snapshot(&client, &token).await
}
async fn fetch_antigravity_snapshot(
    client: &reqwest::Client,
    access_token: &str,
) -> anyhow::Result<RefreshedManagedAccountSnapshot> {
    let user = fetch_google_userinfo(client, access_token).await?;
    let session = crate::cloud_code::fetch_project(client, access_token)
        .await
        .map_err(|(status, _)| SnapshotUpstreamStatus {
            provider: "Antigravity",
            status: status.as_u16(),
        })?;
    let value = &session.load_response;
    let subscription_tier = ["paidTier", "currentTier"].into_iter().find_map(|key| {
        value
            .get(key)
            .and_then(|tier| value_string(tier, "name").or_else(|| value_string(tier, "id")))
    });
    let mut warnings = antigravity_project_warnings(value, subscription_tier.as_deref());
    let catalog = crate::cloud_code::fetch_models(client, access_token, &session)
        .await
        .map_err(|(status, _)| SnapshotUpstreamStatus {
            provider: "Antigravity",
            status: status.as_u16(),
        })?;
    let models = parse_antigravity_models(&catalog);
    if models.is_empty() {
        warnings.push("Antigravity returned an empty model catalog".to_string());
    }

    let identity = ManagedAccountIdentity {
        email: value_string(&user, "email"),
        user_id: value_string(&user, "id"),
        first_name: value_string(&user, "given_name"),
        last_name: value_string(&user, "family_name"),
        subscription_tier: subscription_tier.clone(),
    };
    Ok(RefreshedManagedAccountSnapshot {
        email: identity.email.clone(),
        user_id: identity.user_id.clone(),
        snapshot: ManagedAccountSnapshot {
            identity,
            plan: Some(ManagedAccountPlan {
                name: subscription_tier,
                ..Default::default()
            }),
            usage: None,
            models,
            model_billed_usage: Vec::new(),
            cost_source: None,
            warnings,
            reset_credits: None,
        },
    })
}

async fn fetch_google_userinfo(
    client: &reqwest::Client,
    access_token: &str,
) -> anyhow::Result<Value> {
    let response = client
        .get("https://www.googleapis.com/oauth2/v2/userinfo")
        .bearer_auth(access_token)
        .header("user-agent", crate::cloud_code::user_agent())
        .send()
        .await
        .context("send Google userinfo request")?;
    let status = response.status();
    if !status.is_success() {
        return Err(SnapshotUpstreamStatus {
            provider: "Antigravity",
            status: status.as_u16(),
        }
        .into());
    }
    response
        .json()
        .await
        .context("decode Google userinfo response")
}

fn parse_antigravity_models(value: &Value) -> Vec<ManagedAccountModel> {
    value
        .get("models")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(id, model)| {
            let model_id = id.strip_prefix("models/").unwrap_or(id).trim();
            if model_id.is_empty() {
                return None;
            }
            Some(ManagedAccountModel {
                model_id: model_id.to_string(),
                display_model_id: Some(model_id.to_string()),
                display_name: value_string(model, "displayName"),
                max_mode: None,
                aliases: Vec::new(),
                context_window: value_u64(model, "maxTokens"),
                max_completion_tokens: value_u64(model, "maxOutputTokens"),
                quota: model
                    .get("quotaInfo")
                    .filter(|quota| quota.is_object())
                    .map(|quota| ManagedAccountModelQuota {
                        remaining_fraction: quota
                            .get("remainingFraction")
                            .and_then(Value::as_f64)
                            .filter(|fraction| {
                                fraction.is_finite() && (0.0..=1.0).contains(fraction)
                            }),
                        reset_at: value_string(quota, "resetTime"),
                    }),
            })
        })
        .collect()
}

fn antigravity_ineligible_tier_warnings(value: &Value) -> Vec<String> {
    value
        .get("ineligibleTiers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|ineligible| {
            let tier_name = value_string(ineligible, "tierName")
                .or_else(|| value_string(ineligible, "tierId"))
                .unwrap_or_else(|| "unknown".to_string());
            let reason_code = value_string(ineligible, "reasonCode");
            let reason_message = value_string(ineligible, "reasonMessage");
            let reason = match (reason_code, reason_message) {
                (Some(code), Some(message)) => format!("{code} — {message}"),
                (Some(code), None) => code,
                (None, Some(message)) => message,
                (None, None) => "no reason provided".to_string(),
            };
            format!("Antigravity tier '{tier_name}' is unavailable: {reason}")
        })
        .collect()
}

fn antigravity_project_warnings(value: &Value, selected_tier: Option<&str>) -> Vec<String> {
    if selected_tier.is_some() { Vec::new() } else { antigravity_ineligible_tier_warnings(value) }
}

fn json_string(value: &Value, fields: &[&str]) -> Option<String> {
    fields.iter().find_map(|field| value_string(value, field))
}

fn value_string(value: &Value, field: &str) -> Option<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}


fn value_u64(value: &Value, field: &str) -> Option<u64> {
    let value = value.get(field)?;
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse::<u64>().ok())
}


#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn catalog_keeps_advertised_argon_ids_without_inventing_entitlements() {
        let models = parse_antigravity_models(&json!({"models": {
            "gemini-4-argon-low": {"model":"MODEL_PLACEHOLDER_M400","displayName":"Gemini 4 Argon (Low)","maxTokens":1048576,"maxOutputTokens":65536,"quotaInfo":null},
            "gemini-4-argon-medium": {},
            "gemini-4-argon-high": {}
        }, "tieredModelIds":{"pro":["gemini-4-argon-high"]}}));
        assert_eq!(models.len(), 3);
        let low = models
            .iter()
            .find(|model| model.model_id == "gemini-4-argon-low")
            .unwrap();
        assert_eq!(low.context_window, Some(1048576));
        assert_eq!(low.max_completion_tokens, Some(65536));
        assert!(low.quota.is_none());
        for value in [json!({}), json!({"models":null}), json!({"models":{}})] {
            assert!(parse_antigravity_models(&value).is_empty());
        }
        let models = parse_antigravity_models(&json!({"models":{"gemini-3.8-flash-low":{}}}));
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].model_id, "gemini-3.8-flash-low");
    }

    #[test]
    fn model_quota_preserves_zero_unknown_reset_and_fraction_precision() {
        let models = parse_antigravity_models(&json!({"models": {
            "gemini-full": {"quotaInfo": {"remainingFraction": 0.9593925, "resetTime": "2026-09-13T13:28:23Z"}},
            "gemini-empty": {"quotaInfo": {"remainingFraction": 0}},
            "gemini-unknown": {},
            "gemini-invalid": {"quotaInfo": {"remainingFraction": 1.5}},
            "gemini-unreported": {"quotaInfo": {"resetTime": "2026-09-13T13:28:23Z"}}
        }}));
        let quota = |id: &str| {
            models
                .iter()
                .find(|model| model.model_id == id)
                .expect("model")
                .quota
                .as_ref()
        };
        assert_eq!(quota("gemini-full").expect("quota").remaining_fraction, Some(0.9593925));
        assert_eq!(
            quota("gemini-full").expect("quota").reset_at.as_deref(),
            Some("2026-09-13T13:28:23Z")
        );
        assert_eq!(quota("gemini-empty").expect("quota").remaining_fraction, Some(0.0));
        assert!(quota("gemini-unknown").is_none());
        assert_eq!(quota("gemini-invalid").expect("quota").remaining_fraction, None);
        assert_eq!(
            quota("gemini-unreported")
                .expect("quota")
                .remaining_fraction,
            None
        );
    }

    #[test]
    fn antigravity_snapshot_preserves_ineligible_tier_reason() {
        let warnings = antigravity_ineligible_tier_warnings(&json!({
            "ineligibleTiers": [{
                "tierId": "free-tier",
                "tierName": "Antigravity",
                "reasonCode": "UNSUPPORTED_LOCATION",
                "reasonMessage": "Your current account is not eligible in this location."
            }]
        }));
        assert_eq!(warnings, vec![
            "Antigravity tier 'Antigravity' is unavailable: UNSUPPORTED_LOCATION — Your current \
             account is not eligible in this location."
        ]);
    }

    #[test]
    fn antigravity_paid_current_tier_suppresses_free_location_warning() {
        let value = json!({
            "currentTier": {"name": "Google AI Pro"},
            "ineligibleTiers": [{
                "tierName": "Antigravity",
                "reasonCode": "UNSUPPORTED_LOCATION"
            }]
        });
        let tier = value
            .get("currentTier")
            .and_then(|tier| value_string(tier, "name").or_else(|| value_string(tier, "id")));
        assert_eq!(antigravity_project_warnings(&value, tier.as_deref()), Vec::<String>::new());
    }
}
