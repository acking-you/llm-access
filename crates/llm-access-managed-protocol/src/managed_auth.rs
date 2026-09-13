//! Managed credential storage codec; no upstream network operations.
use llm_access_core::store::{
    ManagedAccountCredential, ManagedAccountProvider, ProviderProxyConfig,
};

use crate::provider::ManagedCredential;
/// Decode one control-plane credential without losing its refresh material.
pub fn decode_admin_credential(
    credential: &ManagedAccountCredential,
) -> anyhow::Result<ManagedCredential> {
    decode_credential(
        &credential.name,
        credential.upstream_provider,
        &credential.auth_json,
        credential.proxy.clone(),
    )
}

/// Decode one request-route credential without consulting the control store.
pub fn decode_route_credential(
    account_name: &str,
    upstream: ManagedAccountProvider,
    auth_json: &str,
    proxy: Option<ProviderProxyConfig>,
) -> anyhow::Result<ManagedCredential> {
    decode_credential(account_name, upstream, auth_json, proxy)
}

fn decode_credential(
    account_name: &str,
    upstream: ManagedAccountProvider,
    auth_json: &str,
    proxy: Option<ProviderProxyConfig>,
) -> anyhow::Result<ManagedCredential> {
    let root: serde_json::Value = serde_json::from_str(auth_json)?;
    let value = root.get("tokens").unwrap_or(&root);
    let access_token = json_string(value, &["accessToken", "access_token", "access"])
        .ok_or_else(|| anyhow::anyhow!("Managed account `{account_name}` has no access token"))?;
    let refresh_token = json_string(value, &["refreshToken", "refresh_token", "refresh"]);
    let expires_at_ms = json_u64(value, &["expires_at_ms", "expiresAtMs"]).or_else(|| {
        llm_access_core::store::jwt_expiry_unix_ms(&access_token)
            .and_then(|value| u64::try_from(value).ok())
    });
    let issuer = json_string(value, &["issuer"]);
    let client_id = json_string(value, &["client_id", "clientId"]);
    Ok(ManagedCredential {
        selected_team_id: value
            .get("selectedTeamId")
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok())),
        upstream,
        account_name: account_name.to_string(),
        access_token,
        refresh_token,
        api_key: json_string(value, &["apiKey", "api_key"]),
        grok_bot_inference_renewal_credential: json_string(value, &[
            "grok_bot_inference_renewal_credential",
        ]),
        expires_at_ms,
        issuer,
        client_id,
        proxy,
    })
}

/// Replace access, refresh, and expiry fields while preserving provider
/// metadata.
pub fn encode_refreshed_auth_json(
    original_auth_json: &str,
    refreshed: &ManagedCredential,
) -> anyhow::Result<String> {
    let mut value: serde_json::Value = serde_json::from_str(original_auth_json)?;
    let target = if value.get("tokens").is_some() { &mut value["tokens"] } else { &mut value };
    let object = target
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("managed account auth is not a JSON object"))?;
    let access_default = "access_token";
    replace_string_aliases(
        object,
        &["accessToken", "access_token", "access"],
        access_default,
        &refreshed.access_token,
    );
    if let Some(refresh_token) = refreshed.refresh_token.as_deref() {
        let refresh_default = "refresh_token";
        replace_string_aliases(
            object,
            &["refreshToken", "refresh_token", "refresh"],
            refresh_default,
            refresh_token,
        );
    }
    if let Some(expires_at_ms) = refreshed.expires_at_ms {
        let mut replaced = false;
        for name in ["expires_at_ms", "expiresAtMs"] {
            if object.contains_key(name) {
                object.insert(name.to_string(), serde_json::json!(expires_at_ms));
                replaced = true;
            }
        }
        if !replaced {
            object.insert("expires_at_ms".to_string(), serde_json::json!(expires_at_ms));
        }
    }
    serde_json::to_string(&value).map_err(Into::into)
}

fn replace_string_aliases(
    object: &mut serde_json::Map<String, serde_json::Value>,
    aliases: &[&str],
    default_name: &str,
    replacement: &str,
) {
    let mut replaced = false;
    for name in aliases {
        if object.contains_key(*name) {
            object.insert((*name).to_string(), serde_json::Value::String(replacement.to_string()));
            replaced = true;
        }
    }
    if !replaced {
        object.insert(default_name.to_string(), serde_json::Value::String(replacement.to_string()));
    }
}

fn json_string(value: &serde_json::Value, fields: &[&str]) -> Option<String> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(serde_json::Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn json_u64(value: &serde_json::Value, fields: &[&str]) -> Option<u64> {
    fields
        .iter()
        .find_map(|field| value.get(*field).and_then(serde_json::Value::as_u64))
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::{ManagedAccountCredential, ManagedAccountProvider};

    use super::{decode_admin_credential, encode_refreshed_auth_json};

    #[test]
    fn decoding_retains_grok_refresh_material() {
        let credential = decode_admin_credential(&ManagedAccountCredential {
            name: "grok-a".into(),
            upstream_provider: ManagedAccountProvider::Grok,
            auth_json: r#"{"access":"access-a","refresh":"refresh-a","expires_at_ms":1234}"#.into(),
            proxy: None,
        })
        .expect("credential");

        assert_eq!(credential.refresh_token.as_deref(), Some("refresh-a"));
        assert_eq!(credential.expires_at_ms, Some(1234));
    }

    #[test]
    fn refreshed_encoding_updates_every_existing_alias() {
        let mut credential = decode_admin_credential(&ManagedAccountCredential {
            name: "cursor-a".into(),
            upstream_provider: ManagedAccountProvider::Cursor,
            auth_json: r#"{"accessToken":"old","access":"old","refreshToken":"old-refresh"}"#
                .into(),
            proxy: None,
        })
        .expect("credential");
        credential.access_token = "new".into();
        credential.refresh_token = Some("new-refresh".into());
        credential.expires_at_ms = Some(9999);

        let encoded = encode_refreshed_auth_json(
            r#"{"accessToken":"old","access":"old","refreshToken":"old-refresh"}"#,
            &credential,
        )
        .expect("encoded auth");
        let value: serde_json::Value = serde_json::from_str(&encoded).expect("auth json");
        assert_eq!(value["accessToken"], "new");
        assert_eq!(value["access"], "new");
        assert_eq!(value["refreshToken"], "new-refresh");
        assert_eq!(value["expires_at_ms"], 9999);
    }
}
