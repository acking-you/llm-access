//! Shared decoding, refresh, and persistence encoding for managed credentials.

use llm_access_core::store::{AdminCursorAccountCredential, CursorUpstream, ProviderProxyConfig};

use crate::{
    provider::CursorCredential,
    providers::{
        cursor::auth::{cursor_credential_needs_refresh, refresh_managed_cursor_credential},
        grok::auth::{grok_credential_needs_refresh, refresh_managed_grok_credential},
    },
};

/// Decode one control-plane credential without losing its refresh material.
pub fn decode_admin_credential(
    credential: &AdminCursorAccountCredential,
) -> anyhow::Result<CursorCredential> {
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
    upstream: CursorUpstream,
    auth_json: &str,
    proxy: Option<ProviderProxyConfig>,
) -> anyhow::Result<CursorCredential> {
    decode_credential(account_name, upstream, auth_json, proxy)
}

fn decode_credential(
    account_name: &str,
    upstream: CursorUpstream,
    auth_json: &str,
    proxy: Option<ProviderProxyConfig>,
) -> anyhow::Result<CursorCredential> {
    let value: serde_json::Value = serde_json::from_str(auth_json)?;
    let access_token =
        json_string(&value, &["accessToken", "access_token", "access"]).ok_or_else(|| {
            anyhow::anyhow!("Cursor gateway account `{account_name}` has no access token")
        })?;
    let refresh_token = json_string(&value, &["refreshToken", "refresh_token", "refresh"]);
    let expires_at_ms = json_u64(&value, &["expires_at_ms", "expiresAtMs"]).or_else(|| {
        llm_access_core::store::jwt_expiry_unix_ms(&access_token)
            .and_then(|value| u64::try_from(value).ok())
    });
    let issuer = (upstream == CursorUpstream::Grok).then(|| {
        json_string(&value, &["issuer"])
            .unwrap_or_else(|| crate::providers::grok::auth::CANONICAL_ISSUER.to_string())
    });
    let client_id = (upstream == CursorUpstream::Grok).then(|| {
        json_string(&value, &["client_id", "clientId"])
            .unwrap_or_else(|| crate::providers::grok::auth::CLIENT_ID.to_string())
    });
    if issuer
        .as_deref()
        .is_some_and(|value| value != crate::providers::grok::auth::CANONICAL_ISSUER)
        || client_id
            .as_deref()
            .is_some_and(|value| value != crate::providers::grok::auth::CLIENT_ID)
    {
        anyhow::bail!("Grok account `{account_name}` has unsupported OAuth metadata");
    }
    Ok(CursorCredential {
        selected_team_id: value
            .get("selectedTeamId")
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok())),
        upstream,
        account_name: account_name.to_string(),
        access_token,
        refresh_token,
        api_key: json_string(&value, &["apiKey", "api_key"]),
        grok_bot_inference_renewal_credential: (upstream == CursorUpstream::GrokBot)
            .then(|| json_string(&value, &["grok_bot_inference_renewal_credential"]))
            .flatten(),
        expires_at_ms,
        issuer,
        client_id,
        proxy,
    })
}

/// Whether a managed credential should be rotated before dispatch.
pub fn credential_needs_refresh(credential: &CursorCredential) -> bool {
    match credential.upstream {
        CursorUpstream::Cursor | CursorUpstream::GrokBot => {
            cursor_credential_needs_refresh(credential)
        },
        CursorUpstream::Grok => grok_credential_needs_refresh(credential),
        CursorUpstream::Antigravity => credential
            .expires_at_ms
            .is_some_and(|expiry| expiry <= now_ms().saturating_add(300_000)),
    }
}

/// Refresh one provider credential while leaving persistence to the caller.
pub async fn refresh_managed_credential(
    credential: CursorCredential,
) -> anyhow::Result<Option<CursorCredential>> {
    match credential.upstream {
        CursorUpstream::Cursor => refresh_managed_cursor_credential(credential).await,
        CursorUpstream::Grok => refresh_managed_grok_credential(credential).await,
        CursorUpstream::GrokBot => {
            crate::providers::cursor::auth::refresh_desktop_cursor_credential(credential).await
        },
        CursorUpstream::Antigravity => refresh_antigravity_credential(credential).await,
    }
}

async fn refresh_antigravity_credential(
    mut credential: CursorCredential,
) -> anyhow::Result<Option<CursorCredential>> {
    let Some(refresh) = credential.refresh_token.clone() else {
        return Ok(None);
    };
    let client_id = std::env::var("ANTIGRAVITY_OAUTH_CLIENT_ID")
        .map_err(|_| anyhow::anyhow!("ANTIGRAVITY_OAUTH_CLIENT_ID is required"))?;
    let client_secret = std::env::var("ANTIGRAVITY_OAUTH_CLIENT_SECRET")
        .map_err(|_| anyhow::anyhow!("ANTIGRAVITY_OAUTH_CLIENT_SECRET is required"))?;
    let client = llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder(),
        credential.proxy.as_ref(),
    )?
    .build()?;
    let value: serde_json::Value = client
        .post("https://oauth2.googleapis.com/token")
        .form(&[
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
            ("refresh_token", refresh.as_str()),
            ("grant_type", "refresh_token"),
        ])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let Some(access) = value
        .get("access_token")
        .and_then(serde_json::Value::as_str)
    else {
        return Ok(None);
    };
    credential.access_token = access.to_string();
    if let Some(seconds) = value.get("expires_in").and_then(serde_json::Value::as_u64) {
        credential.expires_at_ms = Some(now_ms().saturating_add(seconds.saturating_mul(1000)));
    }
    Ok(Some(credential))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Refresh according to the credential's explicit upstream client contract.
/// Existing Agent credentials keep their current `/auth/refresh` protocol;
/// Desktop logins are tagged at creation and use Desktop's `/oauth/token`.
pub async fn refresh_managed_auth_json(
    auth_json: &str,
    credential: CursorCredential,
) -> anyhow::Result<Option<CursorCredential>> {
    let auth: serde_json::Value = serde_json::from_str(auth_json)?;
    if credential.upstream == CursorUpstream::Cursor
        && auth.get("oauth_client").and_then(serde_json::Value::as_str) == Some("cursor_desktop")
    {
        return crate::providers::cursor::auth::refresh_desktop_cursor_credential(credential).await;
    }
    refresh_managed_credential(credential).await
}

/// Replace access, refresh, and expiry fields while preserving provider
/// metadata.
pub fn encode_refreshed_auth_json(
    original_auth_json: &str,
    refreshed: &CursorCredential,
) -> anyhow::Result<String> {
    let mut value: serde_json::Value = serde_json::from_str(original_auth_json)?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("managed Cursor account auth is not a JSON object"))?;
    let access_default = match refreshed.upstream {
        CursorUpstream::Cursor | CursorUpstream::GrokBot => "accessToken",
        CursorUpstream::Grok => "access",
        CursorUpstream::Antigravity => "access_token",
    };
    replace_string_aliases(
        object,
        &["accessToken", "access_token", "access"],
        access_default,
        &refreshed.access_token,
    );
    if let Some(refresh_token) = refreshed.refresh_token.as_deref() {
        let refresh_default = match refreshed.upstream {
            CursorUpstream::Cursor | CursorUpstream::GrokBot => "refreshToken",
            CursorUpstream::Grok => "refresh",
            CursorUpstream::Antigravity => "refresh_token",
        };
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
    use llm_access_core::store::{AdminCursorAccountCredential, CursorUpstream};

    use super::{decode_admin_credential, encode_refreshed_auth_json};

    #[test]
    fn decoding_retains_grok_refresh_material() {
        let credential = decode_admin_credential(&AdminCursorAccountCredential {
            name: "grok-a".into(),
            upstream_provider: CursorUpstream::Grok,
            auth_json: r#"{"access":"access-a","refresh":"refresh-a","expires_at_ms":1234}"#.into(),
            proxy: None,
        })
        .expect("credential");

        assert_eq!(credential.refresh_token.as_deref(), Some("refresh-a"));
        assert_eq!(credential.expires_at_ms, Some(1234));
    }

    #[test]
    fn refreshed_encoding_updates_every_existing_alias() {
        let mut credential = decode_admin_credential(&AdminCursorAccountCredential {
            name: "cursor-a".into(),
            upstream_provider: CursorUpstream::Cursor,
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
