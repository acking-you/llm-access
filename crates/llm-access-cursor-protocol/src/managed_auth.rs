//! Shared decoding, refresh, and persistence encoding for managed credentials.

use llm_access_core::store::{
    ManagedAccountCredential, ManagedAccountProvider, ProviderProxyConfig,
};

use crate::{
    provider::ManagedCredential,
    providers::{
        cursor::auth::{cursor_credential_needs_refresh, refresh_managed_cursor_credential},
        grok::auth::{grok_credential_needs_refresh, refresh_managed_grok_credential},
    },
};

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
    let issuer = (upstream == ManagedAccountProvider::Grok).then(|| {
        json_string(&value, &["issuer"])
            .unwrap_or_else(|| crate::providers::grok::auth::CANONICAL_ISSUER.to_string())
    });
    let client_id = (upstream == ManagedAccountProvider::Grok).then(|| {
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
    Ok(ManagedCredential {
        selected_team_id: value
            .get("selectedTeamId")
            .and_then(|v| v.as_i64().or_else(|| v.as_str()?.parse().ok())),
        upstream,
        account_name: account_name.to_string(),
        access_token,
        refresh_token,
        api_key: json_string(&value, &["apiKey", "api_key"]),
        grok_bot_inference_renewal_credential: (upstream == ManagedAccountProvider::GrokBot)
            .then(|| json_string(&value, &["grok_bot_inference_renewal_credential"]))
            .flatten(),
        expires_at_ms,
        issuer,
        client_id,
        proxy,
    })
}

/// Whether a managed credential should be rotated before dispatch.
pub fn credential_needs_refresh(credential: &ManagedCredential) -> bool {
    match credential.upstream {
        ManagedAccountProvider::Cursor | ManagedAccountProvider::GrokBot => {
            cursor_credential_needs_refresh(credential)
        },
        ManagedAccountProvider::Grok => grok_credential_needs_refresh(credential),
        _ => false,
    }
}

/// Refresh one provider credential while leaving persistence to the caller.
pub async fn refresh_managed_credential(
    credential: ManagedCredential,
) -> anyhow::Result<Option<ManagedCredential>> {
    match credential.upstream {
        ManagedAccountProvider::Cursor => refresh_managed_cursor_credential(credential).await,
        ManagedAccountProvider::Grok => refresh_managed_grok_credential(credential).await,
        ManagedAccountProvider::GrokBot => {
            crate::providers::cursor::auth::refresh_desktop_cursor_credential(credential).await
        },
        _ => anyhow::bail!("account provider is outside the Cursor/Grok scope"),
    }
}

/// Refresh according to the credential's explicit upstream client contract.
/// Existing Agent credentials keep their current `/auth/refresh` protocol;
/// Desktop logins are tagged at creation and use Desktop's `/oauth/token`.
pub async fn refresh_managed_auth_json(
    auth_json: &str,
    credential: ManagedCredential,
) -> anyhow::Result<Option<ManagedCredential>> {
    let auth: serde_json::Value = serde_json::from_str(auth_json)?;
    if credential.upstream == ManagedAccountProvider::Cursor
        && auth.get("oauth_client").and_then(serde_json::Value::as_str) == Some("cursor_desktop")
    {
        return crate::providers::cursor::auth::refresh_desktop_cursor_credential(credential).await;
    }
    refresh_managed_credential(credential).await
}

pub use llm_access_managed_protocol::managed_auth::encode_refreshed_auth_json;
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
