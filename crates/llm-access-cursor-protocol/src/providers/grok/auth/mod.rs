//! Grok OAuth refresh for credentials owned by the shared control plane.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use llm_access_core::store::ManagedAccountProvider;
use serde::Deserialize;
use url::Url;

use crate::provider::ManagedCredential;

pub const CANONICAL_ISSUER: &str = "https://auth.x.ai";
pub const CLIENT_ID: &str = "b1a00492-073a-47ea-816f-4c329264a828";
pub const REFRESH_SKEW_MS: u64 = 5 * 60 * 1_000;

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    token_endpoint: String,
}

#[derive(Deserialize)]
struct RefreshResponse {
    access_token: String,
    expires_in: u64,
    #[serde(default)]
    refresh_token: Option<String>,
}

/// Whether a managed Grok credential should be refreshed before dispatch.
pub fn grok_credential_needs_refresh(credential: &ManagedCredential) -> bool {
    credential
        .expires_at_ms
        .is_some_and(|expires| expires <= now_ms().saturating_add(REFRESH_SKEW_MS))
}

/// Refresh one Grok credential without owning or persisting account state.
///
/// The caller single-flights refresh and writes the returned credential back
/// through the shared `ManagedAccountStore`.
pub async fn refresh_managed_grok_credential(
    credential: ManagedCredential,
) -> anyhow::Result<Option<ManagedCredential>> {
    if credential.upstream != ManagedAccountProvider::Grok {
        anyhow::bail!("attempted Grok refresh for a non-Grok account");
    }
    let Some(refresh_token) = credential
        .refresh_token
        .as_deref()
        .map(str::trim)
        .filter(|token| !token.is_empty())
    else {
        return Ok(None);
    };
    let issuer = credential.issuer.as_deref().unwrap_or(CANONICAL_ISSUER);
    let client_id = credential.client_id.as_deref().unwrap_or(CLIENT_ID);
    if issuer != CANONICAL_ISSUER || client_id != CLIENT_ID {
        anyhow::bail!("unsupported Grok OAuth session");
    }

    let builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(20));
    let client = llm_access_support::provider_http::apply_provider_proxy(
        builder,
        credential.proxy.as_ref(),
    )?
    .build()?;
    let issuer_url = Url::parse(CANONICAL_ISSUER)?;
    let discovery_url = issuer_url.join("/.well-known/openid-configuration")?;
    let discovery: Discovery = client
        .get(discovery_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if discovery.issuer != CANONICAL_ISSUER {
        anyhow::bail!("Grok OIDC discovery issuer mismatch");
    }
    let endpoint = Url::parse(&discovery.token_endpoint)?;
    if endpoint.scheme() != "https" || endpoint.origin() != issuer_url.origin() {
        anyhow::bail!("Grok OIDC token endpoint is outside the canonical issuer");
    }
    let refreshed: RefreshResponse = client
        .post(endpoint)
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", client_id),
        ])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    if refreshed.access_token.trim().is_empty() || refreshed.expires_in == 0 {
        anyhow::bail!("invalid Grok token refresh response");
    }

    Ok(Some(ManagedCredential {
        selected_team_id: None,
        upstream: ManagedAccountProvider::Grok,
        account_name: credential.account_name,
        access_token: refreshed.access_token,
        refresh_token: refreshed
            .refresh_token
            .filter(|token| !token.trim().is_empty())
            .or(credential.refresh_token),
        api_key: None,
        grok_bot_inference_renewal_credential: None,
        expires_at_ms: Some(now_ms().saturating_add(refreshed.expires_in.saturating_mul(1_000))),
        issuer: Some(CANONICAL_ISSUER.into()),
        client_id: Some(CLIENT_ID.into()),
        proxy: credential.proxy,
    }))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_refresh_uses_skew() {
        let mut credential = ManagedCredential {
            selected_team_id: None,
            upstream: ManagedAccountProvider::Grok,
            account_name: "grok-a".into(),
            access_token: "access".into(),
            refresh_token: Some("refresh".into()),
            api_key: None,
            grok_bot_inference_renewal_credential: None,
            expires_at_ms: Some(now_ms().saturating_add(REFRESH_SKEW_MS - 1)),
            issuer: Some(CANONICAL_ISSUER.into()),
            client_id: Some(CLIENT_ID.into()),
            proxy: None,
        };
        assert!(grok_credential_needs_refresh(&credential));
        credential.expires_at_ms = Some(now_ms().saturating_add(REFRESH_SKEW_MS + 60_000));
        assert!(!grok_credential_needs_refresh(&credential));
    }
}
