//! Managed Cursor credential helpers.
//!
//! Credential persistence and account selection live in the shared
//! `llm-access` control plane. This module only decodes bearer identity and
//! performs Cursor's provider-specific refresh request.

use std::{fmt, time::Duration};

use base64::Engine;
use llm_access_core::store::{ManagedAccountProvider, ProviderProxyConfig};
use sha2::{Digest, Sha256};

use crate::{config, provider::ManagedCredential};

const REFRESH_SKEW_MS: u64 = 60 * 1_000;

/// Credential shape consumed by the Cursor request implementation.
#[derive(Clone, PartialEq, Eq)]
pub struct CursorAuth {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub api_key: Option<String>,
    pub expires: Option<u64>,
    pub user_id: Option<String>,
    pub email: Option<String>,
    pub source: String,
    pub proxy: Option<ProviderProxyConfig>,
}

impl fmt::Debug for CursorAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CursorAuth")
            .field("has_access_token", &!self.access_token.is_empty())
            .field("has_refresh_token", &self.refresh_token.is_some())
            .field("has_api_key", &self.api_key.is_some())
            .field("expires", &self.expires)
            .field("user_id", &self.user_id)
            .field("email", &self.email)
            .field("source", &self.source)
            .field("proxy_configured", &self.proxy.is_some())
            .finish()
    }
}

impl CursorAuth {
    /// Convert a credential already authenticated and admitted by llm-access.
    pub fn from_managed(credential: ManagedCredential) -> Self {
        let claims = parse_jwt_claims(&credential.access_token);
        Self {
            expires: credential
                .expires_at_ms
                .or_else(|| token_expiry_ms(&credential.access_token)),
            user_id: claim_string(claims.as_ref(), "sub"),
            email: claim_string(claims.as_ref(), "email"),
            source: format!("managed:{}", credential.account_name),
            access_token: credential.access_token,
            refresh_token: credential.refresh_token,
            api_key: credential.api_key,
            proxy: credential.proxy,
        }
    }
}

/// Whether a managed Cursor credential should be refreshed before dispatch.
pub fn cursor_credential_needs_refresh(credential: &ManagedCredential) -> bool {
    credential
        .expires_at_ms
        .is_some_and(|expires| expires <= now_ms().saturating_add(REFRESH_SKEW_MS))
}

/// Refresh one shared-control-plane credential through Cursor's auth API.
///
/// `None` represents a rejected or absent refresh token. Persistence remains
/// the caller's responsibility so this provider module never owns accounts.
pub async fn refresh_managed_cursor_credential(
    credential: ManagedCredential,
) -> anyhow::Result<Option<ManagedCredential>> {
    if credential.upstream != ManagedAccountProvider::Cursor {
        anyhow::bail!("attempted Cursor refresh for a non-Cursor account");
    }
    let Some(refresh_token) = credential
        .refresh_token
        .as_deref()
        .map(str::trim)
        .filter(|token| !token.is_empty())
    else {
        return Ok(None);
    };

    let builder = llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder().timeout(Duration::from_secs(20)),
        credential.proxy.as_ref(),
    )?;
    let response = builder
        .build()?
        .post(format!("{}/auth/refresh", config::cursor_auth_base_url().trim_end_matches('/')))
        .header("content-type", "application/json")
        .bearer_auth(refresh_token)
        .body("{}")
        .send()
        .await?;
    let status = response.status();
    if is_definitive_cursor_refresh_rejection(status) {
        return Ok(None);
    }
    let response = response.error_for_status()?;
    let value = response.json::<serde_json::Value>().await?;
    let access_token = json_string(&value, &["accessToken", "access_token"])
        .ok_or_else(|| anyhow::anyhow!("Cursor refresh response has no access token"))?;
    let rotated_refresh =
        json_string(&value, &["refreshToken", "refresh_token"]).or(credential.refresh_token);
    let expires_at_ms = token_expiry_ms(&access_token);
    Ok(Some(ManagedCredential {
        selected_team_id: credential.selected_team_id,
        upstream: credential.upstream,
        account_name: credential.account_name,
        access_token,
        refresh_token: rotated_refresh,
        api_key: credential.api_key,
        grok_bot_inference_renewal_credential: credential.grok_bot_inference_renewal_credential,
        expires_at_ms,
        issuer: credential.issuer,
        client_id: credential.client_id,
        proxy: credential.proxy,
    }))
}

fn is_definitive_cursor_refresh_rejection(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::BAD_REQUEST
            | reqwest::StatusCode::UNAUTHORIZED
            | reqwest::StatusCode::FORBIDDEN
    )
}

/// Cursor Desktop 3.18.25's `_performAccessTokenRefresh` wire contract.
pub async fn refresh_desktop_cursor_credential(
    credential: ManagedCredential,
) -> anyhow::Result<Option<ManagedCredential>> {
    refresh_desktop_cursor_credential_at(credential, &config::cursor_auth_base_url()).await
}

async fn refresh_desktop_cursor_credential_at(
    mut credential: ManagedCredential,
    base: &str,
) -> anyhow::Result<Option<ManagedCredential>> {
    if !matches!(
        credential.upstream,
        ManagedAccountProvider::Cursor | ManagedAccountProvider::GrokBot
    ) {
        anyhow::bail!("attempted Cursor Desktop refresh for a non-Cursor account");
    }
    let Some(refresh) = credential
        .refresh_token
        .as_deref()
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    let client = llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .redirect(reqwest::redirect::Policy::none()),
        credential.proxy.as_ref(),
    )?
    .build()?;
    let response = client
        .post(format!("{}/oauth/token", base.trim_end_matches('/')))
        .header(
            "x-cursor-client-type",
            if credential.upstream == ManagedAccountProvider::GrokBot { "sand" } else { "ide" },
        )
        .json(&serde_json::json!({
            "grant_type": "refresh_token", "client_id": "KbZUR41cY7W6zRSdpSUJ7I7mLYBKOCmB",
            "refresh_token": refresh,
        }))
        .send()
        .await?;
    if is_definitive_cursor_refresh_rejection(response.status()) {
        return Ok(None);
    }
    let response: serde_json::Value = response.error_for_status()?.json().await?;
    if response
        .get("shouldLogout")
        .and_then(serde_json::Value::as_bool)
        == Some(true)
    {
        return Ok(None);
    }
    let access = json_string(&response, &["access_token"])
        .ok_or_else(|| anyhow::anyhow!("Cursor Desktop refresh returned no access token"))?;
    credential.expires_at_ms = token_expiry_ms(&access);
    // Desktop explicitly calls storeAccessRefreshToken(access_token, access_token).
    credential.refresh_token = if credential.upstream == ManagedAccountProvider::GrokBot {
        json_string(&response, &["refresh_token"]).or(credential.refresh_token)
    } else {
        Some(access.clone())
    };
    credential.access_token = access;
    Ok(Some(credential))
}

fn json_string(value: &serde_json::Value, names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| value.get(*name).and_then(serde_json::Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Stable one-way identity for account-scoped provider runtime state.
///
/// Cursor rotates access JWTs. Prefer a stable subject, then normalized email,
/// and hash the opaque bearer only when neither claim exists.
pub fn cursor_account_digest(token: &str) -> String {
    let claims = parse_jwt_claims(token);
    let subject = claim_str(claims.as_ref(), "sub");
    let email = claim_str(claims.as_ref(), "email").map(str::to_ascii_lowercase);
    let mut digest = Sha256::new();
    digest.update(b"llm-access-cursor:cursor-account:v1\0");
    if let Some(subject) = subject {
        digest.update(b"sub\0");
        digest.update(subject.as_bytes());
    } else if let Some(email) = email {
        digest.update(b"email\0");
        digest.update(email.as_bytes());
    } else {
        digest.update(b"token\0");
        digest.update(token.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

/// Client-facing detail for a managed credential that cannot be refreshed.
pub fn expired_auth_message(auth: &CursorAuth) -> String {
    let expires = auth
        .expires
        .map(|value| value.to_string())
        .unwrap_or_else(|| "unknown".into());
    format!(
        "Cursor access token from {} is expired or near expiry ({expires}); update the shared \
         Cursor account credential",
        auth.source
    )
}

fn token_expiry_ms(token: &str) -> Option<u64> {
    parse_jwt_claims(token)?
        .get("exp")?
        .as_u64()
        .map(|seconds| seconds.saturating_mul(1_000))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

fn claim_string(claims: Option<&serde_json::Value>, name: &str) -> Option<String> {
    claim_str(claims, name).map(str::to_string)
}

fn claim_str<'a>(claims: Option<&'a serde_json::Value>, name: &str) -> Option<&'a str> {
    claims?
        .get(name)?
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn parse_jwt_claims(token: &str) -> Option<serde_json::Value> {
    let payload = token.split('.').nth(1)?;
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| {
            let padded = format!("{payload}{}", "=".repeat((4 - payload.len() % 4) % 4));
            base64::engine::general_purpose::URL_SAFE.decode(padded)
        })
        .ok()?;
    serde_json::from_slice(&decoded).ok()
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::ManagedAccountProvider;

    use super::{
        cursor_account_digest, is_definitive_cursor_refresh_rejection,
        refresh_managed_cursor_credential,
    };
    use crate::provider::ManagedCredential;

    #[test]
    fn opaque_tokens_have_distinct_stable_digests() {
        assert_eq!(cursor_account_digest("a"), cursor_account_digest("a"));
        assert_ne!(cursor_account_digest("a"), cursor_account_digest("b"));
    }

    #[tokio::test]
    async fn refresh_rejects_non_cursor_credentials_before_network_io() {
        let result = refresh_managed_cursor_credential(ManagedCredential {
            selected_team_id: None,
            upstream: ManagedAccountProvider::Grok,
            account_name: "grok-account".into(),
            access_token: "access".into(),
            refresh_token: Some("refresh".into()),
            api_key: None,
            grok_bot_inference_renewal_credential: None,
            expires_at_ms: None,
            issuer: None,
            client_id: None,
            proxy: None,
        })
        .await;

        assert!(result.is_err());
    }

    #[test]
    fn refresh_only_treats_account_rejections_as_dead_credentials() {
        assert!(is_definitive_cursor_refresh_rejection(reqwest::StatusCode::BAD_REQUEST));
        assert!(is_definitive_cursor_refresh_rejection(reqwest::StatusCode::UNAUTHORIZED));
        assert!(is_definitive_cursor_refresh_rejection(reqwest::StatusCode::FORBIDDEN));
        assert!(!is_definitive_cursor_refresh_rejection(reqwest::StatusCode::TOO_MANY_REQUESTS));
        assert!(!is_definitive_cursor_refresh_rejection(reqwest::StatusCode::SERVICE_UNAVAILABLE));
    }
}

#[cfg(test)]
mod bot_refresh_tests {
    use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
    use serde_json::{Value, json};

    use super::*;

    #[tokio::test]
    async fn grok_bot_keeps_rotated_refresh_token_and_team_while_desktop_uses_access() {
        async fn token(
            State(rotate): State<bool>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> Json<Value> {
            assert!(matches!(headers["x-cursor-client-type"].to_str().unwrap(), "sand" | "ide"));
            assert_eq!(body["refresh_token"], "old-refresh");
            assert_eq!(body["client_id"], "KbZUR41cY7W6zRSdpSUJ7I7mLYBKOCmB");
            Json(if rotate {
                json!({"access_token":"new-access","refresh_token":"new-refresh"})
            } else {
                json!({"access_token":"new-access"})
            })
        }
        for rotate in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(
                    listener,
                    Router::new()
                        .route("/oauth/token", post(token))
                        .with_state(rotate),
                )
                .await
                .unwrap();
            });
            for upstream in [ManagedAccountProvider::GrokBot, ManagedAccountProvider::Cursor] {
                let credential = ManagedCredential {
                    upstream,
                    account_name: "refresh-test".into(),
                    access_token: "old-access".into(),
                    refresh_token: Some("old-refresh".into()),
                    selected_team_id: Some(42),
                    api_key: None,
                    grok_bot_inference_renewal_credential: None,
                    expires_at_ms: None,
                    issuer: None,
                    client_id: None,
                    proxy: None,
                };
                let refreshed = refresh_desktop_cursor_credential_at(credential, &base)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(refreshed.selected_team_id, Some(42));
                let expected = if upstream == ManagedAccountProvider::Cursor {
                    "new-access"
                } else if rotate {
                    "new-refresh"
                } else {
                    "old-refresh"
                };
                assert_eq!(refreshed.refresh_token.as_deref(), Some(expected));
            }
            server.abort();
        }
    }
}
