//! Provider-specific credential metadata and logout, shared by OAuth admin.

use std::time::Duration;

use anyhow::Context;
use base64::Engine;
/// Public client registration used by the current Codex login implementation.
pub use llm_access_core::store::CODEX_OAUTH_CLIENT_ID as CODEX_CLIENT_ID;
use llm_access_core::store::{
    ManagedAccountCredential, ManagedAccountProvider, ProviderProxyConfig,
};
use llm_access_managed_protocol::{account_snapshot, managed_auth};
use llm_access_store::oauth::{OAuthCredential, OAuthProvider};
use serde_json::{json, Value};
/// Public client registration used by Cursor Desktop 3.18.25.
pub const CURSOR_DESKTOP_CLIENT_ID: &str = "KbZUR41cY7W6zRSdpSUJ7I7mLYBKOCmB";

/// Stable observation categories; never persist a provider body or request URL.
pub(super) fn check_error_code(provider: OAuthProvider, error: &anyhow::Error) -> &'static str {
    let status = account_snapshot::snapshot_http_status(error).or_else(|| {
        error.chain().find_map(|cause| {
            cause
                .downcast_ref::<crate::codex_status::OAuthUsageHttpStatus>()
                .map(|status| status.0)
                .or_else(|| {
                    cause
                        .downcast_ref::<reqwest::Error>()
                        .and_then(|error| error.status())
                        .map(|status| status.as_u16())
                })
        })
    });
    if status == Some(401)
        || (provider == OAuthProvider::Codex
            && llm_access_core::store::is_terminal_codex_auth_error(&error.to_string()))
    {
        "authentication_rejected"
    } else if matches!(status, Some(402 | 429)) {
        "quota_limited"
    } else if error.chain().any(|cause| {
        cause
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|error| error.is_connect() || error.is_timeout())
    }) {
        "transport_error"
    } else {
        "provider_check_failed"
    }
}

/// Extract display metadata. JWT claims here are labels, never authorization.
pub fn credential_metadata(provider: OAuthProvider, raw: &str) -> anyhow::Result<Value> {
    let root: Value = serde_json::from_str(raw)?;
    let tokens = root.get("tokens").unwrap_or(&root);
    let access = token_string(tokens, &["access_token", "accessToken", "access"]);
    let refresh = token_string(tokens, &["refresh_token", "refreshToken", "refresh"]);
    let claims = access.and_then(jwt_claims).unwrap_or_default();
    let identity = token_string(tokens, &["id_token", "idToken"])
        .and_then(jwt_claims)
        .unwrap_or_else(|| claims.clone());
    let openai = identity.get("https://api.openai.com/auth");
    let account_id = token_string(tokens, &["account_id", "accountId"]).or_else(|| {
        openai
            .and_then(|value| value.get("chatgpt_account_id"))
            .and_then(Value::as_str)
    });
    let subject = if provider == OAuthProvider::Antigravity {
        token_string(&identity, &["sub", "id"]).map(str::to_string)
    } else if provider == OAuthProvider::Codex {
        llm_access_core::store::codex_auth_principal_id(raw)
    } else {
        token_string(&claims, &["sub", "principal_id"]).map(str::to_string)
    };
    let expires = access
        .and_then(llm_access_core::store::jwt_expiry_unix_ms)
        .or_else(|| root.get("expires_at_ms").and_then(Value::as_i64));
    Ok(json!({
        "email": token_string(&identity, &["email"]).or_else(|| token_string(&root, &["email"])),
        "subject": subject,
        "account_id": account_id,
        "plan": openai.and_then(|value| value.get("chatgpt_plan_type")),
        "expires_at_ms": expires,
        "has_access_token": access.is_some(),
        "has_refresh_token": refresh.is_some(),
        "has_inference_renewal_credential": provider == OAuthProvider::GrokBot
            && token_string(&root, &["grok_bot_inference_renewal_credential"]).is_some(),
    }))
}

fn jwt_claims(token: &str) -> Option<Value> {
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token.split('.').nth(1)?)
        .ok()?;
    serde_json::from_slice(&decoded).ok()
}

pub(super) fn token_string<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| value.get(key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

pub(super) async fn refreshed_auth(credential: &OAuthCredential) -> anyhow::Result<String> {
    let meta = credential_metadata(credential.session.provider, &credential.auth_json)?;
    let near_expiry = meta
        .get("expires_at_ms")
        .and_then(Value::as_i64)
        .is_some_and(|expiry| expiry <= super::now_ms() + 300_000);
    if !near_expiry {
        return Ok(credential.auth_json.clone());
    }
    match credential.session.provider {
        OAuthProvider::Codex => {
            crate::codex_refresh::refresh_oauth_json(
                &credential.auth_json,
                credential.proxy.as_ref(),
            )
            .await
        },
        OAuthProvider::Cursor | OAuthProvider::Grok | OAuthProvider::GrokBot => {
            let admin = managed_credential(credential, &credential.auth_json);
            let decoded = managed_auth::decode_admin_credential(&admin)?;
            let refreshed = refresh_family_auth(&credential.auth_json, decoded)
                .await?
                .context("OAuth refresh token was rejected or is missing")?;
            managed_auth::encode_refreshed_auth_json(&credential.auth_json, &refreshed)
        },
        OAuthProvider::Antigravity => {
            llm_access_antigravity_protocol::oauth::refresh_auth(
                &credential.auth_json,
                credential.proxy.as_ref(),
            )
            .await
        },
    }
}

pub(super) async fn inspect(
    credential: &OAuthCredential,
    auth: &str,
    installation_id: &str,
    version: &str,
) -> anyhow::Result<Value> {
    let mut metadata = credential_metadata(credential.session.provider, auth)?;
    match credential.session.provider {
        OAuthProvider::Codex => {
            let quota = crate::codex_status::inspect_oauth_usage(
                auth,
                credential.proxy.as_ref(),
                installation_id,
                version,
            )
            .await?;
            if let Some(plan) = quota.pointer("/buckets/0/plan_type") {
                metadata["plan"] = plan.clone();
            }
            metadata["quota"] = quota;
        },
        OAuthProvider::Cursor | OAuthProvider::Grok | OAuthProvider::GrokBot => {
            let snapshot = crate::managed_snapshot_refresh::fetch_snapshot(&managed_credential(
                credential, auth,
            ))
            .await?;
            metadata["email"] = json!(snapshot.email);
            if credential.session.provider == OAuthProvider::GrokBot {
                // Dashboard ids and OAuth subjects are separate namespaces.
                // In particular, never erase a grok|... subject with a missing
                // or numeric Dashboard user id.
                metadata["upstream_user_id"] = json!(snapshot.user_id);
            } else {
                metadata["subject"] = json!(snapshot.user_id);
            }
            // Show the customer-facing plan name, not Grok's internal enum.
            metadata["plan"] = json!(snapshot
                .snapshot
                .plan
                .as_ref()
                .and_then(|plan| plan.name.clone())
                .or_else(|| snapshot.snapshot.identity.subscription_tier.clone()));
            metadata["quota"] = serde_json::to_value(snapshot.snapshot)?;
        },
        OAuthProvider::Antigravity => {
            let snapshot = llm_access_antigravity_protocol::account_snapshot::fetch_snapshot(
                &managed_credential(credential, auth),
            )
            .await?;
            metadata["email"] = json!(snapshot.email);
            metadata["subject"] = json!(snapshot.user_id);
            metadata["plan"] = json!(snapshot.snapshot.identity.subscription_tier);
            metadata["quota"] = serde_json::to_value(snapshot.snapshot)?;
        },
    }
    Ok(metadata)
}

pub(super) fn managed_credential(
    credential: &OAuthCredential,
    auth: &str,
) -> ManagedAccountCredential {
    ManagedAccountCredential {
        name: credential
            .session
            .binding
            .as_ref()
            .map(|b| &b.account_name)
            .unwrap_or(&credential.session.id)
            .clone(),
        upstream_provider: if credential.session.provider == OAuthProvider::Grok {
            ManagedAccountProvider::Grok
        } else if credential.session.provider == OAuthProvider::GrokBot {
            ManagedAccountProvider::GrokBot
        } else if credential.session.provider == OAuthProvider::Antigravity {
            ManagedAccountProvider::Antigravity
        } else {
            ManagedAccountProvider::Cursor
        },
        auth_json: auth.into(),
        proxy: credential.proxy.clone(),
    }
}

pub(super) fn client(proxy: Option<&ProviderProxyConfig>) -> anyhow::Result<reqwest::Client> {
    Ok(llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(20)),
        proxy,
    )?
    .build()?)
}

pub(super) async fn revoke(credential: &OAuthCredential) -> anyhow::Result<&'static str> {
    if credential.session.provider == OAuthProvider::Grok {
        // Current Grok Build perform_logout clears its stored session without a
        // revocation request. Do not invent an unsupported upstream endpoint.
        return Ok("local_only");
    }
    let root: Value = serde_json::from_str(&credential.auth_json)?;
    let tokens = root.get("tokens").unwrap_or(&root);
    let access = token_string(tokens, &["access_token", "accessToken", "access"]);
    let refresh = token_string(tokens, &["refresh_token", "refreshToken", "refresh"]);
    let client = client(credential.proxy.as_ref())?;
    let response = match credential.session.provider {
        OAuthProvider::Codex => {
            let Some(token) = refresh.or(access) else {
                return Ok("local_only");
            };
            let mut body = json!({"token": token, "token_type_hint": if refresh.is_some() { "refresh_token" } else { "access_token" }});
            if refresh.is_some() {
                body["client_id"] = json!(CODEX_CLIENT_ID);
            }
            client
                .post("https://auth.openai.com/oauth/revoke")
                .json(&body)
                .send()
                .await?
        },
        #[cfg(feature = "cursor-providers")]
        OAuthProvider::Cursor | OAuthProvider::GrokBot => {
            let Some(access) = access else {
                return Ok("local_only");
            };
            client
                .post(format!("{}/auth/logout", cursor_auth_base_url().trim_end_matches('/')))
                .header(
                    "x-cursor-client-type",
                    if credential.session.provider == OAuthProvider::GrokBot {
                        "sand"
                    } else {
                        "ide"
                    },
                )
                .bearer_auth(access)
                .send()
                .await?
        },
        #[cfg(not(feature = "cursor-providers"))]
        OAuthProvider::Cursor | OAuthProvider::GrokBot => {
            anyhow::bail!("OAuth provider is not enabled in this data plane")
        },
        OAuthProvider::Grok => unreachable!("handled above"),
        OAuthProvider::Antigravity => return Ok("local_only"),
    };
    if !response.status().is_success() {
        anyhow::bail!("upstream revocation returned HTTP {}", response.status().as_u16());
    }
    Ok("revoked")
}

async fn refresh_family_auth(
    auth: &str,
    credential: llm_access_managed_protocol::provider::ManagedCredential,
) -> anyhow::Result<Option<llm_access_managed_protocol::provider::ManagedCredential>> {
    #[cfg(feature = "cursor-providers")]
    {
        llm_access_cursor_protocol::managed_auth::refresh_managed_auth_json(auth, credential).await
    }
    #[cfg(not(feature = "cursor-providers"))]
    {
        let _ = (auth, credential);
        anyhow::bail!("OAuth provider is not enabled in this data plane")
    }
}
#[cfg(feature = "cursor-providers")]
fn cursor_auth_base_url() -> String {
    llm_access_cursor_protocol::config::cursor_auth_base_url()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_status_categories_survive_context_without_exposing_provider_content() {
        for (status, expected) in [
            (401, "authentication_rejected"),
            (429, "quota_limited"),
            (402, "quota_limited"),
            (403, "provider_check_failed"),
            (503, "provider_check_failed"),
        ] {
            let error = anyhow::Error::new(crate::codex_status::OAuthUsageHttpStatus(status))
                .context("provider body contains secret-refresh");
            assert_eq!(check_error_code(OAuthProvider::Codex, &error), expected);
        }
    }

    #[tokio::test]
    async fn connection_failure_is_an_unknown_transport_observation() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let address = listener.local_addr().expect("address");
        drop(listener);
        let error = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client")
            .get(format!("http://{address}/secret-access"))
            .send()
            .await
            .expect_err("closed port");
        assert_eq!(check_error_code(OAuthProvider::Grok, &error.into()), "transport_error");
    }

    #[test]
    fn metadata_never_contains_credentials_and_distinguishes_missing_expiry() {
        let metadata = credential_metadata(
            OAuthProvider::Cursor,
            r#"{"accessToken":"secret-access","refreshToken":"secret-refresh"}"#,
        )
        .expect("metadata");
        let rendered = metadata.to_string();
        assert!(!rendered.contains("secret-access"));
        assert!(!rendered.contains("secret-refresh"));
        assert_eq!(metadata["has_access_token"], true);
        assert!(metadata["expires_at_ms"].is_null());
    }
}
