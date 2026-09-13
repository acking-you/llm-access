//! Google Authorization Code + PKCE and installed-app client registration.
use anyhow::Context;
use base64::Engine;
use serde_json::Value;
use sha2::{Digest, Sha256};
/// Antigravity Manager's built-in Google OAuth client.  The Manager ships
/// this public installed-app client, so browser login works out of the box;
/// deployments may still override it for a private client registration.
pub const ANTIGRAVITY_OAUTH_CLIENT_ID: &str =
    "1071006060591-tmhssin2h21lcre235vtolojh4g403ep.apps.googleusercontent.com";
/// Secret paired with the built-in Antigravity installed-app client.
pub const ANTIGRAVITY_OAUTH_CLIENT_SECRET: &str = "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";

/// Return the configured Antigravity OAuth client, falling back to the
/// desktop client shipped by Antigravity Manager.
pub fn antigravity_oauth_client() -> (String, String) {
    (
        std::env::var("ANTIGRAVITY_OAUTH_CLIENT_ID")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| ANTIGRAVITY_OAUTH_CLIENT_ID.to_owned()),
        std::env::var("ANTIGRAVITY_OAUTH_CLIENT_SECRET")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| ANTIGRAVITY_OAUTH_CLIENT_SECRET.to_owned()),
    )
}


/// One Google authorization, retaining the verifier only on the server.
pub struct Authorization {
    client_id: String,
    client_secret: String,
    redirect_uri: String,
    verifier: String,
}
impl Authorization {
    pub fn new(redirect_uri: String) -> Self {
        let (client_id, client_secret) = antigravity_oauth_client();
        let mut bytes = [0u8; 32];
        use rand::RngCore;
        rand::thread_rng().fill_bytes(&mut bytes);
        Self {
            client_id,
            client_secret,
            redirect_uri,
            verifier: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes),
        }
    }
    pub fn url(&self, state: &str) -> anyhow::Result<url::Url> {
        let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(Sha256::digest(self.verifier.as_bytes()));
        let mut url = url::Url::parse("https://accounts.google.com/o/oauth2/v2/auth")?;
        url.query_pairs_mut().extend_pairs([
            ("client_id",self.client_id.as_str()),("redirect_uri",self.redirect_uri.as_str()),
            ("response_type","code"),("access_type","offline"),("prompt","consent"),("include_granted_scopes","true"),
            ("state",state),("code_challenge",challenge.as_str()),("code_challenge_method","S256"),
            ("scope","openid https://www.googleapis.com/auth/cloud-platform https://www.googleapis.com/auth/userinfo.email https://www.googleapis.com/auth/userinfo.profile https://www.googleapis.com/auth/cclog https://www.googleapis.com/auth/experimentsandconfigs https://www.googleapis.com/auth/aicode"),
        ]);
        Ok(url)
    }
    pub async fn exchange(&self, client: &reqwest::Client, code: &str) -> anyhow::Result<Value> {
        let response = client
            .post("https://oauth2.googleapis.com/token")
            .form(&[
                ("grant_type", "authorization_code"),
                ("client_id", self.client_id.as_str()),
                ("client_secret", self.client_secret.as_str()),
                ("code", code),
                ("redirect_uri", self.redirect_uri.as_str()),
                ("code_verifier", self.verifier.as_str()),
            ])
            .send()
            .await?
            .error_for_status()?;
        let value: Value = response.json().await?;
        value
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .context("Google OAuth response omitted access token")?;
        Ok(value)
    }
}

/// Renew a stored credential without discarding provider fields or nested
/// tokens.
pub async fn refresh_auth(
    auth: &str,
    proxy: Option<&llm_access_core::store::ProviderProxyConfig>,
) -> anyhow::Result<String> {
    let credential = llm_access_managed_protocol::managed_auth::decode_route_credential(
        "oauth",
        llm_access_core::store::ManagedAccountProvider::Antigravity,
        auth,
        proxy.cloned(),
    )?;
    let refreshed = crate::managed_auth::refresh_credential(credential)
        .await?
        .context("Google OAuth credential cannot be refreshed")?;
    llm_access_managed_protocol::managed_auth::encode_refreshed_auth_json(auth, &refreshed)
}
/// Provider-owned account settings for an atomically saved browser login.
pub fn login_account(
    id: &str,
    auth: &str,
    metadata: &Value,
    now: i64,
) -> llm_access_core::store::NewManagedAccount {
    llm_access_core::store::NewManagedAccount {
        name: format!("antigravity-{id}"),
        upstream_provider: llm_access_core::store::ManagedAccountProvider::Antigravity,
        label: metadata["email"].as_str().map(str::to_owned),
        email: metadata["email"].as_str().map(str::to_owned),
        user_id: metadata["subject"].as_str().map(str::to_owned),
        source: "oauth".into(),
        auth_json: auth.into(),
        request_max_concurrency: Some(4),
        request_min_start_interval_ms: None,
        request_rpm_limit: 60,
        proxy_mode: "inherit".into(),
        proxy_config_id: None,
        created_at_ms: now,
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authorization_binds_state_and_s256_without_exposing_verifier() {
        let auth = Authorization::new("http://127.0.0.1:53618/callback".into());
        let url = auth.url("state-fixture").unwrap();
        let query: std::collections::HashMap<_, _> = url.query_pairs().collect();
        assert_eq!(query["state"], "state-fixture");
        assert_eq!(query["code_challenge_method"], "S256");
        assert_eq!(
            query["code_challenge"],
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(Sha256::digest(auth.verifier.as_bytes()))
        );
        assert!(!url.as_str().contains(&auth.verifier));
        assert_ne!(auth.verifier, Authorization::new(auth.redirect_uri.clone()).verifier);
    }
}
