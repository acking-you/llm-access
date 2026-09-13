//! Antigravity OAuth token renewal.
use llm_access_managed_protocol::provider::ManagedCredential;
pub fn credential_needs_refresh(credential: &ManagedCredential) -> bool {
    credential
        .expires_at_ms
        .is_some_and(|expiry| expiry <= now_ms().saturating_add(300_000))
}
pub async fn refresh_credential(
    mut credential: ManagedCredential,
) -> anyhow::Result<Option<ManagedCredential>> {
    let Some(refresh) = credential.refresh_token.clone() else {
        return Ok(None);
    };
    let (client_id, client_secret) = crate::oauth::antigravity_oauth_client();
    let client = llm_access_support::provider_http::apply_provider_proxy(
        reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(std::time::Duration::from_secs(30)),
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
    anyhow::ensure!(!access.trim().is_empty(), "Google OAuth returned an empty access token");
    credential.access_token = access.to_string();
    if let Some(refresh) = value
        .get("refresh_token")
        .and_then(serde_json::Value::as_str)
        .filter(|token| !token.trim().is_empty())
    {
        credential.refresh_token = Some(refresh.to_owned());
    }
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
