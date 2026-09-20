//! The official Host renews box-scoped inference credentials independently of
//! the Desktop OAuth pair. Never overwrite the account's login token with one.
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::Engine;
use llm_access_core::store::ProviderProxyConfig;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};

use super::client::{UpstreamStatus, limited_bytes};
use crate::provider::ManagedCredential;

const RENEWAL_PATH: &str = "/sand-box/inference-credential";
const REFRESH_LEEWAY_MS: u64 = 120_000;

#[derive(Hash, PartialEq, Eq)]
struct Key {
    base: String,
    account: String,
    oauth: String,
    renewal: String,
    proxy: Option<ProviderProxyConfig>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Tokens {
    pub access_token: String,
    pub grok_bot_token: Option<String>,
    expires_at_ms: u64,
}

impl Tokens {
    pub fn inference_token(&self) -> &str {
        self.grok_bot_token
            .as_deref()
            .filter(|token| !token.is_empty())
            .unwrap_or(&self.access_token)
    }
}

type Flight = Arc<tokio::sync::Mutex<Option<Tokens>>>;
static CACHE: LazyLock<Mutex<HashMap<Key, Flight>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

pub(super) async fn tokens(
    client: &reqwest::Client,
    base: &str,
    credential: &ManagedCredential,
    force: bool,
) -> anyhow::Result<Tokens> {
    let renewal = credential
        .grok_bot_inference_renewal_credential
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            status(503, "Grok Bot OAuth is saved, but its box inference credential is not bound")
        })?;
    let key = Key {
        base: base.into(),
        account: credential.account_name.clone(),
        oauth: credential.access_token.clone(),
        renewal: renewal.into(),
        proxy: credential.proxy.clone(),
    };
    let flight = {
        let mut cache = CACHE.lock();
        if let Some(flight) = cache.get(&key) {
            flight.clone()
        } else {
            // Same bounded credential/proxy cache policy as the Cursor client.
            if cache.len() >= 128 {
                cache.clear();
            }
            cache
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
                .clone()
        }
    };
    let mut cached = flight.lock().await;
    if !force
        && let Some(tokens) = cached
            .as_ref()
            .filter(|tokens| tokens.expires_at_ms > now_ms().saturating_add(REFRESH_LEEWAY_MS))
    {
        return Ok(tokens.clone());
    }
    *cached = None;
    let response = client
        .post(format!("{}{RENEWAL_PATH}", base.trim_end_matches('/')))
        .header("x-cursor-client-type", "sand")
        .header("x-cursor-client-source", "sand-desktop")
        .header("x-cursor-client-version", super::CLIENT_VERSION)
        .header("x-cursor-client-os", std::env::consts::OS)
        .header("x-sand-box-namespace", "prod")
        .timeout(Duration::from_secs(20))
        .json(&json!({"credential": renewal}))
        .send()
        .await?;
    if !response.status().is_success() {
        return Err(status(
            response.status().as_u16(),
            "Grok Bot inference credential renewal was rejected",
        ));
    }
    let bytes = limited_bytes(response, 64 * 1024).await?;
    let tokens: Tokens = serde_json::from_slice(&bytes)
        .map_err(|_| status(502, "Grok Bot inference credential response is invalid"))?;
    validate(&tokens, &credential.access_token, now_ms())?;
    *cached = Some(tokens.clone());
    Ok(tokens)
}

fn validate(tokens: &Tokens, oauth: &str, now: u64) -> anyhow::Result<()> {
    if tokens.access_token.is_empty()
        || tokens.expires_at_ms <= now.saturating_add(REFRESH_LEEWAY_MS)
    {
        return Err(status(502, "Grok Bot inference credential is empty or expires too soon"));
    }
    // Both tokens came from an authenticated upstream, but the renewal secret
    // may have been bound to the wrong managed account. Reject that mix-up.
    let subject = subject(oauth).ok_or_else(|| status(401, "Grok Bot OAuth has no subject"))?;
    if [tokens.access_token.as_str(), tokens.inference_token()]
        .into_iter()
        .any(|token| self::subject(token).as_deref() != Some(subject.as_str()))
    {
        return Err(status(
            401,
            "Grok Bot inference credential belongs to a different OAuth identity",
        ));
    }
    Ok(())
}

fn subject(token: &str) -> Option<String> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token.split('.').nth(1)?)
        .ok()?;
    let claims: Value = serde_json::from_slice(&bytes).ok()?;
    claims
        .get("sub")?
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn status(code: u16, message: &str) -> anyhow::Error {
    anyhow::Error::new(UpstreamStatus {
        status: code,
        message: message.into(),
        retry_after: None,
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

/// Match JavaScript's 32-bit shift semantics and base64url in Host 6c5e8b7.
pub(super) fn checksum(machine: &str, now: u64) -> String {
    let timestamp = (now / 1_000_000) as u32;
    let raw = [40_u32, 32, 24, 16, 8, 0].map(|shift| (timestamp.wrapping_shr(shift) & 255) as u8);
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(crate::providers::cursor::identity::acf_obfuscate(&raw));
    format!("{encoded}{machine}")
}

pub(super) fn current_checksum(machine: &str) -> String {
    checksum(machine, now_ms())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{Json, Router, routing::post};

    use super::*;

    fn jwt(subject: &str) -> String {
        format!(
            "fixture.{}.sig",
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(json!({"sub":subject}).to_string())
        )
    }

    #[test]
    fn checksum_matches_executed_official_javascript_vectors() {
        assert_eq!(checksum("machine", 0), "paaoq6-0machine");
        assert_eq!(checksum("machine", 1_788_900_000_000), "7gsNGVa3machine");
        assert_eq!(checksum("machine", 4_294_967_295_000_000), "WqZbp1yomachine");
    }

    #[test]
    fn renewal_cannot_cross_oauth_accounts_or_return_expired_tokens() {
        let mut tokens = Tokens {
            access_token: jwt("a"),
            grok_bot_token: Some(jwt("b")),
            expires_at_ms: 1_000_000,
        };
        assert!(validate(&tokens, &jwt("a"), 0).is_err());
        tokens.grok_bot_token = Some(jwt("a"));
        assert!(validate(&tokens, &jwt("a"), 0).is_ok());
        assert!(validate(&tokens, &jwt("b"), 0).is_err());
        assert!(validate(&tokens, "invalid-oauth", 0).is_err());
        assert!(validate(&tokens, &jwt("a"), 900_000).is_err());
    }

    #[tokio::test]
    async fn renewals_are_singleflight_and_new_oauth_does_not_reuse_the_old_token() {
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        let server = Router::new().route(RENEWAL_PATH, post(move |Json(body):Json<Value>| {
            let calls = calls.clone();
            async move {
                assert_eq!(body["credential"], "fixture-renewal");
                calls.fetch_add(1, Ordering::SeqCst);
                Json(json!({"accessToken":jwt("a"), "grokBotToken":jwt("a"), "expiresAtMs":now_ms()+600_000}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
        let mut credential = crate::managed_auth::decode_route_credential("fixture",llm_access_core::store::ManagedAccountProvider::GrokBot,
            &json!({"accessToken":jwt("a"),"grok_bot_inference_renewal_credential":"fixture-renewal"}).to_string(),None).unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let (a, b) = tokio::join!(
            tokens(&client, &base, &credential, false),
            tokens(&client, &base, &credential, false)
        );
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(count.load(Ordering::SeqCst), 1);
        tokens(&client, &base, &credential, true).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
        credential.access_token.push_str("-new-signature");
        tokens(&client, &base, &credential, false).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 3);
        credential.grok_bot_inference_renewal_credential = None;
        assert_eq!(
            tokens(&client, &base, &credential, false)
                .await
                .err()
                .unwrap()
                .downcast_ref::<UpstreamStatus>()
                .unwrap()
                .status,
            503
        );
        assert_eq!(count.load(Ordering::SeqCst), 3);
        task.abort();
    }
}
