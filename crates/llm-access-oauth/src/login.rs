//! Remote authorization only: device codes or a provider-hosted polling flow.
//! No loopback listener, installed client, or copied access token is required.

use std::time::Duration;

use anyhow::{Context, bail};
use base64::Engine;
use llm_access_core::store::{CODEX_OAUTH_CLIENT_ID, OAuthProvider};
use llm_access_cursor_protocol::providers::grok::auth::{
    CANONICAL_ISSUER, CLIENT_ID as GROK_CLIENT_ID,
};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

const GROK_SCOPES: &str = "openid profile email offline_access grok-cli:access api:access \
                           conversations:read conversations:write workspaces:read workspaces:write";
const DEVICE_GRANT: &str = "urn:ietf:params:oauth:grant-type:device_code";

/// Remote authorization instructions. Provider tokens never enter this view.
#[derive(Debug, Clone, Serialize)]
pub struct LoginPrompt {
    /// Provider-hosted authorization page, usable from another device.
    pub url: String,
    /// Human-readable device code, when the provider issues one.
    pub user_code: Option<String>,
}

/// An in-memory pending remote login, owned by one bounded worker.
pub struct PendingLogin {
    /// Browser-visible instructions.
    pub prompt: LoginPrompt,
    /// Provider authorization lifetime; the caller enforces cancellation.
    pub expires_in: Duration,
    flow: Flow,
    client: reqwest::Client,
    endpoints: Endpoints,
}

enum Flow {
    Codex { id: String, code: String, interval: Duration },
    Grok { device_code: String, interval: Duration },
    Cursor { id: String, verifier: String },
}

struct Endpoints {
    codex: String,
    grok: String,
    cursor: String,
}
impl Default for Endpoints {
    fn default() -> Self {
        Self {
            codex: "https://auth.openai.com".into(),
            grok: CANONICAL_ISSUER.into(),
            cursor: "https://api2.cursor.sh".into(),
        }
    }
}

/// Request a device code or a remote Cursor pairing link.
pub async fn start(provider: OAuthProvider) -> anyhow::Result<PendingLogin> {
    start_with(provider, Endpoints::default()).await
}

async fn start_with(provider: OAuthProvider, endpoints: Endpoints) -> anyhow::Result<PendingLogin> {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(25))
        .build()?;
    let (prompt, flow, expires_in) = match provider {
        OAuthProvider::Codex => {
            let value = checked_json(
                client
                    .post(format!("{}/api/accounts/deviceauth/usercode", endpoints.codex))
                    .json(&json!({"client_id": CODEX_OAUTH_CLIENT_ID}))
                    .send()
                    .await?,
            )
            .await?;
            let id = required_string(&value, "device_auth_id")?;
            let code = value
                .get("user_code")
                .or_else(|| value.get("usercode"))
                .and_then(Value::as_str)
                .filter(|code| !code.is_empty())
                .context("device response has no user code")?
                .to_owned();
            let interval = interval(&value);
            (
                LoginPrompt {
                    url: "https://auth.openai.com/codex/device".into(),
                    user_code: Some(code.clone()),
                },
                Flow::Codex {
                    id,
                    code,
                    interval,
                },
                Duration::from_secs(900),
            )
        },
        OAuthProvider::Grok => {
            let value = checked_json(
                client
                    .post(format!("{}/oauth2/device/code", endpoints.grok))
                    .header("x-grok-client-surface", "ui")
                    .form(&[
                        ("client_id", GROK_CLIENT_ID),
                        ("scope", GROK_SCOPES),
                        ("referrer", "grok-build"),
                    ])
                    .send()
                    .await?,
            )
            .await?;
            let code = required_string(&value, "user_code")?;
            if !code.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
                bail!("invalid Grok user code");
            }
            let url = required_string(&value, "verification_uri")?;
            validate_verification_url(&url)?;
            // Keep the code visible and use the base verification URL, so the
            // human confirms the same device code on the provider's page.
            let expiry = value["expires_in"]
                .as_u64()
                .filter(|seconds| *seconds > 0)
                .context("Grok device response has no expiry")?;
            (
                LoginPrompt {
                    url,
                    user_code: Some(code),
                },
                Flow::Grok {
                    device_code: required_string(&value, "device_code")?,
                    interval: interval(&value),
                },
                Duration::from_secs(expiry.min(900)),
            )
        },
        OAuthProvider::Cursor => {
            // Desktop uses a PKCE-bound UUID and backend polling. Its pairing
            // data is in the remote link; it does not issue a separate user_code.
            let verifier =
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
            let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(Sha256::digest(verifier.as_bytes()));
            let id = uuid::Uuid::new_v4().to_string();
            let mut url = Url::parse("https://cursor.com/loginDeepControl")?;
            url.query_pairs_mut().extend_pairs([
                ("challenge", challenge.as_str()),
                ("uuid", id.as_str()),
                ("mode", "login"),
                ("redirectTarget", "cli"),
                ("supportsSelectedTeamLogin", "true"),
            ]);
            (
                LoginPrompt {
                    url: url.into(),
                    user_code: None,
                },
                Flow::Cursor {
                    id,
                    verifier,
                },
                Duration::from_secs(900),
            )
        },
    };
    Ok(PendingLogin {
        prompt,
        expires_in,
        flow,
        client,
        endpoints,
    })
}

impl PendingLogin {
    /// Poll until the operator authorizes, denies, or the caller
    /// cancels/expires.
    pub async fn finish(&mut self) -> anyhow::Result<Value> {
        match &mut self.flow {
            Flow::Codex {
                id,
                code,
                interval,
            } => loop {
                tokio::time::sleep(*interval).await;
                let response = self
                    .client
                    .post(format!("{}/api/accounts/deviceauth/token", self.endpoints.codex))
                    .json(&json!({"device_auth_id": id, "user_code": code}))
                    .send()
                    .await?;
                if matches!(
                    response.status(),
                    reqwest::StatusCode::FORBIDDEN | reqwest::StatusCode::NOT_FOUND
                ) {
                    continue;
                }
                let value = checked_json(response).await?;
                let token = checked_json(
                    self.client
                        .post(format!("{}/oauth/token", self.endpoints.codex))
                        .form(&[
                            ("grant_type", "authorization_code"),
                            ("client_id", CODEX_OAUTH_CLIENT_ID),
                            ("code", required_string(&value, "authorization_code")?.as_str()),
                            ("redirect_uri", "https://auth.openai.com/deviceauth/callback"),
                            ("code_verifier", required_string(&value, "code_verifier")?.as_str()),
                        ])
                        .send()
                        .await?,
                )
                .await?;
                return normalized_tokens(OAuthProvider::Codex, token);
            },
            Flow::Grok {
                device_code,
                interval,
            } => loop {
                tokio::time::sleep(*interval).await;
                let response = self
                    .client
                    .post(format!("{}/oauth2/token", self.endpoints.grok))
                    .header("x-grok-client-surface", "ui")
                    .form(&[
                        ("grant_type", DEVICE_GRANT),
                        ("client_id", GROK_CLIENT_ID),
                        ("device_code", device_code.as_str()),
                    ])
                    .send()
                    .await?;
                if response.status().is_success() {
                    return normalized_tokens(OAuthProvider::Grok, checked_json(response).await?);
                }
                let error: Value = response.json().await?;
                match error["error"].as_str() {
                    Some("authorization_pending") => {},
                    Some("slow_down") => {
                        *interval = interval.saturating_add(Duration::from_secs(5))
                    },
                    Some("access_denied") => bail!("Grok device authorization denied"),
                    Some("expired_token") => bail!("Grok device authorization expired"),
                    _ => bail!("Grok device token exchange failed"),
                }
            },
            Flow::Cursor {
                id,
                verifier,
            } => loop {
                let response = self
                    .client
                    .get(format!("{}/auth/poll", self.endpoints.cursor))
                    .query(&[("uuid", id.as_str()), ("verifier", verifier.as_str())])
                    .header("x-cursor-client-type", "ide")
                    .header("x-ghost-mode", "true")
                    .header("x-new-onboarding-completed", "false")
                    .send()
                    .await?;
                if response.status() == reqwest::StatusCode::NOT_FOUND {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                return normalized_tokens(OAuthProvider::Cursor, checked_json(response).await?);
            },
        }
    }
}

fn interval(value: &Value) -> Duration {
    Duration::from_secs(
        value
            .get("interval")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
            .unwrap_or(5)
            .max(1),
    )
}

async fn checked_json(response: reqwest::Response) -> anyhow::Result<Value> {
    if !response.status().is_success() {
        bail!("OAuth provider returned HTTP {}", response.status().as_u16());
    }
    Ok(response.json().await?)
}

fn required_string(value: &Value, field: &str) -> anyhow::Result<String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|v| !v.trim().is_empty())
        .map(str::to_string)
        .with_context(|| format!("OAuth response is missing {field}"))
}

fn normalized_tokens(provider: OAuthProvider, value: Value) -> anyhow::Result<Value> {
    if provider == OAuthProvider::Cursor {
        return Ok(json!({"accessToken": required_string(&value, "accessToken")?,
            "refreshToken": required_string(&value, "refreshToken")?, "oauth_client": "cursor_desktop",
            "selectedTeamId": value.get("selectedTeamId")}));
    }
    let mut tokens = json!({"access_token": required_string(&value, "access_token")?,
        "refresh_token": value.get("refresh_token"), "id_token": value.get("id_token")});
    if provider == OAuthProvider::Codex {
        required_string(&tokens, "refresh_token")?;
    }
    if let Some(seconds) = value["expires_in"].as_i64().filter(|value| *value > 0) {
        tokens["expires_at_ms"] = json!(now_ms().saturating_add(seconds.saturating_mul(1_000)));
    }
    if provider == OAuthProvider::Grok {
        tokens["issuer"] = json!(CANONICAL_ISSUER);
        tokens["client_id"] = json!(GROK_CLIENT_ID);
    }
    Ok(tokens)
}

fn validate_verification_url(raw: &str) -> anyhow::Result<()> {
    let url = Url::parse(raw)?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        bail!("invalid provider verification URL");
    }
    Ok(())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use axum::{
        Json, Router,
        extract::{Form, Query, State},
        http::StatusCode,
        routing::{get, post},
    };

    use super::*;

    #[tokio::test]
    async fn remote_device_flows_exchange_codes_without_a_local_callback() {
        async fn codex_code(Json(body): Json<Value>) -> Json<Value> {
            assert_eq!(body["client_id"], CODEX_OAUTH_CLIENT_ID);
            Json(
                json!({"device_auth_id":"private-device-id","user_code":"ABCD-1234","interval":"1"}),
            )
        }
        async fn codex_poll(
            State(polls): State<Arc<AtomicUsize>>,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            assert_eq!(body["device_auth_id"], "private-device-id");
            if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                return (StatusCode::FORBIDDEN, Json(json!({})));
            }
            (
                StatusCode::OK,
                Json(
                    json!({"authorization_code":"authorized-code","code_verifier":"private-verifier"}),
                ),
            )
        }
        async fn codex_exchange(Form(body): Form<HashMap<String, String>>) -> Json<Value> {
            assert_eq!(body["redirect_uri"], "https://auth.openai.com/deviceauth/callback");
            assert_eq!(body["code_verifier"], "private-verifier");
            Json(json!({"access_token":"codex-access","refresh_token":"codex-refresh"}))
        }
        async fn grok_code(Form(body): Form<HashMap<String, String>>) -> Json<Value> {
            assert_eq!(body["client_id"], GROK_CLIENT_ID);
            assert_eq!(body["referrer"], "grok-build");
            Json(
                json!({"device_code":"grok-private-device","user_code":"GROK-1234","verification_uri":"https://auth.x.ai/device","expires_in":600,"interval":1}),
            )
        }
        async fn grok_poll(Form(body): Form<HashMap<String, String>>) -> Json<Value> {
            assert_eq!(body["grant_type"], DEVICE_GRANT);
            assert_eq!(body["device_code"], "grok-private-device");
            Json(
                json!({"access_token":"grok-access","refresh_token":"grok-refresh","expires_in":3600}),
            )
        }
        async fn cursor_poll(Query(body): Query<HashMap<String, String>>) -> Json<Value> {
            assert!(uuid::Uuid::parse_str(&body["uuid"]).is_ok());
            assert_eq!(body["verifier"].len(), 43);
            Json(
                json!({"accessToken":"cursor-access","refreshToken":"cursor-refresh","selectedTeamId":42}),
            )
        }
        let router = Router::new()
            .route("/api/accounts/deviceauth/usercode", post(codex_code))
            .route("/api/accounts/deviceauth/token", post(codex_poll))
            .route("/oauth/token", post(codex_exchange))
            .route("/oauth2/device/code", post(grok_code))
            .route("/oauth2/token", post(grok_poll))
            .route("/auth/poll", get(cursor_poll))
            .with_state(Arc::new(AtomicUsize::new(0)));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock listener");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.expect("mock server");
        });
        for provider in [OAuthProvider::Codex, OAuthProvider::Grok, OAuthProvider::Cursor] {
            let mut login = start_with(provider, Endpoints {
                codex: base.clone(),
                grok: base.clone(),
                cursor: base.clone(),
            })
            .await
            .expect("start");
            let prompt = serde_json::to_string(&login.prompt).expect("prompt");
            assert!(!prompt.contains("private-device"));
            assert!(!prompt.contains("verifier"));
            assert!(login.prompt.url.starts_with("https://"));
            assert!(!login.prompt.url.contains("localhost"));
            assert_eq!(login.prompt.user_code.is_some(), provider != OAuthProvider::Cursor);
            let auth = login.finish().await.expect("remote authorization");
            if provider == OAuthProvider::Cursor {
                assert!(login.prompt.url.contains("redirectTarget=cli"));
                assert_eq!(auth["oauth_client"], "cursor_desktop");
                assert_eq!(auth["selectedTeamId"], 42);
            } else {
                assert!(auth["refresh_token"].as_str().is_some());
            }
        }
        task.abort();
    }

    #[test]
    fn rejects_unsafe_verification_links_and_incomplete_codex_tokens() {
        assert_eq!(
            interval(&json!({"interval": 120})),
            Duration::from_secs(120),
            "the client must not poll faster than the provider requests"
        );
        assert!(validate_verification_url("javascript:alert(1)").is_err());
        assert!(validate_verification_url("https://user:secret@auth.x.ai/device").is_err());
        assert!(normalized_tokens(OAuthProvider::Codex, json!({"access_token":"a"})).is_err());
    }
}
