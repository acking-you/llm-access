//! Remote authorization only: device codes or a provider-hosted polling flow.
//! No loopback listener, installed client, or copied access token is required.

use std::time::Duration;

use anyhow::{bail, Context};
use base64::Engine;
use llm_access_core::store::{OAuthProvider, CODEX_OAUTH_CLIENT_ID};
use llm_access_cursor_protocol::providers::grok::auth::{
    CANONICAL_ISSUER, CLIENT_ID as GROK_CLIENT_ID,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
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
    /// Paste a callback URL or code after authorization on another machine.
    pub accepts_callback: bool,
}

/// An in-memory pending remote login, owned by one bounded worker.
pub struct PendingLogin {
    /// Browser-visible instructions.
    pub prompt: LoginPrompt,
    /// Provider authorization lifetime; the caller enforces cancellation.
    pub expires_in: Duration,
    flow: Flow,
    /// Single-use callback receiver control retained by the browser server.
    pub callback: Option<CodeCallback>,
    client: reqwest::Client,
    endpoints: Endpoints,
}

enum Flow {
    Codex {
        id: String,
        code: String,
        interval: Duration,
    },
    Grok {
        device_code: String,
        interval: Duration,
    },
    Cursor {
        id: String,
        verifier: String,
        provider: OAuthProvider,
    },
    GrokCode {
        verifier: String,
        redirect_uri: String,
        receiver: tokio::sync::oneshot::Receiver<String>,
    },
    AntigravityCode {
        authorization: llm_access_antigravity_protocol::oauth::Authorization,
        receiver: tokio::sync::oneshot::Receiver<String>,
    },
}

/// Provider-supported login method. Bot uses browser pairing with PKCE polling.
#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LoginMethod {
    /// Preserve the existing device / browser-pairing default.
    #[default]
    Remote,
    /// Grok Build authorization code with a pasted loopback callback.
    AuthorizationCode,
}

/// A pending callback bound to the authorization URL state. The PKCE verifier
/// stays in the worker.
pub struct CodeCallback {
    state: String,
    redirect_uri: String,
    sender: tokio::sync::oneshot::Sender<String>,
}
impl CodeCallback {
    /// Check the callback target and OAuth state without consuming the flow.
    pub fn state_matches(&self, raw: &str) -> bool {
        Url::parse(raw)
            .ok()
            .and_then(|url| {
                let mut target = url.clone();
                target.set_query(None);
                if target.as_str() != self.redirect_uri {
                    return None;
                }
                url.query_pairs()
                    .find(|(key, _)| key == "state")
                    .map(|(_, value)| value.into_owned())
            })
            .is_some_and(|state| state == self.state)
    }

    /// Validate a callback without consuming the outstanding login.
    pub fn code(&self, raw: &str) -> anyhow::Result<String> {
        let raw = raw.trim();
        if raw.is_empty() || raw.len() > 8192 {
            bail!("invalid authorization code");
        }
        if raw.contains("://") {
            let url = Url::parse(raw)?;
            let mut target = url.clone();
            target.set_query(None);
            if target.as_str() != self.redirect_uri {
                bail!("callback redirect mismatch");
            }
            let query: std::collections::HashMap<_, _> = url.query_pairs().collect();
            if query.get("state").map(|s| s.as_ref()) != Some(self.state.as_str()) {
                bail!("callback state mismatch");
            }
            if query.contains_key("error") {
                bail!("authorization denied");
            }
            return query
                .get("code")
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .context("callback has no code");
        }
        if raw.chars().any(char::is_whitespace) {
            bail!("invalid authorization code");
        }
        Ok(raw.to_owned())
    }
    /// Deliver the validated code once. Token exchange stays in the login
    /// worker.
    pub fn submit(self, code: String) -> anyhow::Result<()> {
        self.sender
            .send(code)
            .map_err(|_| anyhow::anyhow!("login expired"))
    }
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
    start_with_method(provider, LoginMethod::Remote).await
}

/// Start remote authorization without requiring a local desktop browser.
pub async fn start_with_method(
    provider: OAuthProvider,
    method: LoginMethod,
) -> anyhow::Result<PendingLogin> {
    let mut pending = start_with_options(provider, method, Endpoints::default()).await?;
    // The server takes the callback sender before running finish().
    pending.expires_in = pending.expires_in.min(Duration::from_secs(900));
    Ok(pending)
}

/// Start a login with a callback URL owned by the browser service.
pub async fn start_with_method_and_redirect(
    provider: OAuthProvider,
    method: LoginMethod,
    redirect_uri: Option<String>,
) -> anyhow::Result<PendingLogin> {
    let mut pending =
        start_with_options_and_redirect(provider, method, Endpoints::default(), redirect_uri)
            .await?;
    pending.expires_in = pending.expires_in.min(Duration::from_secs(900));
    Ok(pending)
}

#[cfg(test)]
async fn start_with(provider: OAuthProvider, endpoints: Endpoints) -> anyhow::Result<PendingLogin> {
    start_with_options(provider, LoginMethod::Remote, endpoints).await
}

async fn start_with_options(
    provider: OAuthProvider,
    method: LoginMethod,
    endpoints: Endpoints,
) -> anyhow::Result<PendingLogin> {
    start_with_options_and_redirect(provider, method, endpoints, None).await
}

async fn start_with_options_and_redirect(
    provider: OAuthProvider,
    method: LoginMethod,
    endpoints: Endpoints,
    redirect_uri_override: Option<String>,
) -> anyhow::Result<PendingLogin> {
    if method == LoginMethod::AuthorizationCode
        && !matches!(provider, OAuthProvider::Grok | OAuthProvider::Antigravity)
    {
        bail!("authorization_code is supported only by Grok Build and Antigravity Google OAuth");
    }
    let mut callback = None;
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
                    accepts_callback: false,
                },
                Flow::Codex {
                    id,
                    code,
                    interval,
                },
                Duration::from_secs(900),
            )
        },
        OAuthProvider::Grok if method == LoginMethod::AuthorizationCode => {
            let verifier =
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
            let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(Sha256::digest(verifier.as_bytes()));
            let state = uuid::Uuid::new_v4().to_string();
            let nonce = uuid::Uuid::new_v4().to_string();
            let redirect_uri = "http://127.0.0.1:1456/callback".to_string();
            let mut url = Url::parse(&format!("{}/oauth2/authorize", endpoints.grok))?;
            url.query_pairs_mut().extend_pairs([
                ("response_type", "code"),
                ("client_id", GROK_CLIENT_ID),
                ("scope", GROK_SCOPES),
                ("redirect_uri", redirect_uri.as_str()),
                ("code_challenge", challenge.as_str()),
                ("code_challenge_method", "S256"),
                ("state", state.as_str()),
                ("nonce", nonce.as_str()),
                ("referrer", "grok-build"),
            ]);
            let (sender, receiver) = tokio::sync::oneshot::channel();
            callback = Some(CodeCallback {
                state,
                redirect_uri: redirect_uri.clone(),
                sender,
            });
            (
                LoginPrompt {
                    url: url.into(),
                    user_code: None,
                    accepts_callback: true,
                },
                Flow::GrokCode {
                    verifier,
                    redirect_uri,
                    receiver,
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
                    accepts_callback: false,
                },
                Flow::Grok {
                    device_code: required_string(&value, "device_code")?,
                    interval: interval(&value),
                },
                Duration::from_secs(expiry.min(900)),
            )
        },
        OAuthProvider::Cursor | OAuthProvider::GrokBot => {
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
                ("redirectTarget", if provider == OAuthProvider::GrokBot { "sand" } else { "cli" }),
                ("supportsSelectedTeamLogin", "true"),
            ]);
            (
                LoginPrompt {
                    url: url.into(),
                    user_code: None,
                    accepts_callback: false,
                },
                Flow::Cursor {
                    id,
                    verifier,
                    provider,
                },
                Duration::from_secs(900),
            )
        },
        OAuthProvider::Antigravity => {
            let redirect_uri = std::env::var("ANTIGRAVITY_OAUTH_REDIRECT_URI")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .or(redirect_uri_override)
                .unwrap_or_else(|| "http://127.0.0.1:19194/oauth-callback".into());
            let state = uuid::Uuid::new_v4().to_string();
            let authorization =
                llm_access_antigravity_protocol::oauth::Authorization::new(redirect_uri.clone());
            let url = authorization.url(&state)?;
            let (sender, receiver) = tokio::sync::oneshot::channel();
            callback = Some(CodeCallback {
                state,
                redirect_uri: redirect_uri.clone(),
                sender,
            });
            (
                LoginPrompt {
                    url: url.into(),
                    user_code: None,
                    // The manager owns the registered loopback callback and
                    // submits it to this flow automatically.
                    accepts_callback: false,
                },
                Flow::AntigravityCode {
                    authorization,
                    receiver,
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
        callback,
    })
}

impl PendingLogin {
    /// Poll until the operator authorizes, denies, or the caller
    /// cancels/expires.
    pub async fn finish(&mut self) -> anyhow::Result<Value> {
        match &mut self.flow {
            Flow::GrokCode {
                verifier,
                redirect_uri,
                receiver,
            } => {
                let code = receiver.await.context("callback cancelled")?;
                let response = self
                    .client
                    .post(format!("{}/oauth2/token", self.endpoints.grok))
                    .header("x-grok-client-surface", "ui")
                    .form(&[
                        ("grant_type", "authorization_code"),
                        ("client_id", GROK_CLIENT_ID),
                        ("code", code.as_str()),
                        ("redirect_uri", redirect_uri.as_str()),
                        ("code_verifier", verifier.as_str()),
                    ])
                    .send()
                    .await?;
                normalized_tokens(OAuthProvider::Grok, checked_json(response).await?)
            },
            Flow::AntigravityCode {
                authorization,
                receiver,
            } => {
                let code = receiver.await.context("callback cancelled")?;
                normalized_tokens(
                    OAuthProvider::Antigravity,
                    authorization.exchange(&self.client, &code).await?,
                )
            },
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
                provider,
            } => poll_cursor(&self.client, &self.endpoints.cursor, id, verifier, *provider).await,
        }
    }
}

/// Grok Bot 0.57.1's production LoginManager: pending resets the error streak,
/// delays grow from 1s to 10s, and three consecutive failures end pairing.
/// Never propagate a reqwest error here: its URL contains the PKCE verifier.
async fn poll_cursor(
    client: &reqwest::Client,
    base: &str,
    id: &str,
    verifier: &str,
    provider: OAuthProvider,
) -> anyhow::Result<Value> {
    let mut failures = 0;
    let mut delay = Duration::from_secs(1);
    for _ in 0..150 {
        let response = client
            .get(format!("{base}/auth/poll"))
            .query(&[("uuid", id), ("verifier", verifier)])
            .header("content-type", "application/json")
            .header(
                "x-cursor-client-type",
                if provider == OAuthProvider::GrokBot { "sand" } else { "ide" },
            )
            .header("x-ghost-mode", "true")
            .header("x-new-onboarding-completed", "false")
            .send()
            .await;
        match response {
            Ok(response) if response.status() == reqwest::StatusCode::NOT_FOUND => {
                failures = 0;
            },
            Ok(response) if response.status().is_success() => {
                if let Ok(value) = response.json().await {
                    return normalized_tokens(provider, value);
                }
                failures += 1;
            },
            Ok(response) if response.status() == reqwest::StatusCode::FORBIDDEN => {
                let value = response.json::<Value>().await.unwrap_or_default();
                if value["error"] == "sign_in_policy_violation" {
                    bail!("Cursor sign-in is restricted by the organization's device policy");
                }
                failures += 1;
            },
            _ => failures += 1,
        }
        if failures >= 3 {
            bail!("Cursor login polling failed three consecutive times");
        }
        tokio::time::sleep(delay).await;
        delay = delay.mul_f64(1.2).min(Duration::from_secs(10));
    }
    bail!("Cursor login pairing expired")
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
    if matches!(provider, OAuthProvider::Cursor | OAuthProvider::GrokBot) {
        return Ok(json!({"accessToken": required_string(&value, "accessToken")?,
            "refreshToken": required_string(&value, "refreshToken")?, "oauth_client": if provider == OAuthProvider::GrokBot { "grok_bot" } else { "cursor_desktop" },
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
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    use axum::{
        extract::{Form, Query, State},
        http::StatusCode,
        routing::{get, post},
        Json, Router,
    };

    use super::*;

    #[tokio::test]
    async fn bot_login_pending_resets_transient_failure_streak() {
        let polls = Arc::new(AtomicUsize::new(0));
        let calls = polls.clone();
        let router = Router::new().route("/auth/poll", get(move || {
            let calls = calls.clone();
            async move {
                let code = match calls.fetch_add(1, Ordering::SeqCst) {
                    1 => StatusCode::NOT_FOUND,
                    4 => StatusCode::OK,
                    _ => StatusCode::BAD_GATEWAY,
                };
                (code,Json(json!({"accessToken":"access", "refreshToken":"refresh", "selectedTeamId":42})))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind or serve mock OAuth server");
        let base = format!("http://{}", listener.local_addr().expect("mock listener address"));
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("bind or serve mock OAuth server")
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build mock HTTP client");
        let result =
            poll_cursor(&client, &base, "pairing", "private-verifier", OAuthProvider::GrokBot)
                .await
                .expect("complete mock Bot OAuth");
        assert_eq!(result["selectedTeamId"], 42);
        assert_eq!(result["oauth_client"], "grok_bot");
        assert_eq!(polls.load(Ordering::SeqCst), 5);
        task.abort();
    }

    #[tokio::test]
    async fn bot_login_policy_denial_is_terminal_and_does_not_leak_verifier() {
        let polls = Arc::new(AtomicUsize::new(0));
        let calls = polls.clone();
        let router = Router::new().route(
            "/auth/poll",
            get(move || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::FORBIDDEN, Json(json!({"error":"sign_in_policy_violation"})))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind or serve mock OAuth server");
        let base = format!("http://{}", listener.local_addr().expect("mock listener address"));
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("bind or serve mock OAuth server")
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build mock HTTP client");
        let error =
            poll_cursor(&client, &base, "pairing", "private-verifier", OAuthProvider::GrokBot)
                .await
                .expect_err("device policy must reject login")
                .to_string();
        assert!(error.contains("device policy"));
        assert!(!error.contains("private-verifier"));
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        task.abort();
    }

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
        for provider in [
            OAuthProvider::Codex,
            OAuthProvider::Grok,
            OAuthProvider::Cursor,
            OAuthProvider::GrokBot,
        ] {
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
            assert_eq!(
                login.prompt.user_code.is_some(),
                !matches!(provider, OAuthProvider::Cursor | OAuthProvider::GrokBot)
            );
            let auth = login.finish().await.expect("remote authorization");
            if matches!(provider, OAuthProvider::Cursor | OAuthProvider::GrokBot) {
                let target = if provider == OAuthProvider::GrokBot { "sand" } else { "cli" };
                assert!(login
                    .prompt
                    .url
                    .contains(&format!("redirectTarget={target}")));
                assert_eq!(
                    auth["oauth_client"],
                    if provider == OAuthProvider::GrokBot { "grok_bot" } else { "cursor_desktop" }
                );
                assert_eq!(auth["selectedTeamId"], 42);
            } else {
                assert!(auth["refresh_token"].as_str().is_some());
            }
        }
        task.abort();
    }

    #[tokio::test]
    async fn grok_authorization_code_keeps_pkce_and_accepts_remote_callback_once() {
        async fn exchange(Form(body): Form<HashMap<String, String>>) -> Json<Value> {
            assert_eq!(body["grant_type"], "authorization_code");
            assert_eq!(body["client_id"], GROK_CLIENT_ID);
            assert_eq!(body["redirect_uri"], "http://127.0.0.1:1456/callback");
            assert_eq!(body["code"], "approved-code");
            assert_eq!(body["code_verifier"].len(), 43);
            Json(json!({"access_token":"access-fixture","refresh_token":"refresh-fixture"}))
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let task = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/oauth2/token", post(exchange)))
                .await
                .expect("serve")
        });
        let mut pending =
            start_with_options(OAuthProvider::Grok, LoginMethod::AuthorizationCode, Endpoints {
                grok: base,
                ..Default::default()
            })
            .await
            .expect("start code flow");
        assert!(pending.prompt.accepts_callback);
        let url = Url::parse(&pending.prompt.url).expect("authorize URL");
        let params: HashMap<_, _> = url.query_pairs().collect();
        assert_eq!(params["code_challenge_method"], "S256");
        let Flow::GrokCode {
            verifier, ..
        } = &pending.flow
        else {
            panic!("code flow")
        };
        assert_eq!(
            params["code_challenge"],
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(Sha256::digest(verifier.as_bytes()))
        );
        assert!(!pending.prompt.url.contains(verifier));
        let callback = pending.callback.take().expect("callback");
        assert!(callback
            .code("http://127.0.0.1:1456/callback?code=approved-code&state=wrong")
            .is_err());
        assert!(callback
            .code("https://evil.invalid/callback?code=approved-code")
            .is_err());
        let code = callback
            .code(&format!(
                "http://127.0.0.1:1456/callback?code=approved-code&state={}",
                params["state"]
            ))
            .expect("callback code");
        callback.submit(code).expect("submit once");
        assert_eq!(pending.finish().await.expect("exchange")["refresh_token"], "refresh-fixture");
        task.abort();
    }

    #[tokio::test]
    async fn antigravity_authorization_uses_browser_service_callback() {
        let pending = start_with_method_and_redirect(
            OAuthProvider::Antigravity,
            LoginMethod::AuthorizationCode,
            Some("http://127.0.0.1:19194/oauth-callback".into()),
        )
        .await
        .expect("start antigravity login");
        let url = Url::parse(&pending.prompt.url).expect("authorization URL");
        assert_eq!(url.host_str(), Some("accounts.google.com"));
        assert_eq!(
            url.query_pairs()
                .find(|(key, _)| key == "response_type")
                .map(|(_, value)| value.into_owned()),
            Some("code".to_string())
        );
        assert_eq!(
            url.query_pairs()
                .find(|(key, _)| key == "redirect_uri")
                .map(|(_, value)| value.into_owned()),
            Some("http://127.0.0.1:19194/oauth-callback".to_string())
        );
        assert!(pending.callback.is_some());
        assert!(!pending.prompt.accepts_callback);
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
