//! Browser-facing boundary. Upstream admin tokens stay inside this process.

use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::{Context, bail};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, RawQuery, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{Next, from_fn_with_state},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use llm_access_core::store::OAuthProvider;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use url::Url;

use crate::login::{self, LoginPrompt};

/// Configured, authenticated connections to the two existing gateway planes.
#[derive(Clone)]
pub struct GatewayClient {
    client: reqwest::Client,
    codex: Url,
    cursor: Url,
    antigravity: Option<Url>,
    token: Option<String>,
}

impl GatewayClient {
    /// Configure trusted origins; redirects and ambient proxies are disabled.
    pub fn new(codex: &str, cursor: &str, token: Option<String>) -> anyhow::Result<Self> {
        let mut client = Self::new_with_antigravity(codex, cursor, cursor, token)?;
        client.antigravity = None;
        Ok(client)
    }

    /// Configure all gateway planes, including the standalone Antigravity
    /// account and OAuth registry.
    pub fn new_with_antigravity(
        codex: &str,
        cursor: &str,
        antigravity: &str,
        token: Option<String>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(90))
                .build()?,
            codex: origin(codex)?,
            cursor: origin(cursor)?,
            antigravity: Some(origin(antigravity)?),
            token,
        })
    }

    async fn request(
        &self,
        provider: OAuthProvider,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, ApiError> {
        let (base, prefix) = match provider {
            OAuthProvider::Codex => (&self.codex, "/admin/llm-gateway/oauth"),
            OAuthProvider::Antigravity => (
                self.antigravity.as_ref().unwrap_or(&self.cursor),
                "/admin/antigravity-gateway/oauth",
            ),
            OAuthProvider::Cursor | OAuthProvider::Grok | OAuthProvider::GrokBot => {
                (&self.cursor, "/admin/cursor-gateway/oauth")
            },
        };
        let url = base
            .join(&format!("{prefix}{path}"))
            .map_err(|_| ApiError::internal("Invalid gateway URL"))?;
        let mut request = self.client.request(method, url);
        if let Some(token) = &self.token {
            request = request.header("x-admin-token", token);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(|_| {
            ApiError(StatusCode::BAD_GATEWAY, "无法连接 llm-access 管理接口".into())
        })?;
        let status = response.status();
        if !status.is_success() {
            // Gateway errors are intentionally not relayed verbatim: older
            // deployments can include provider payloads in their error bodies.
            let message = if status == StatusCode::NOT_FOUND {
                "管理接口尚未安装 OAuth 功能，需要更新对应的 llm-access 服务"
            } else if status == StatusCode::FORBIDDEN || status == StatusCode::UNAUTHORIZED {
                "llm-access 管理接口认证失败"
            } else if status == StatusCode::CONFLICT {
                "OAuth 或账号绑定已变化，请刷新后重试"
            } else {
                "llm-access 操作失败，请检查服务状态后刷新"
            };
            return Err(ApiError(status, message.into()));
        }
        response
            .json()
            .await
            .map_err(|_| ApiError::internal("Invalid gateway response"))
    }

    fn has_antigravity(&self) -> bool {
        self.antigravity.is_some()
    }
}

/// Public origin and account-console link configuration.
pub struct ServerConfig {
    origin: Url,
    hosts: Vec<String>,
    console_url: Url,
}

impl ServerConfig {
    /// Validate listener and browser origins before opening any auth flow.
    pub fn new(
        bind: SocketAddr,
        public_origin: Option<String>,
        console_url: String,
    ) -> anyhow::Result<Self> {
        if !bind.ip().is_loopback() && public_origin.is_none() {
            bail!("non-loopback listeners require --public-origin");
        }
        let configured_origin = public_origin.is_some();
        let public_url = origin(&public_origin.unwrap_or_else(|| format!("http://{bind}")))?;
        let mut hosts = vec![authority(&public_url)];
        if !configured_origin && bind.ip().is_loopback() {
            hosts.push(format!("localhost:{}", bind.port()));
        }
        Ok(Self {
            origin: public_url,
            hosts,
            console_url: origin(&console_url)?,
        })
    }
}

fn authority(url: &Url) -> String {
    url[url::Position::BeforeHost..url::Position::AfterPort].to_string()
}

fn origin(raw: &str) -> anyhow::Result<Url> {
    let url = Url::parse(raw)?;
    let local = match url.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if (url.scheme() != "https" && !(url.scheme() == "http" && local))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        bail!("use an HTTPS origin or a loopback HTTP origin, without credentials, path or query");
    }
    Ok(url)
}

#[derive(Clone)]
struct AppState {
    config: Arc<ServerConfig>,
    gateway: GatewayClient,
    ui_secret: Arc<String>,
    flows: Arc<Mutex<HashMap<String, FlowEntry>>>,
    login_start: Arc<Mutex<()>>,
}

#[derive(Clone, Serialize)]
struct FlowView {
    id: String,
    provider: OAuthProvider,
    prompt: LoginPrompt,
    phase: String,
    error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_name: Option<String>,
    expires_at_ms: i64,
}

struct FlowEntry {
    view: FlowView,
    pending_auth: Option<Value>,
    callback: Option<login::CodeCallback>,
    worker: Option<tokio::task::AbortHandle>,
}

/// Create the self-contained web application and its one-time browser entry
/// URL.
pub fn application(
    config: ServerConfig,
    gateway: GatewayClient,
) -> anyhow::Result<(Router, String)> {
    let secret =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>());
    let mut launch = config.origin.clone();
    launch.set_fragment(Some(&format!("key={secret}")));
    let state = AppState {
        config: Arc::new(config),
        gateway,
        ui_secret: Arc::new(secret),
        flows: Arc::new(Mutex::new(HashMap::new())),
        login_start: Arc::new(Mutex::new(())),
    };
    let cleanup = Arc::downgrade(&state.flows);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let Some(flows) = cleanup.upgrade() else {
                return;
            };
            flows.lock().await.retain(|_, entry| {
                if entry.view.expires_at_ms > now_ms() || entry.view.phase == "saving" {
                    return true;
                }
                if let Some(worker) = &entry.worker {
                    worker.abort();
                }
                false
            });
        }
    });
    let router = Router::new()
        .route("/", get(|| async { Html(include_str!("../web/index.html")) }))
        .route(
            "/app.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("../web/app.js"),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("../web/style.css"),
                )
            }),
        )
        .route("/api/session", post(bootstrap))
        .route("/api/console-session", post(console_bootstrap))
        .route("/oauth-callback", get(oauth_callback))
        .route("/api/sessions", get(inventory))
        .route("/api/login", post(start_login))
        .route("/api/login/{id}", get(login_status).delete(cancel_login))
        .route("/api/login/{id}/save", post(retry_save))
        .route("/api/login/{id}/callback", post(submit_callback))
        .route("/api/sessions/{id}/{action}", post(mutate))
        .layer(DefaultBodyLimit::max(128 * 1024))
        .layer(from_fn_with_state(state.clone(), browser_boundary))
        .with_state(state);
    Ok((router, launch.into()))
}

struct ApiError(StatusCode, String);
impl ApiError {
    fn internal(message: &str) -> Self {
        Self(StatusCode::INTERNAL_SERVER_ERROR, message.into())
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}
type ApiResult = Result<Json<Value>, ApiError>;

async fn browser_boundary(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let headers = request.headers();
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default();
    if !state.config.hosts.iter().any(|allowed| allowed == host) {
        return ApiError(StatusCode::FORBIDDEN, "Unexpected Host".into()).into_response();
    }
    let is_api = request.uri().path().starts_with("/api/");
    if is_api {
        if let Some(value) = headers.get(header::ORIGIN) {
            let allowed = value
                .to_str()
                .ok()
                .and_then(|value| Url::parse(value).ok())
                .is_some_and(|url| {
                    authority(&url) == host && url.scheme() == state.config.origin.scheme()
                });
            if !allowed {
                return ApiError(StatusCode::FORBIDDEN, "Cross-origin request rejected".into())
                    .into_response();
            }
        }
        if request.method() != Method::GET
            && headers
                .get("x-oauth-ui")
                .and_then(|value| value.to_str().ok())
                != Some("1")
        {
            return ApiError(StatusCode::FORBIDDEN, "Missing UI request header".into())
                .into_response();
        }
        if !matches!(request.uri().path(), "/api/session" | "/api/console-session") {
            let cookie = headers
                .get(header::COOKIE)
                .and_then(|h| h.to_str().ok())
                .unwrap_or_default()
                .split(';')
                .find_map(|cookie| cookie.trim().strip_prefix("oauth_session="));
            if !cookie.is_some_and(|cookie| secret_matches(cookie, &state.ui_secret)) {
                return ApiError(
                    StatusCode::UNAUTHORIZED,
                    "请从 llm-access 账号页面重新打开 OAuth 管理，或使用程序启动时给出的完整地址"
                        .into(),
                )
                .into_response();
            }
        }
    }
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    headers.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    headers.insert(
        "content-security-policy",
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; \
             frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
        ),
    );
    response
}

fn secret_matches(presented: &str, expected: &str) -> bool {
    let a = Sha256::digest(presented.as_bytes());
    let b = Sha256::digest(expected.as_bytes());
    a.iter()
        .zip(b.iter())
        .fold(0_u8, |difference, (a, b)| difference | (a ^ b))
        == 0
}

#[derive(Deserialize)]
struct Bootstrap {
    key: String,
}
async fn bootstrap(State(state): State<AppState>, Json(body): Json<Bootstrap>) -> Response {
    if !secret_matches(&body.key, &state.ui_secret) {
        return ApiError(StatusCode::UNAUTHORIZED, "管理界面访问密钥无效".into()).into_response();
    }
    browser_session_cookie(&state)
}

/// Receive the loopback callback registered by Antigravity Manager's Google
/// OAuth client.  The browser is redirected here after consent; matching the
/// state against every in-memory flow lets us submit and persist the login
/// without copying a callback URL into the UI.
async fn oauth_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Response {
    let query = query.unwrap_or_default();
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if host.is_empty() {
        return callback_page(StatusCode::BAD_REQUEST, "登录回调缺少主机信息");
    }
    let callback = format!("{}://{host}/oauth-callback?{query}", state.config.origin.scheme());
    let mut flows = state.flows.lock().await;
    let Some((_, entry)) = flows.iter_mut().find(|(_, entry)| {
        entry.view.phase == "pending"
            && entry.view.expires_at_ms > now_ms()
            && entry
                .callback
                .as_ref()
                .is_some_and(|callback_state| callback_state.state_matches(&callback))
    }) else {
        return callback_page(
            StatusCode::BAD_REQUEST,
            "登录回调无效或已过期，请回到管理页面重新开始登录",
        );
    };
    if callback
        .split_once('?')
        .map(|(_, query)| query.split('&').any(|item| item.starts_with("error=")))
        .unwrap_or(false)
    {
        entry.callback.take();
        entry.view.phase = "error".into();
        entry.view.error = Some("Google OAuth 授权被拒绝，请重新开始登录。".into());
        return callback_page(StatusCode::OK, "授权已取消，可以关闭此窗口并返回管理页面。");
    }
    let code = match entry
        .callback
        .as_ref()
        .expect("callback matched")
        .code(&callback)
    {
        Ok(code) => code,
        Err(_) => {
            return callback_page(StatusCode::BAD_REQUEST, "登录回调无效或已被使用");
        },
    };
    if entry
        .callback
        .take()
        .expect("callback validated")
        .submit(code)
        .is_err()
    {
        return callback_page(StatusCode::CONFLICT, "登录流程已结束，请重新开始登录");
    }
    callback_page(StatusCode::OK, "授权成功，账号正在自动保存。现在可以关闭此窗口。")
}

fn callback_page(status: StatusCode, message: &str) -> Response {
    let body = format!(
        "<!doctype html><meta charset=\"utf-8\"><title>Antigravity \
         OAuth</title><h1>{message}</h1><p>授权结果已送达，请关闭此窗口并返回管理页面。</p>"
    );
    (status, [(header::CONTENT_TYPE, "text/html; charset=utf-8")], body).into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsoleBootstrap {
    ticket: String,
    #[serde(default)]
    provider: Option<OAuthProvider>,
}

async fn console_bootstrap(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ConsoleBootstrap>,
) -> Response {
    // The boundary has already checked Host against the configured allowlist.
    // Bind to the browser's actual origin, including the allowed localhost alias.
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let audience = format!("{}://{host}", state.config.origin.scheme());
    let provider = body.provider.unwrap_or(OAuthProvider::Codex);
    let proof = state
        .gateway
        .request(
            provider,
            Method::POST,
            "/browser-session/consume",
            Some(&json!({"ticket": body.ticket, "audience": audience})),
        )
        .await;
    match proof {
        Ok(value) if value["ok"] == true => browser_session_cookie(&state),
        Err(error) if error.0.is_server_error() => error.into_response(),
        _ => ApiError(
            StatusCode::UNAUTHORIZED,
            "管理入口凭证无效或已过期，请从 llm-access 账号页面重新打开".into(),
        )
        .into_response(),
    }
}

fn browser_session_cookie(state: &AppState) -> Response {
    let secure = if state.config.origin.scheme() == "https" { "; Secure" } else { "" };
    let cookie =
        format!("oauth_session={}; Path=/; HttpOnly; SameSite=Strict{secure}", state.ui_secret);
    ([(header::SET_COOKIE, cookie)], Json(json!({"ok": true}))).into_response()
}

async fn inventory(State(state): State<AppState>) -> ApiResult {
    let (codex, cursor) = tokio::join!(
        state
            .gateway
            .request(OAuthProvider::Codex, Method::GET, "/sessions", None),
        state
            .gateway
            .request(OAuthProvider::Cursor, Method::GET, "/sessions", None)
    );
    let antigravity = if state.gateway.has_antigravity() {
        Some(
            state
                .gateway
                .request(OAuthProvider::Antigravity, Method::GET, "/sessions", None)
                .await,
        )
    } else {
        None
    };
    let mut sessions = Vec::new();
    let mut errors = Vec::new();
    for (name, providers, result) in [
        ("Codex", vec![OAuthProvider::Codex], codex),
        (
            "Cursor / Grok",
            vec![OAuthProvider::Cursor, OAuthProvider::Grok, OAuthProvider::GrokBot],
            cursor,
        ),
    ] {
        match result {
            Ok(response) => {
                if let Some(values) = response["sessions"].as_array() {
                    sessions.extend(values.iter().cloned());
                } else {
                    errors.push(json!({"provider": name, "providers": providers, "error": "管理接口响应格式不正确"}));
                }
            },
            Err(error) => {
                errors.push(json!({"provider": name, "providers": providers, "error": error.1}))
            },
        }
    }
    if let Some(result) = antigravity {
        match result {
            Ok(response) => {
                if let Some(values) = response["sessions"].as_array() {
                    sessions.extend(values.iter().cloned());
                } else {
                    errors.push(json!({"provider": "Antigravity", "providers": [OAuthProvider::Antigravity], "error": "管理接口响应格式不正确"}));
                }
            }
            Err(error) => errors.push(json!({"provider": "Antigravity", "providers": [OAuthProvider::Antigravity], "error": error.1})),
        }
    }
    Ok(Json(
        json!({"sessions": sessions, "errors": errors, "console_url": state.config.console_url.as_str()}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StartLogin {
    provider: OAuthProvider,
    #[serde(default)]
    method: login::LoginMethod,
}

async fn start_login(State(state): State<AppState>, Json(body): Json<StartLogin>) -> ApiResult {
    let _start_guard = state.login_start.lock().await;
    // Confirm this provider's registry can accept the login before asking the
    // operator to authorize a provider in their browser.
    state
        .gateway
        .request(body.provider, Method::GET, "/sessions", None)
        .await?;
    {
        let mut flows = state.flows.lock().await;
        flows.retain(|_, entry| {
            if entry.view.expires_at_ms > now_ms() || entry.view.phase == "saving" {
                return true;
            }
            if let Some(worker) = &entry.worker {
                worker.abort();
            }
            false
        });
        if flows.len() >= 16 {
            return Err(ApiError(StatusCode::TOO_MANY_REQUESTS, "请先完成或取消已有登录".into()));
        }
    }
    let redirect_uri = if body.provider == OAuthProvider::Antigravity
        && std::env::var("ANTIGRAVITY_OAUTH_REDIRECT_URI")
            .ok()
            .is_none_or(|value| value.trim().is_empty())
    {
        Some(format!("{}oauth-callback", state.config.origin))
    } else {
        None
    };
    let mut pending =
        login::start_with_method_and_redirect(body.provider, body.method, redirect_uri)
            .await
            .map_err(|_| {
                ApiError(
                    StatusCode::BAD_GATEWAY,
                    "无法启动远程登录，请检查网络或提供商是否已启用设备授权。".into(),
                )
            })?;
    let id = uuid::Uuid::new_v4().to_string();
    let view = FlowView {
        id: id.clone(),
        provider: body.provider,
        prompt: pending.prompt.clone(),
        phase: "pending".into(),
        error: None,
        account_name: None,
        expires_at_ms: now_ms() + pending.expires_in.as_millis().min(i64::MAX as u128) as i64,
    };
    state.flows.lock().await.insert(id.clone(), FlowEntry {
        view: view.clone(),
        pending_auth: None,
        callback: pending.callback.take(),
        worker: None,
    });
    let task_state = state.clone();
    let task_id = id.clone();
    let worker = tokio::spawn(async move {
        let result = tokio::time::timeout(pending.expires_in, pending.finish()).await;
        match result {
            Ok(Ok(auth)) => {
                if let Some(entry) = task_state.flows.lock().await.get_mut(&task_id) {
                    entry.pending_auth = Some(auth);
                    entry.view.phase = "ready".into();
                } else {
                    return;
                }
                let _ = save_completed_login(&task_state, &task_id).await;
            },
            _ => {
                if let Some(entry) = task_state.flows.lock().await.get_mut(&task_id) {
                    entry.view.phase = "error".into();
                    entry.view.error = Some("登录未完成、授权被拒绝或已超时。请重新登录。".into());
                }
            },
        }
    });
    if let Some(entry) = state.flows.lock().await.get_mut(&id) {
        entry.worker = Some(worker.abort_handle());
    }
    Ok(Json(json!(view)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CallbackSubmission {
    callback: String,
}

async fn submit_callback(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<CallbackSubmission>,
) -> ApiResult {
    let mut flows = state.flows.lock().await;
    let entry = flows
        .get_mut(&id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "登录已过期".into()))?;
    if entry.view.phase != "pending" || entry.view.expires_at_ms <= now_ms() {
        return Err(ApiError(StatusCode::CONFLICT, "登录不再等待授权码".into()));
    }
    let callback = entry
        .callback
        .as_ref()
        .ok_or_else(|| ApiError(StatusCode::CONFLICT, "此登录无需填写授权码或已提交".into()))?;
    let code = callback.code(&body.callback).map_err(|_| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "授权码或回调地址无效，请核对当前登录的 state 和回调地址".into(),
        )
    })?;
    entry
        .callback
        .take()
        .expect("checked callback")
        .submit(code)
        .map_err(|_| ApiError(StatusCode::CONFLICT, "登录已过期".into()))?;
    Ok(Json(json!({"ok": true})))
}

async fn save_completed_login(state: &AppState, id: &str) -> ApiResult {
    let (provider, auth) = {
        let mut flows = state.flows.lock().await;
        let entry = flows
            .get_mut(id)
            .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "登录已取消或过期".into()))?;
        if matches!(entry.view.phase.as_str(), "saved" | "saving") {
            return Ok(Json(json!(entry.view)));
        }
        let auth = entry
            .pending_auth
            .clone()
            .ok_or_else(|| ApiError(StatusCode::CONFLICT, "登录尚未完成".into()))?;
        entry.view.phase = "saving".into();
        (entry.view.provider, auth)
    };
    // The callback worker and the browser retry button can race.  Treat a
    // successful prior write as idempotent by looking up this exact OAuth id
    // when the create request reports an error.  This also lets us retry the
    // account import without exchanging or storing the provider token again.
    let result = match state
        .gateway
        .request(
            provider,
            Method::POST,
            "/sessions",
            Some(&json!({"id": id, "provider": provider, "auth_json": auth})),
        )
        .await
    {
        Ok(saved) => Ok(saved),
        Err(create_error) => {
            let existing = state
                .gateway
                .request(provider, Method::GET, "/sessions", None)
                .await
                .ok()
                .and_then(|value| value.get("sessions").and_then(Value::as_array).cloned())
                .and_then(|sessions| {
                    sessions
                        .into_iter()
                        .find(|session| session.get("id").and_then(Value::as_str) == Some(id))
                });
            if let Some(session) = existing {
                Ok(json!({"session": session}))
            } else {
                tracing::warn!(provider = ?provider, flow_id = %id, error = %create_error.1, "failed to save OAuth session");
                Err(create_error)
            }
        },
    };
    let mut imported_account_name = None;
    let result = match result {
        Ok(saved) if provider == OAuthProvider::Antigravity => {
            // An Antigravity login is an account import, not just an OAuth
            // receipt.  Create the routing account immediately so the first
            // API request works without a second console operation.
            let account_name = format!("antigravity-{}", id.split('-').next().unwrap_or(id));
            let metadata = &saved["session"]["metadata"];
            let account_body = json!({
                "name": account_name,
                "label": metadata["email"].as_str().unwrap_or("Antigravity"),
                "email": metadata["email"],
                "user_id": metadata["subject"],
                "request_max_concurrency": 4,
                "request_rpm_limit": 60,
            });
            match state
                .gateway
                .request(
                    provider,
                    Method::POST,
                    &format!("/sessions/{id}/cursor-account"),
                    Some(&account_body),
                )
                .await
            {
                Ok(_) => {
                    imported_account_name = Some(account_name);
                    Ok(saved)
                },
                Err(error) => {
                    // A lost response can cause the browser to retry after
                    // the account was already committed.  Treat an existing
                    // deterministic binding as success while preserving
                    // genuine account-creation failures.
                    match state
                        .gateway
                        .request(provider, Method::GET, &format!("/bindings/{account_name}"), None)
                        .await
                    {
                        Ok(value) if value["session"]["id"].as_str() == Some(id) => {
                            imported_account_name = Some(account_name);
                            Ok(saved)
                        },
                        _ => Err(error),
                    }
                },
            }
        },
        other => other,
    };
    let mut flows = state.flows.lock().await;
    let entry = flows
        .get_mut(id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "登录已取消或过期".into()))?;
    match result {
        Ok(_) => {
            entry.pending_auth = None;
            entry.view.phase = "saved".into();
            entry.view.error = None;
            entry.view.account_name = imported_account_name;
        },
        Err(error) => {
            tracing::warn!(provider = ?provider, flow_id = %id, error = %error.1, "failed to finish OAuth save");
            entry.view.phase = "save_failed".into();
            entry.view.error = Some("登录完成，尚未保存到 llm-access。请在此窗口重试保存。".into());
        },
    }
    Ok(Json(json!(entry.view)))
}

async fn retry_save(State(state): State<AppState>, Path(id): Path<String>) -> ApiResult {
    save_completed_login(&state, &id).await
}

async fn login_status(State(state): State<AppState>, Path(id): Path<String>) -> ApiResult {
    let flows = state.flows.lock().await;
    let entry = flows.get(&id).ok_or_else(|| {
        ApiError(StatusCode::NOT_FOUND, "登录不存在或程序已重启，请重新登录".into())
    })?;
    Ok(Json(json!(entry.view)))
}

async fn cancel_login(State(state): State<AppState>, Path(id): Path<String>) -> ApiResult {
    let mut flows = state.flows.lock().await;
    if flows
        .get(&id)
        .is_some_and(|entry| entry.view.phase == "saving")
    {
        return Err(ApiError(StatusCode::CONFLICT, "正在保存登录，请等待保存结果".into()));
    }
    if let Some(entry) = flows.remove(&id) {
        if let Some(worker) = entry.worker {
            worker.abort();
        }
    }
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Mutation {
    provider: OAuthProvider,
    new_oauth_id: Option<String>,
    renewal_credential: Option<String>,
}
async fn mutate(
    State(state): State<AppState>,
    Path((id, action)): Path<(String, String)>,
    Json(body): Json<Mutation>,
) -> ApiResult {
    uuid::Uuid::parse_str(&id)
        .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "无效的 OAuth ID".into()))?;
    if !matches!(action.as_str(), "logout" | "replace" | "refresh" | "inference-credential") {
        return Err(ApiError(StatusCode::NOT_FOUND, "Unknown OAuth operation".into()));
    }
    let payload = if action == "replace" {
        let replacement = body
            .new_oauth_id
            .context("replacement is missing")
            .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "请选择新的 OAuth".into()))?;
        uuid::Uuid::parse_str(&replacement)
            .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "无效的 OAuth ID".into()))?;
        json!({"new_oauth_id": replacement})
    } else if action == "inference-credential" {
        if body.provider != OAuthProvider::GrokBot {
            return Err(ApiError(StatusCode::BAD_REQUEST, "仅 Grok Bot 使用此推理凭据".into()));
        }
        let renewal = body
            .renewal_credential
            .filter(|s| !s.trim().is_empty() && s.len() <= 8192)
            .ok_or_else(|| {
                ApiError(StatusCode::BAD_REQUEST, "请输入有效的 Bot 推理续期凭据".into())
            })?;
        json!({"renewal_credential":renewal})
    } else {
        json!({})
    };
    state
        .gateway
        .request(body.provider, Method::POST, &format!("/sessions/{id}/{action}"), Some(&payload))
        .await
        .map(Json)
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
    use axum::body::{Body, to_bytes};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn browser_boundary_rejects_missing_session_cross_origin_and_dns_rebinding() {
        let config = ServerConfig::new(
            "127.0.0.1:19194".parse().expect("bind"),
            None,
            "http://127.0.0.1:19191".into(),
        )
        .expect("config");
        let gateway = GatewayClient::new(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            Some("upstream-secret".into()),
        )
        .expect("gateway");
        let (router, launch) = application(config, gateway).expect("app");
        let key = Url::parse(&launch)
            .expect("URL")
            .fragment()
            .expect("key")
            .strip_prefix("key=")
            .expect("prefix")
            .to_string();
        for (path, host, origin, expected) in [
            ("/api/sessions", "127.0.0.1:19194", None, StatusCode::UNAUTHORIZED),
            ("/", "evil.invalid", None, StatusCode::FORBIDDEN),
            (
                "/api/sessions",
                "127.0.0.1:19194",
                Some("https://evil.invalid"),
                StatusCode::FORBIDDEN,
            ),
            (
                "/api/console-session",
                "127.0.0.1:19194",
                Some("https://evil.invalid"),
                StatusCode::FORBIDDEN,
            ),
        ] {
            let mut request = Request::builder().uri(path).header("host", host);
            if let Some(origin) = origin {
                request = request.header("origin", origin);
            }
            let response = router
                .clone()
                .oneshot(request.body(Body::empty()).expect("request"))
                .await
                .expect("response");
            assert_eq!(response.status(), expected);
        }
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/session")
                    .header("host", "127.0.0.1:19194")
                    .header("origin", "http://127.0.0.1:19194")
                    .header("x-oauth-ui", "1")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({"key": key}).to_string()))
                    .expect("request"),
            )
            .await
            .expect("bootstrap");
        assert_eq!(response.status(), StatusCode::OK);
        let cookie = response.headers()[header::SET_COOKIE]
            .to_str()
            .expect("cookie");
        assert!(cookie.contains("HttpOnly"));
        assert!(cookie.contains("SameSite=Strict"));
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/sessions")
                    .header("host", "127.0.0.1:19194")
                    .header("cookie", cookie)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("inventory");
        let body = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let value: Value = serde_json::from_slice(&body).expect("JSON");
        assert_eq!(value["errors"].as_array().expect("errors").len(), 2);
        assert_eq!(value["errors"][0]["providers"], json!(["codex"]));
        assert_eq!(value["errors"][1]["providers"], json!(["cursor", "grok", "grok_bot"]));
        assert!(!String::from_utf8_lossy(&body).contains("upstream-secret"));
    }
}
