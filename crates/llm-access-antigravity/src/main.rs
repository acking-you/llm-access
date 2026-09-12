//! Standalone remote OAuth and Cloud Code gateway for Antigravity.
use std::{
    collections::HashMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, Context, Result};
use axum::{
    body::Bytes,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use clap::{Parser, Subcommand};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{Mutex, RwLock};
use url::Url;
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(name = "llm-access-antigravity")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Debug, Subcommand)]
enum Command {
    Serve(ServeConfig),
}
#[derive(Debug, Clone, Parser)]
struct ServeConfig {
    #[arg(long, env = "ANTIGRAVITY_BIND", default_value = "127.0.0.1:19095")]
    bind: SocketAddr,
    #[arg(
        long,
        env = "ANTIGRAVITY_STATE_FILE",
        default_value = "~/.config/llm-access-antigravity/oauth.json"
    )]
    state_file: PathBuf,
    #[arg(long, env = "ANTIGRAVITY_OAUTH_REDIRECT_URI")]
    redirect_uri: Option<String>,
    #[arg(long, env = "ANTIGRAVITY_OAUTH_CLIENT_ID")]
    client_id: Option<String>,
    #[arg(long, env = "ANTIGRAVITY_OAUTH_CLIENT_SECRET")]
    client_secret: Option<String>,
    #[arg(long, env = "ANTIGRAVITY_API_KEY")]
    api_key: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Token {
    access_token: String,
    refresh_token: Option<String>,
    expires_at_ms: Option<u64>,
    email: Option<String>,
    project_id: Option<String>,
}
#[derive(Debug, Clone)]
struct Pending {
    created_ms: u64,
}
#[derive(Clone)]
struct AppState {
    client: Client,
    token: Arc<RwLock<Option<Token>>>,
    pending: Arc<Mutex<HashMap<String, Pending>>>,
    config: Arc<ServeConfig>,
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Serve(c) => serve(c).await,
    }
}
async fn serve(config: ServeConfig) -> Result<()> {
    let config = Arc::new(config);
    let token = load_token(&config.state_file).await?;
    let state = AppState {
        client: Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()?,
        token: Arc::new(RwLock::new(token)),
        pending: Arc::new(Mutex::new(HashMap::new())),
        config,
    };
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/models", get(models))
        .route("/v1/messages", post(messages))
        .route("/v1/responses", post(responses))
        .route("/api/oauth/google/start", get(oauth_start))
        .route("/api/oauth/google/callback", get(oauth_get).post(oauth_post))
        .route("/api/oauth/google/status", get(oauth_status))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind(state.config.bind)
        .await
        .context("bind Antigravity gateway")?;
    tracing::info!(bind=%state.config.bind,"llm-access-antigravity listening");
    axum::serve(listener, app)
        .await
        .context("serve Antigravity gateway")?;
    Ok(())
}
async fn healthz() -> impl IntoResponse {
    Json(json!({"ok":true,"provider":"antigravity","version":env!("CARGO_PKG_VERSION")}))
}
async fn models(State(s): State<AppState>, h: HeaderMap) -> Response {
    if let Err(r) = auth(&s, &h) {
        return r;
    };
    Json(json!({"object":"list","data":[{"id":"gemini-3-flash","object":"model","owned_by":"antigravity"},{"id":"gemini-3-pro-high","object":"model","owned_by":"antigravity"}]})).into_response()
}
fn oauth_client(c: &ServeConfig) -> Result<(String, String)> {
    Ok((
        c.client_id
            .clone()
            .context("ANTIGRAVITY_OAUTH_CLIENT_ID is required")?,
        c.client_secret
            .clone()
            .context("ANTIGRAVITY_OAUTH_CLIENT_SECRET is required")?,
    ))
}
fn redirect(c: &ServeConfig) -> String {
    c.redirect_uri
        .clone()
        .unwrap_or_else(|| format!("http://{}/api/oauth/google/callback", c.bind))
}
async fn oauth_start(State(s): State<AppState>, h: HeaderMap) -> Response {
    if let Err(r) = auth(&s, &h) {
        return r;
    }
    let (id, _) = match oauth_client(&s.config) {
        Ok(v) => v,
        Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    let state = Uuid::new_v4().to_string();
    s.pending.lock().await.insert(state.clone(), Pending {
        created_ms: now(),
    });
    let mut u = Url::parse("https://accounts.google.com/o/oauth2/v2/auth").expect("constant URL");
    u.query_pairs_mut().extend_pairs([("client_id",id.as_str()),("redirect_uri",redirect(&s.config).as_str()),("response_type","code"),("access_type","offline"),("prompt","consent"),("include_granted_scopes","true"),("state",state.as_str()),("scope","openid https://www.googleapis.com/auth/cloud-platform https://www.googleapis.com/auth/userinfo.email https://www.googleapis.com/auth/userinfo.profile https://www.googleapis.com/auth/cclog https://www.googleapis.com/auth/experimentsandconfigs https://www.googleapis.com/auth/aicode")]);
    Json(json!({"url":u.as_str(),"state":state,"redirect_uri":redirect(&s.config),"accepts_callback":true})).into_response()
}
#[derive(Debug, Deserialize)]
struct Callback {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}
async fn oauth_get(State(s): State<AppState>, Query(q): Query<Callback>) -> Response {
    match finish_oauth(&s, q).await {
        Ok(email) => Json(json!({"ok":true,"email":email,"message":"authorization complete; you can close this window"})).into_response(),
        Err(e) => err(StatusCode::BAD_REQUEST, e),
    }
}
async fn oauth_post(State(s): State<AppState>, Json(q): Json<Callback>) -> Response {
    match finish_oauth(&s, q).await {
        Ok(email) => Json(json!({"ok":true,"email":email})).into_response(),
        Err(e) => err(StatusCode::BAD_REQUEST, e),
    }
}
async fn oauth_status(State(s): State<AppState>, h: HeaderMap) -> Response {
    if let Err(r) = auth(&s, &h) {
        return r;
    }
    let t = s.token.read().await;
    Json(json!({"authenticated":t.is_some(),"email":t.as_ref().and_then(|x|x.email.clone()),"expires_at_ms":t.as_ref().and_then(|x|x.expires_at_ms),"project_id":t.as_ref().and_then(|x|x.project_id.clone())})).into_response()
}
async fn finish_oauth(s: &AppState, q: Callback) -> Result<Option<String>> {
    if q.error.is_some() {
        bail!("Google authorization denied")
    };
    let code = q.code.context("missing authorization code")?;
    let id = q.state.context("missing OAuth state")?;
    let p = s
        .pending
        .lock()
        .await
        .remove(&id)
        .context("unknown or expired OAuth state")?;
    if now().saturating_sub(p.created_ms) > 900_000 {
        bail!("expired OAuth state")
    };
    let (client_id, secret) = oauth_client(&s.config)?;
    let v: Value = s
        .client
        .post("https://oauth2.googleapis.com/token")
        .form(&[
            ("client_id", client_id.as_str()),
            ("client_secret", secret.as_str()),
            ("code", code.as_str()),
            ("redirect_uri", redirect(&s.config).as_str()),
            ("grant_type", "authorization_code"),
        ])
        .send()
        .await
        .context("Google token exchange")?
        .error_for_status()
        .context("Google token exchange rejected")?
        .json()
        .await
        .context("decode Google token response")?;
    let mut t = parse_token(v)?;
    t.email = fetch_email(&s.client, &t.access_token).await.ok();
    t.project_id = fetch_project(&s.client, &t.access_token)
        .await
        .ok()
        .flatten();
    persist(&s.config.state_file, &t).await?;
    *s.token.write().await = Some(t.clone());
    Ok(t.email)
}

async fn messages(State(s): State<AppState>, h: HeaderMap, b: Bytes) -> Response {
    if let Err(r) = auth(&s, &h) {
        return r;
    };
    let v = match serde_json::from_slice(&b) {
        Ok(v) => v,
        Err(e) => return err(StatusCode::BAD_REQUEST, e),
    };
    match handle(&s, v, false).await {
        Ok(r) => r,
        Err(e) => err(StatusCode::BAD_GATEWAY, e),
    }
}
async fn responses(State(s): State<AppState>, h: HeaderMap, b: Bytes) -> Response {
    if let Err(r) = auth(&s, &h) {
        return r;
    };
    let v: Value = match serde_json::from_slice(&b) {
        Ok(v) => v,
        Err(e) => return err(StatusCode::BAD_REQUEST, e),
    };
    let mut m = match llm_access_cursor_protocol::openai::responses_to_messages(&v) {
        Ok(v) => serde_json::to_value(v).expect("messages serializes"),
        Err(e) => return err(StatusCode::BAD_REQUEST, e),
    };
    if let Some(model) = v.get("model") {
        m["model"] = model.clone()
    };
    match handle(&s, m, true).await {
        Ok(r) => r,
        Err(e) => err(StatusCode::BAD_GATEWAY, e),
    }
}
async fn handle(s: &AppState, r: Value, responses: bool) -> Result<Response> {
    let model = r
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("gemini-3-flash");
    let stream = r.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let msgs = r
        .get("messages")
        .and_then(Value::as_array)
        .context("messages is required")?;
    let token = access_token(s).await?;
    let project = token
        .project_id
        .clone()
        .or(fetch_project(&s.client, &token.access_token).await?);
    let mut envelope = json!({"requestId":format!("agent/{}/{}",now(),Uuid::new_v4()),"request":to_gemini(msgs,&r),"model":model,"userAgent":"antigravity","requestType":"agent","enabledCreditTypes":["GOOGLE_ONE_AI"]});
    if let Some(project) = project {
        envelope["project"] = json!(project);
    }
    let resp = s
        .client
        .post("https://cloudcode-pa.googleapis.com/v1internal:generateContent")
        .bearer_auth(&token.access_token)
        .header("user-agent", "antigravity")
        .json(&envelope)
        .send()
        .await
        .context("Cloud Code request")?;
    let status = resp.status();
    let body: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    if !status.is_success() {
        bail!("Cloud Code returned {}: {}", status, body)
    };
    let out = extract_output(&body);
    Ok(if responses { openai(model, &out, stream) } else { anthropic(model, &out, stream) })
}
fn to_gemini(msgs: &[Value], r: &Value) -> Value {
    let mut contents = Vec::new();
    let mut sys = Vec::new();
    for m in msgs {
        let role = m["role"].as_str().unwrap_or("user");
        let parts = parts(m.get("content"));
        if role == "system" {
            sys.extend(parts)
        } else {
            contents.push(json!({"role":if role=="assistant"{"model"}else{"user"},"parts":parts}));
        }
    }
    sys.extend(parts(r.get("system")));
    let mut v = json!({"contents":contents,"generationConfig":{}});
    if !sys.is_empty() {
        v["systemInstruction"] = json!({"parts":sys});
    }
    for (a, b) in
        [("max_tokens", "maxOutputTokens"), ("temperature", "temperature"), ("top_p", "topP")]
    {
        if let Some(x) = r.get(a) {
            v["generationConfig"][b] = x.clone();
        }
    }
    v
}
fn parts(v: Option<&Value>) -> Vec<Value> {
    match v {
        Some(Value::String(s)) => vec![json!({"text":s})],
        Some(Value::Array(a)) => a
            .iter()
            .filter(|x| x["type"].as_str() == Some("text"))
            .map(|x| json!({"text": x["text"].as_str().unwrap_or("")}))
            .collect(),
        _ => vec![],
    }
}
#[derive(Default)]
struct Output {
    text: String,
    input: u64,
    output: u64,
}
fn extract_output(v: &Value) -> Output {
    let x = v.get("response").unwrap_or(v);
    let mut o = Output::default();
    if let Some(c) = x["candidates"].as_array().and_then(|a| a.first()) {
        for p in c["content"]["parts"].as_array().into_iter().flatten() {
            if let Some(t) = p["text"].as_str() {
                o.text.push_str(t)
            }
        }
    }
    o.input = x["usageMetadata"]["promptTokenCount"].as_u64().unwrap_or(0);
    o.output = x["usageMetadata"]["candidatesTokenCount"]
        .as_u64()
        .unwrap_or(0);
    o
}
fn anthropic(model: &str, o: &Output, stream: bool) -> Response {
    let body = json!({"id":format!("msg_{}",Uuid::new_v4().simple()),"type":"message","role":"assistant","model":model,"content":[{"type":"text","text":o.text}],"stop_reason":"end_turn","usage":{"input_tokens":o.input,"output_tokens":o.output}});
    if stream {
        sse_anthropic(body)
    } else {
        Json(body).into_response()
    }
}
fn openai(model: &str, o: &Output, stream: bool) -> Response {
    let body = json!({"id":format!("resp_{}",Uuid::new_v4().simple()),"object":"response","created":now()/1000,"model":model,"output":[{"type":"message","id":format!("msg_{}",Uuid::new_v4().simple()),"role":"assistant","content":[{"type":"output_text","text":o.text,"annotations":[]}]}],"status":"completed","usage":{"input_tokens":o.input,"output_tokens":o.output,"total_tokens":o.input+o.output}});
    if stream {
        sse_openai(body)
    } else {
        Json(body).into_response()
    }
}
fn sse_anthropic(v: Value) -> Response {
    let text = v["content"][0]["text"].as_str().unwrap_or("");
    let s = format!(
        "event: message_start\ndata: {}\n\nevent: content_block_delta\ndata: {}\n\nevent: \
         message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n",
        json!({"type":"message_start","message":v}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}})
    );
    (StatusCode::OK, [("content-type", "text/event-stream")], s).into_response()
}
fn sse_openai(v: Value) -> Response {
    (
        StatusCode::OK,
        [("content-type", "text/event-stream")],
        format!("data: {}\n\ndata: [DONE]\n\n", v),
    )
        .into_response()
}

async fn access_token(s: &AppState) -> Result<Token> {
    if let Some(t) = s.token.read().await.clone() {
        if t.expires_at_ms.is_none_or(|e| e > now() + 60_000) {
            return Ok(t);
        }
        if let Some(refresh) = t.refresh_token.clone() {
            let (id, secret) = oauth_client(&s.config)?;
            let v: Value = s
                .client
                .post("https://oauth2.googleapis.com/token")
                .form(&[
                    ("client_id", id.as_str()),
                    ("client_secret", secret.as_str()),
                    ("refresh_token", refresh.as_str()),
                    ("grant_type", "refresh_token"),
                ])
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            let mut n = parse_token(v)?;
            n.refresh_token = Some(refresh);
            n.email = t.email;
            n.project_id = t.project_id;
            persist(&s.config.state_file, &n).await?;
            *s.token.write().await = Some(n.clone());
            return Ok(n);
        }
    }
    bail!("Antigravity OAuth is not configured; visit /api/oauth/google/start")
}
fn parse_token(v: Value) -> Result<Token> {
    Ok(Token {
        access_token: v["access_token"]
            .as_str()
            .context("token response has no access_token")?
            .into(),
        refresh_token: v["refresh_token"].as_str().map(str::to_string),
        expires_at_ms: v["expires_in"].as_u64().map(|x| now() + x * 1000),
        email: None,
        project_id: None,
    })
}
async fn fetch_email(c: &Client, a: &str) -> Result<String> {
    Ok(c.get("https://www.googleapis.com/oauth2/v2/userinfo")
        .bearer_auth(a)
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?["email"]
        .as_str()
        .unwrap_or("")
        .into())
}
async fn fetch_project(c: &Client, a: &str) -> Result<Option<String>> {
    let v: Value = c
        .post("https://cloudcode-pa.googleapis.com/v1internal:loadCodeAssist")
        .bearer_auth(a)
        .header("user-agent", "antigravity")
        .json(&json!({"metadata":{"ideType":"ANTIGRAVITY"}}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(v["cloudaicompanionProject"].as_str().map(str::to_string))
}
fn auth(s: &AppState, h: &HeaderMap) -> Result<(), Response> {
    if let Some(k) = s.config.api_key.as_deref() {
        let got = h
            .get("authorization")
            .and_then(|x| x.to_str().ok())
            .and_then(|x| x.strip_prefix("Bearer "));
        if got != Some(k) {
            return Err(err(StatusCode::UNAUTHORIZED, "invalid API key"));
        }
    }
    Ok(())
}
fn err(code: StatusCode, e: impl std::fmt::Display) -> Response {
    (code, Json(json!({"error":{"type":"invalid_request_error","message":e.to_string()}})))
        .into_response()
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn expand(p: &Path) -> PathBuf {
    p.to_str().and_then(|s| s.strip_prefix("~/")).map_or_else(
        || p.to_path_buf(),
        |x| PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(x),
    )
}
async fn load_token(p: &Path) -> Result<Option<Token>> {
    match tokio::fs::read(expand(p)).await {
        Ok(b) => Ok(Some(serde_json::from_slice(&b)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
async fn persist(p: &Path, t: &Token) -> Result<()> {
    let p = expand(p);
    if let Some(d) = p.parent() {
        tokio::fs::create_dir_all(d).await?;
    }
    let tmp = p.with_extension("json.tmp");
    tokio::fs::write(&tmp, serde_json::to_vec_pretty(t)?).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600)).await?;
    }
    tokio::fs::rename(tmp, p).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gemini_request_preserves_top_level_system_instruction() {
        let request = json!({
            "system": "You are concise.",
            "messages": [{"role": "user", "content": "hello"}],
            "max_tokens": 32
        });
        let body = to_gemini(
            request["messages"]
                .as_array()
                .expect("test request contains messages"),
            &request,
        );
        assert_eq!(body["systemInstruction"]["parts"][0]["text"], "You are concise.");
        assert_eq!(body["generationConfig"]["maxOutputTokens"], 32);
    }

    #[test]
    fn token_response_requires_access_token() {
        assert!(parse_token(json!({"expires_in": 3600})).is_err());
        let token = parse_token(json!({"access_token":"a","refresh_token":"r","expires_in":60}))
            .expect("valid test token");
        assert_eq!(token.access_token, "a");
        assert_eq!(token.refresh_token.as_deref(), Some("r"));
    }
}
