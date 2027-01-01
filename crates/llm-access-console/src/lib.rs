//! Loopback-only console for the private Kiro and Grok Build control planes.
use std::{env, net::Ipv4Addr, sync::Arc, time::Duration};

use anyhow::{ensure, Context};
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    Router,
};
use clap::Parser;
use reqwest::{Client, Url};
use tower_http::compression::CompressionLayer;

type Asset = (&'static str, &'static str, &'static [u8]);
const ASSETS: &[Asset] = include!(concat!(env!("OUT_DIR"), "/assets.rs"));
const MAX_REQUEST_BYTES: usize = 32 * 1024 * 1024;

#[derive(Parser)]
#[command(
    bin_name = "llm-access console",
    about = "Serve the embedded llm-access console on IPv4 loopback"
)]
struct Options {
    /// Local HTTP port. Use 0 to select an available port.
    #[arg(long, default_value_t = 19191)]
    port: u16,
}

struct Console {
    host: String,
    gateway: Url,
    admin: Url,
    cursor: Url,
    review: Url,
    monitor: Url,
    client: Client,
}

fn origin(name: &str, default: &str) -> anyhow::Result<Url> {
    let value = match env::var(name) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => default.to_owned(),
        Err(_) => anyhow::bail!("{name} must be UTF-8"),
    };
    let url = Url::parse(&value).with_context(|| format!("invalid {name} origin"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "{name} must be an HTTP origin without credentials or a path"
    );
    Ok(url)
}

/// Run the console subcommand without initializing any gateway storage.
pub fn run() -> anyhow::Result<()> {
    let options = Options::parse_from(env::args_os().skip(1));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(serve(options))
}

async fn serve(options: Options) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, options.port)).await?;
    let host = listener.local_addr()?.to_string();
    let gateway = origin("LLM_ACCESS_TARGET", "http://127.0.0.1:19182")?;
    let console = Console {
        admin: origin("LLM_ACCESS_ADMIN_TARGET", gateway.as_str())?,
        cursor: origin("LLM_ACCESS_CURSOR_TARGET", "http://127.0.0.1:19183")?,
        gateway,
        review: origin("AI_REVIEW_TARGET", "http://127.0.0.1:19190")?,
        monitor: origin("LLM_ACCESS_MONITOR_TARGET", "http://127.0.0.1:19092")?,
        host: host.clone(),
        client: Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(310))
            .build()?,
    };
    let app = Router::new()
        .fallback(handle)
        .with_state(Arc::new(console))
        .layer(CompressionLayer::new().gzip(true));
    println!("http://{host}/console");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn handle(State(console): State<Arc<Console>>, request: Request) -> Response {
    let mut response = dispatch(&console, request)
        .await
        .unwrap_or_else(IntoResponse::into_response);
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; \
             frame-ancestors 'none'; base-uri 'none'; object-src 'none'",
        ),
    );
    response
}

async fn dispatch(console: &Console, request: Request) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path();
    let page = matches!(path, "/" | "/console") || path.starts_with("/console/");
    let headers = &parts.headers;
    if headers
        .get(header::HOST)
        .is_none_or(|v| v != console.host.as_str())
        || headers
            .get(header::ORIGIN)
            .is_some_and(|v| v != format!("http://{}", console.host).as_str())
        || (!page
            && headers
                .get("sec-fetch-site")
                .is_some_and(|v| v != "same-origin" && v != "none"))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let target = match path {
        "/healthz" | "/version" => &console.gateway,
        _ if path.starts_with("/api/ai-review/") => &console.review,
        _ if path.starts_with("/admin/host-monitor/") => &console.monitor,
        _ if path.starts_with("/admin/cursor-gateway/grok/") => &console.cursor,
        "/admin/cursor-gateway/oauth/browser-session" if parts.method == Method::POST => &console.cursor,
        _ if ["/admin/kiro-gateway/", "/admin/llm-gateway/", "/admin/llm-access/"]
            .iter()
            .any(|prefix| path.starts_with(prefix)) =>
        {
            &console.admin
        },
        _ => {
            if !matches!(parts.method, Method::GET | Method::HEAD) {
                return Err(StatusCode::METHOD_NOT_ALLOWED);
            }
            let key = if page { "/index.html" } else { path };
            let (_, mime, bytes) = ASSETS
                .iter()
                .find(|(name, _, _)| *name == key)
                .ok_or(StatusCode::NOT_FOUND)?;
            return Ok(([(header::CONTENT_TYPE, *mime)], *bytes).into_response());
        },
    };
    // Reject normalization across an allowed prefix before attaching admin
    // headers.
    let mut url = target.clone();
    url.set_path(path);
    if url.path() != path {
        return Err(StatusCode::BAD_REQUEST);
    }
    url.set_query(parts.uri.query());
    let mut call = console.client.request(parts.method, url);
    for name in ["accept", "content-type", "x-admin-token"] {
        if name == "x-admin-token" && !path.starts_with("/admin/") {
            continue;
        }
        if let Some(value) = headers.get(name) {
            call = call.header(name, value);
        }
    }
    let bytes = tokio::time::timeout(Duration::from_secs(60), to_bytes(body, MAX_REQUEST_BYTES))
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let reply = call.body(bytes).send().await.map_err(|error| {
        if error.is_timeout() {
            StatusCode::GATEWAY_TIMEOUT
        } else {
            StatusCode::BAD_GATEWAY
        }
    })?;
    let mut response = Response::builder().status(reply.status());
    if path == "/admin/kiro-gateway/chat/turn" {
        if let Some(id) = reply.headers().get("x-llm-usage-id") {
            response = response.header("x-llm-usage-id", id);
        }
        response = response.header("x-accel-buffering", "no");
    }
    for name in [header::CONTENT_TYPE, header::CONTENT_ENCODING, header::RETRY_AFTER] {
        if let Some(value) = reply.headers().get(&name) {
            response = response.header(name, value);
        }
    }
    response
        .body(Body::from_stream(reply.bytes_stream()))
        .map_err(|_| StatusCode::BAD_GATEWAY)
}
