//! Independent Linux resource monitor for llm-access services.

mod linux;
mod model;
mod store;

use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::Result;
use axum::{
    extract::{ConnectInfo, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use clap::Parser;
use model::{now_ms, Snapshot};
use tokio::sync::{RwLock, Semaphore};
use tracing::{info, warn};

#[derive(Parser, Debug)]
#[command(name = "llm-access-monitor", about = "Linux host and llm-access process monitor")]
struct Args {
    #[arg(long, env = "LLM_ACCESS_MONITOR_LISTEN", default_value = "127.0.0.1:19092")]
    listen: SocketAddr,
    #[arg(
        long,
        env = "LLM_ACCESS_MONITOR_STATE",
        default_value = "/var/lib/llm-access-monitor/history.sqlite3"
    )]
    state: PathBuf,
    #[arg(long, env = "LLM_ACCESS_MONITOR_INTERVAL_MS", default_value_t = 10000)]
    interval_ms: u64,
    #[arg(long, env = "LLM_ACCESS_MONITOR_RETENTION_HOURS", default_value_t = 24)]
    retention_hours: u64,
    #[arg(long, env = "LLM_ACCESS_MONITOR_PSS_INTERVAL_MS", default_value_t = 30000)]
    pss_interval_ms: u64,
    #[arg(long, env="LLM_ACCESS_MONITOR_MAX_BYTES", default_value_t=128*1024*1024)]
    max_bytes: u64,
    #[arg(long = "process-name", env = "LLM_ACCESS_MONITOR_PROCESS_NAME", value_delimiter = ',')]
    process_names: Vec<String>,
    #[arg(long)]
    once: bool,
}

struct AppState {
    latest: RwLock<Option<Snapshot>>,
    store: store::Store,
    history_gate: Arc<Semaphore>,
    token: Option<String>,
}

#[derive(serde::Deserialize)]
struct Window {
    from_ms: Option<i64>,
    to_ms: Option<i64>,
    scope: Option<String>,
    points: Option<usize>,
}

fn authorized(headers: &HeaderMap, state: &AppState, peer: Option<SocketAddr>) -> bool {
    if let Some(expected) = &state.token {
        return headers.get("x-admin-token").and_then(|v| v.to_str().ok()) == Some(expected);
    }
    peer.map(|p| p.ip().is_loopback()).unwrap_or(false)
}

async fn auth(headers: &HeaderMap, state: &AppState, peer: SocketAddr) -> Result<(), StatusCode> {
    if authorized(headers, state, Some(peer)) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn snapshot(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Result<Json<Snapshot>, StatusCode> {
    auth(&headers, &state, peer).await?;
    state
        .latest
        .read()
        .await
        .clone()
        .map(Json)
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

async fn history(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(window): Query<Window>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    auth(&headers, &state, peer).await?;
    let now = now_ms();
    let from = window.from_ms.unwrap_or(now - 3_600_000);
    let to = window.to_ms.unwrap_or(now);
    if from > to || to.saturating_sub(from) > 7 * 86_400_000 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let points = window.points.unwrap_or(360).clamp(1, 360);
    let permit = state
        .history_gate
        .clone()
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let store = state.store.clone();
    let scope = window.scope.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        store.history(from, to, scope.as_deref(), points)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map(Json)
    .map_err(|e| {
        warn!(error=%e,"monitor history failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}

async fn events(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(window): Query<Window>,
) -> Result<Json<Vec<serde_json::Value>>, StatusCode> {
    auth(&headers, &state, peer).await?;
    let now = now_ms();
    let from = window.from_ms.unwrap_or(now - 86_400_000);
    let to = window.to_ms.unwrap_or(now);
    if from > to || to.saturating_sub(from) > 7 * 86_400_000 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let permit = state
        .history_gate
        .clone()
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let store = state.store.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        store.events(from, to)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map(Json)
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn health() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({"ok":true,"service":"llm-access-monitor"})))
}

async fn run(args: Args) -> Result<()> {
    if let Some(parent) = args.state.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    let mut collector =
        linux::Collector::new(args.process_names, Duration::from_millis(args.pss_interval_ms))?;
    let store = store::Store::open(
        &args.state,
        args.max_bytes,
        i64::try_from(args.retention_hours)?.saturating_mul(3_600_000),
    )?;
    let token = std::env::var("LLM_ACCESS_ADMIN_TOKEN")
        .ok()
        .filter(|v| !v.is_empty());
    if token.is_none() && !args.listen.ip().is_loopback() {
        anyhow::bail!("non-loopback monitor listener requires LLM_ACCESS_ADMIN_TOKEN");
    }
    let state = Arc::new(AppState {
        latest: RwLock::new(None),
        store,
        history_gate: Arc::new(Semaphore::new(2)),
        token,
    });
    let sampler = Arc::clone(&state);
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let interval = Duration::from_millis(args.interval_ms.max(1000));
    let sampling = tokio::task::spawn_blocking(move || {
        while !*stop_rx.borrow() {
            let started = std::time::Instant::now();
            match collector.sample() {
                Ok(mut snapshot) => {
                    let result = serde_json::to_value(&snapshot)
                        .map_err(anyhow::Error::from)
                        .and_then(|value| sampler.store.insert(snapshot.sampled_at_ms, &value));
                    if let Err(error) = result {
                        warn!(%error, "monitor history write failed");
                        snapshot
                            .warnings
                            .push("History persistence failed; live snapshot is available".into());
                    }
                    *sampler.latest.blocking_write() = Some(snapshot);
                },
                Err(error) => warn!(%error, "monitor sample failed"),
            }
            // Do not burst delayed samples or block the HTTP runtime on procfs/SQLite.
            let delay = interval.saturating_sub(started.elapsed());
            let _ = tokio::runtime::Handle::current()
                .block_on(tokio::time::timeout(delay, stop_rx.changed()));
        }
    });
    let app = Router::new()
        .route("/admin/host-monitor/snapshot", get(snapshot))
        .route("/admin/host-monitor/history", get(history))
        .route("/admin/host-monitor/events", get(events))
        .route("/healthz", get(health))
        .with_state(state);
    info!(listen=%args.listen,"llm-access monitor listening");
    let result = axum::serve(
        tokio::net::TcpListener::bind(args.listen).await?,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
    })
    .await;
    let _ = stop_tx.send(true);
    sampling.await?;
    result?;
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("llm_access_monitor=info".parse()?),
        )
        .init();
    let args = Args::parse();
    if args.once {
        let mut c =
            linux::Collector::new(args.process_names, Duration::from_millis(args.pss_interval_ms))?;
        println!("{}", serde_json::to_string_pretty(&c.sample()?)?);
        return Ok(());
    }
    run(args).await
}
