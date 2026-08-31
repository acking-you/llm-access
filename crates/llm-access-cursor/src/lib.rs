//! Cursor Anthropic Messages adapter over AgentService/Run.
//!
//! `/v1/messages` and `/v1/responses` speak Cursor's HTTP/2 Connect protocol,
//! including the native-tool bridge and hosted web_search/web_fetch. This
//! crate adds llm-access auth, RPM, usage journal, a Postgres account pool,
//! and `/status` plus `/admin/cursor-gateway/*` for the operator console.

/// Postgres-backed Cursor OAuth account pool.
pub mod account_pool;
/// Command-line and environment configuration.
pub mod config;
/// Anthropic JSON error helpers.
pub mod error;
/// Axum HTTP surface (auth gate, status, admin).
pub mod http;
/// Monitor → usage-journal bridge.
pub mod journal_bridge;
/// Process-local RPM and prompt-concurrency limits.
pub mod limit;
/// Fail-closed keyword moderation.
pub mod moderation;
/// `/status` gauges and process memory.
pub mod observe;
/// Usage-journal emission.
pub mod usage;

use std::sync::Arc;

use llm_access_cursor_protocol::monitor::MonitorHandle;
use tokio::sync::RwLock;

use crate::{
    config::ServeConfig, limit::CursorLimiter, moderation::CursorModeration,
    usage::CursorUsageJournal,
};

/// Shared process state for the Cursor HTTP server.
#[derive(Clone)]
pub struct AppState {
    /// Serve configuration.
    pub config: Arc<ServeConfig>,
    /// Durable/runtime knobs (refreshed from Postgres at start).
    pub runtime: Arc<RwLock<llm_access_core::store::CursorAcpRuntimeConfig>>,
    /// RPM + in-flight prompt limiter.
    pub limiter: Arc<CursorLimiter>,
    /// Usage journal writer.
    pub journal: Arc<CursorUsageJournal>,
    /// Fail-closed moderation snapshot.
    pub moderation: Arc<RwLock<CursorModeration>>,
    /// Cursor request monitor (live runs, recent completions, dashboard usage).
    pub monitor: MonitorHandle,
    /// Process start time for uptime gauges.
    pub started: std::time::Instant,
}

/// Build the HTTP router: Cursor protocol plus llm-access operator APIs.
pub fn router(state: AppState) -> axum::Router {
    http::router(state)
}
