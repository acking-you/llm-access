//! Cursor AgentService/Run and Grok protocol data plane.
//!
//! This crate owns the Cursor-specific data-plane and local administration HTTP
//! surfaces. Authentication, keys, groups, account policy, moderation,
//! proxies, limits, and usage storage still use the shared llm-access
//! implementations and control repository.
//!
//! ```text
//! client
//!   │ Anthropic / Responses
//!   ▼
//! shared key + quota + moderation gate
//!   │
//!   ▼
//! shared group/account/proxy/limit candidates
//!   ├── Cursor selector ──► AgentService/Run
//!   └── Grok selector   ──► xAI Responses
//!   │
//!   ▼
//! terminal monitor ──► shared usage journal ──► llm-access usage worker
//! ```

/// Cursor-specific adapter over shared account routing.
pub mod account_pool;
/// Command-line and environment configuration.
pub mod config;
/// Low-frequency immutable key and route snapshot.
pub mod dispatch_snapshot;
/// Anthropic-compatible gateway errors.
pub mod error;
/// Authenticated HTTP boundary around the protocol router.
pub mod http;
/// Protocol completion to shared usage-event conversion.
pub mod journal_bridge;
/// Shared service bootstrap used by Cursor and Antigravity binaries.
pub mod service;

use std::sync::Arc;

use llm_access::{moderation::ModerationGate, provider::RequestLimiter};
use llm_access_core::rpm_limiter::RpmLimiter;
use llm_access_cursor_protocol::monitor::MonitorHandle;

/// Shared process state for the thin Cursor/Grok data plane.
#[derive(Clone)]
pub struct AppState {
    /// Cursor-owned local administration surface backed by the shared control
    /// repository.
    pub admin: llm_access::CursorAdminState,
    /// Local immutable key and account-route view used by every request.
    pub dispatch: Arc<dispatch_snapshot::CursorDispatchCache>,
    /// Rare account-scoped OAuth refresh coordinator shared by every request.
    pub credential_refresher: Arc<llm_access::cursor_credential_refresh::CursorCredentialRefresher>,
    /// Shared concurrency and request-pacing implementation.
    pub request_limiter: Arc<RequestLimiter>,
    /// Shared rolling RPM implementation.
    pub rpm_limiter: Arc<RpmLimiter>,
    /// Deployment-wide admission before reading or parsing HTTP request bodies.
    pub global_request_limiter: Arc<llm_access::global_request_limiter::GlobalRequestLimiter>,
    /// Shared moderation gate and durable ban capture.
    pub moderation: Arc<ModerationGate>,
    /// Digest of the global key allowed to attach trusted fallback correlation
    /// metadata.
    pub moderation_fallback_key_digest: Option<[u8; 32]>,
    /// Provider lifecycle events used to construct usage records.
    pub monitor: MonitorHandle,
}

/// Build the authenticated Cursor/Grok HTTP router.
pub fn router(state: AppState) -> axum::Router {
    http::router(state)
}
