//! Provider-neutral policy gate, dispatch snapshots, usage and bootstrap.
pub mod account_pool;
pub mod config;
pub mod dispatch_snapshot;
pub mod error;
/// Private Grok Build account and admission views.
#[cfg(feature = "cursor-providers")]
pub mod grok;
pub mod http;
pub mod journal_bridge;
pub mod service;
use std::sync::Arc;

use llm_access_core::rpm_limiter::RpmLimiter;
use llm_access_managed_protocol::monitor::MonitorHandle;

use crate::{moderation::ModerationGate, provider::RequestLimiter};

/// Shared process state for the thin Cursor/Grok data plane.
#[derive(Clone)]
pub struct AppState {
    /// Cursor-owned local administration surface backed by the shared control
    /// repository.
    pub admin: crate::ManagedAccountAdminState,
    /// Local immutable key and account-route view used by every request.
    pub dispatch: Arc<dispatch_snapshot::ManagedDispatchCache>,
    /// Rare account-scoped OAuth refresh coordinator shared by every request.
    pub credential_refresher: Arc<crate::managed_credential_refresh::ManagedCredentialRefresher>,
    /// Shared concurrency and request-pacing implementation.
    pub request_limiter: Arc<RequestLimiter>,
    /// Shared rolling RPM implementation.
    pub rpm_limiter: Arc<RpmLimiter>,
    /// Deployment-wide admission before reading or parsing HTTP request bodies.
    pub global_request_limiter: Arc<crate::global_request_limiter::GlobalRequestLimiter>,
    /// Shared moderation gate and durable ban capture.
    pub moderation: Arc<ModerationGate>,
    /// Private local transport to the primary gateway's reviewer.
    pub review_directory: std::path::PathBuf,
    /// Provider lifecycle events used to construct usage records.
    pub monitor: MonitorHandle,
    /// Shared byte-bounded usage writer and graceful shutdown handle.
    pub usage: Arc<journal_bridge::ManagedUsageRecorder>,
}

#[cfg(all(test, feature = "cursor-providers"))]
mod account_admission_tests;
