//! Shared account snapshot contract and typed upstream errors.
use std::fmt;

use llm_access_core::store::ManagedAccountSnapshot;
#[derive(Debug)]
pub struct SnapshotUpstreamStatus {
    pub provider: &'static str,
    pub status: u16,
}

impl fmt::Display for SnapshotUpstreamStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} upstream returned HTTP {}", self.provider, self.status)
    }
}

impl std::error::Error for SnapshotUpstreamStatus {}

/// Whether a metadata snapshot failed because its bearer was rejected.
pub fn is_snapshot_authentication_error(error: &anyhow::Error) -> bool {
    snapshot_http_status(error) == Some(401)
}

/// HTTP status retained through snapshot error context, without its response
/// body.
pub fn snapshot_http_status(error: &anyhow::Error) -> Option<u16> {
    error.chain().find_map(|cause| {
        cause
            .downcast_ref::<SnapshotUpstreamStatus>()
            .map(|status| status.status)
    })
}

/// Snapshot together with identity fields promoted onto the account row for
/// search and compact inventory rendering.
#[derive(Debug, Clone, PartialEq)]
pub struct RefreshedManagedAccountSnapshot {
    pub email: Option<String>,
    pub user_id: Option<String>,
    pub snapshot: ManagedAccountSnapshot,
}
