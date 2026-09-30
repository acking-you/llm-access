//! Durable provider-owned session identity snapshots. No credentials are
//! stored.

use serde::{Deserialize, Serialize};

/// Snapshot payload namespace, separate from upstream account names.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CodexSessionSnapshotKind {
    #[default]
    /// Admitted session bindings for one upstream account.
    Account,
    /// Shared bounded UUID alias cache.
    IdentityCache,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
/// One upstream identity's versioned durable session state.
pub struct CodexSessionSnapshot {
    /// Discriminator for the versioned state payload.
    #[serde(default)]
    pub kind: CodexSessionSnapshotKind,
    /// Upstream account identity shared by aliases; empty for the shared cache.
    pub account_identity: String,
    /// Versioned provider state: bindings, response owners and root lifecycle.
    pub state: serde_json::Value,
    /// Snapshot observation time in Unix milliseconds.
    pub updated_at_ms: i64,
}
