//! Durable provider-owned session identity snapshots. No credentials are
//! stored.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
/// One upstream identity's versioned durable session state.
pub struct CodexSessionSnapshot {
    /// Upstream account identity shared by aliases.
    pub account_identity: String,
    /// Versioned provider state: bindings, response owners and root lifecycle.
    pub state: serde_json::Value,
    /// Snapshot observation time in Unix milliseconds.
    pub updated_at_ms: i64,
}
