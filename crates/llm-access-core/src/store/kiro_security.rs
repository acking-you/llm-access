//! Read-only contract for the private Kiro security brief.

use serde::{Deserialize, Serialize};

/// Only confirmed refresh failures mean that re-login is needed. A 401
/// observed elsewhere is a warning and a model-specific denial is not a
/// directory change.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum KiroSecurityKind {
    /// Refresh credentials were rejected.
    AuthInvalid,
    /// Authentication needs checking, without proof of permanent expiry.
    AuthWarning,
    /// A successful refresh or balance check after a failure.
    AuthRecovered,
    /// Explicit user suspension by the provider.
    Suspended,
    /// A complete listing no longer contains Claude.
    ClaudeLost,
    /// Claude became available again.
    ClaudeRecovered,
    /// Claude is listed but consent is required.
    ClaudeRestricted,
    /// First complete directory was already missing Claude.
    ClaudeFirstMissing,
}

/// One page of a single UTC+8 calendar day. Page changes can keep the same
/// upper event ID even if new observations arrive in the meantime.
pub struct KiroSecurityFilter {
    /// Inclusive Beijing midnight, Unix milliseconds.
    pub day_start_ms: i64,
    /// Optional detail filter. Counts always cover every category.
    pub kind: Option<KiroSecurityKind>,
    /// Last event included in the first page.
    pub through_id: Option<i64>,
    /// Requested page, capped again by the store.
    pub page: super::AdminPageRequest,
}

/// No raw authentication material, upstream errors or request data.
#[derive(Debug, Serialize, Deserialize)]
pub struct KiroSecurityEvent {
    /// Stable event ID.
    pub id: i64,
    /// Administrative inventory label.
    pub account_name: String,
    /// What changed.
    pub kind: KiroSecurityKind,
    /// Previously observed state, if available.
    pub previous_state: Option<String>,
    /// New observation.
    pub state: String,
    /// Time of the prior evidence if known.
    pub previous_at_ms: Option<i64>,
    /// Detection time. Does not infer the provider's exact change time.
    pub observed_at_ms: i64,
    /// Bounded operation label.
    pub source: String,
}

/// Category totals count accounts and observations separately.
#[derive(Debug, Serialize, Deserialize)]
pub struct KiroSecurityCount {
    /// Midnight at the start of the observation day.
    pub day_start_ms: i64,
    /// Absent on the all-categories row.
    pub kind: Option<KiroSecurityKind>,
    /// Distinct affected accounts.
    pub accounts: usize,
    /// Individual changes including repeat loss or recovery.
    pub changes: usize,
}

/// A seven-day summary and one bounded detail page from the same snapshot.
#[derive(Debug, Serialize, Deserialize)]
pub struct KiroSecurityBrief {
    /// Installation time of the event ledger.
    pub tracking_since_ms: i64,
    /// Selected day.
    pub day_start_ms: i64,
    /// Cursor for pagination within this snapshot.
    pub through_id: i64,
    /// Daily distinct-account and transition counts.
    pub counts: Vec<KiroSecurityCount>,
    /// Filtered change count.
    pub total: usize,
    /// First row in this page.
    pub offset: usize,
    /// Effective page size.
    pub limit: usize,
    /// Changes, most recent first.
    pub events: Vec<KiroSecurityEvent>,
}
