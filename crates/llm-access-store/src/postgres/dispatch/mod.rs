//! Dispatch replica loaders used by the API process.
//!
//! Request path: in-process replica, lazy-filled from Valkey then a Postgres
//! key slice. Background actor: skip when Valkey generation is unchanged,
//! otherwise catch up from Valkey and only scan Postgres when the shared plane
//! is cold. Token catch-up reads the dirty ZSET (one member per account) then
//! MGET `acct:auth`. Refresh inventory uses the same Valkey keys.

mod convert;
mod lazy;
mod pg;
mod source;
mod valkey;

pub(crate) use convert::{codex_entry_from_view, key_entry_from_bundle, kiro_entry_from_view};
pub use source::PostgresDispatchSource;
