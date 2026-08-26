//! Dispatch replica loaders used by the API process.
//!
//! Request path: in-process replica, lazy-filled from a generation-consistent
//! Valkey slice then a Postgres key slice. Background actor: skip when Valkey
//! generations are unchanged, otherwise load an authoritative Postgres
//! snapshot. Token catch-up uses the dirty ZSET as a bounded name index and
//! point-loads those durable rows.

mod convert;
mod lazy;
mod pg;
mod source;
mod valkey;

pub(crate) use convert::{codex_entry_from_view, key_entry_from_bundle, kiro_entry_from_view};
pub use source::PostgresDispatchSource;
