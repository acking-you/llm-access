//! Kiro provider runtime extracted for standalone LLM access.

#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod anthropic;

#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod config;

pub mod inference;
pub mod request_limits;
pub use llm_access_kiro_ir as canonical;

pub mod budget_compaction;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod token;
pub use llm_access_kiro_accounts::{
    auth_file, billable_multipliers, machine_id, scheduler, status,
};
pub use llm_access_kiro_cache::{cache_policy, cache_sim};
pub use llm_access_kiro_import::local_import;
pub use llm_access_kiro_wire::{control_plane, mcp, parser, responses, wire};
