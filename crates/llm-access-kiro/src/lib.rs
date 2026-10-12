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
pub mod auth_file;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod billable_multipliers;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod cache_policy;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod cache_sim;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod config;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod local_import;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod machine_id;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod mcp;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod parser;
pub mod request_limits;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod scheduler;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod status;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod token;
#[allow(
    missing_docs,
    reason = "Extracted Kiro modules preserve the existing backend runtime surface during \
              migration."
)]
pub mod wire;

pub mod budget_compaction;

#[allow(missing_docs, reason = "Wire adapter internals share the documented module contract.")]
pub mod responses;
