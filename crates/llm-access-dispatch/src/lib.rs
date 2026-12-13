//! Dispatch replica and its data-source contract. No database drivers.
use anyhow::Context;
use llm_access_kiro_cache::cache_policy::{resolve_effective_kiro_cache_policy, KiroCachePolicy};
use llm_access_store_model as records;

pub mod local_dispatch_cache;

/// Combine persisted global and per-key cache policy using the same validation
/// on cold fills and updates.
pub fn effective_kiro_cache_policy_json(
    runtime_policy_json: &str,
    override_json: Option<&str>,
) -> anyhow::Result<String> {
    let runtime_policy = serde_json::from_str::<KiroCachePolicy>(runtime_policy_json)
        .context("parse runtime kiro cache policy")?;
    let effective_policy = resolve_effective_kiro_cache_policy(&runtime_policy, override_json)
        .context("resolve effective kiro cache policy")?;
    serde_json::to_string(&effective_policy).context("serialize effective kiro cache policy")
}
