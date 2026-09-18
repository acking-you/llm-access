//! Shared Codex fast/priority gating for the HTTP and WebSocket request paths.

use llm_access_codex::{
    error::CodexGatewayResult, request::apply_codex_fast_policy_with_outcome,
    types::PreparedGatewayRequest,
};
use llm_access_core::store::{CodexFastMode, ProviderCodexRoute};
use serde_json::json;

use super::{usage_meta::merge_routing_diagnostics_json, ProviderUsageMetadata};

/// Apply the effective fast/priority policy for one selected route.
///
/// Fast routing costs extra upstream usage, so the key and the account must
/// both opt in. When either side declines, the request is still served: the
/// `service_tier` hint is dropped and billed at the base rate rather than
/// rejected, so a client asking for fast never loses its turn. The drop is
/// logged and recorded in usage so operators can see that it happened.
pub(super) fn apply_route_fast_policy(
    prepared: &PreparedGatewayRequest,
    route: &ProviderCodexRoute,
    usage_meta: &mut ProviderUsageMetadata,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    let account_allowed = route.account_codex_fast_enabled;
    let mode = if account_allowed { route.codex_fast_mode } else { CodexFastMode::ForceOff };
    let (adjusted, outcome) = apply_codex_fast_policy_with_outcome(prepared, mode)?;
    if outcome.stripped {
        tracing::info!(
            account = %route.account_name,
            requested_service_tier = outcome.requested.as_deref().unwrap_or(""),
            key_fast_enabled = route.codex_fast_enabled,
            account_fast_enabled = route.account_codex_fast_enabled,
            "Codex fast service tier removed; the request is still served at the base rate",
        );
    }
    merge_routing_diagnostics_json(
        usage_meta,
        &json!({
            "codex_fast_policy": {
                "requested_service_tier": outcome.requested,
                "effective_service_tier": outcome.effective,
                "allowed": mode.allows_requested_tier() && account_allowed,
                "mode": route.codex_fast_mode,
                "key_fast_enabled": route.codex_fast_enabled,
                "account_fast_enabled": route.account_codex_fast_enabled,
                "stripped": outcome.stripped,
                "billable_multiplier": adjusted.billable_multiplier,
            }
        })
        .to_string(),
    );
    Ok(adjusted)
}
