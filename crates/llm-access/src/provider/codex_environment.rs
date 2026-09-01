//! Shared account-default environment handling for Codex HTTP and WebSocket.

use std::time::SystemTime;

use llm_access_codex::{
    error::CodexGatewayResult,
    request::{apply_account_default_environment, CodexEnvironmentContextOutcome},
    types::PreparedGatewayRequest,
};
use llm_access_core::store::ProviderCodexRoute;
use serde_json::json;

use super::{usage_meta::merge_routing_diagnostics_json, ProviderUsageMetadata};

/// Apply one selected route's environment and record only non-sensitive
/// provenance. The setting's paths never enter usage diagnostics.
pub(super) fn apply_route_default_environment(
    prepared: &mut PreparedGatewayRequest,
    route: &ProviderCodexRoute,
    max_request_body_bytes: usize,
    now: SystemTime,
    usage_meta: &mut ProviderUsageMetadata,
) -> CodexGatewayResult<CodexEnvironmentContextOutcome> {
    let outcome = apply_account_default_environment(
        prepared,
        route.default_environment.as_ref(),
        max_request_body_bytes,
        now,
    )?;
    merge_routing_diagnostics_json(
        usage_meta,
        &json!({
            "codex_environment_context": {
                "source": outcome.source(),
                "profile_version": outcome.profile_version(),
                "profile_hash": outcome.profile_hash(),
            }
        })
        .to_string(),
    );
    Ok(outcome)
}
