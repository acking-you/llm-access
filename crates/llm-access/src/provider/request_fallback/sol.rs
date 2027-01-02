//! One optional native segment. It never participates in a review,
//! consumes the original request admission and cannot grow another chain.
use super::*;
use crate::provider::{moderation_fallback::is_moderation_fallback_hop, review_pool};

pub(super) fn enabled(
    config: &AdminRuntimeConfig,
    key: &AuthenticatedKey,
    request: &Request<Body>,
) -> bool {
    key.fallback.sol_pool_fallback
        && key.fallback.review_pool.is_none()
        && config.kiro_review_key_id.as_deref().map(str::trim) != Some(key.key_id.as_str())
        && !is_moderation_fallback_hop(request.headers())
}

pub(super) async fn dispatch(
    key: AuthenticatedKey,
    mut parts: axum::http::request::Parts,
    body: Bytes,
    deps: ProviderDispatchDeps,
    automatic: &mut AutomaticRequest,
    preferred: bool,
) -> Response {
    let prior = automatic.diagnostics["request_chain_previous_failure"].clone();
    automatic.trigger = "sol_pool_fallback";
    automatic.diagnostics = json!({
        "request_chain_previous_failure":prior,
        "fallback_graph":{"stage_id":"kiro-sol-pool","node_id":"kiro-sol-pool",
            "node_name":"Kiro · Sol","provider_type":"kiro","native_account_pool":true},
        "sol_pool_fallback":{"model":review_pool::SOL_MODEL, "terminal":!preferred,"priority":preferred,
            "previous_status":prior["status_code"],"previous_usage_id":prior["usage_event_id"]},
    });
    let decision = &mut automatic.diagnostics["sol_pool_fallback"];
    if automatic.kiro_permit.lock().is_none() || (automatic.next_layer_available && !preferred) {
        decision["skipped"] = json!("admission_required");
        return request_error(StatusCode::SERVICE_UNAVAILABLE, "Sol requires request admission");
    }
    let pool = match review_pool::sol_pool(&key, &deps).await {
        Ok(pool) => pool,
        Err(reason) => {
            decision["skipped"] = json!(reason);
            return request_error(StatusCode::SERVICE_UNAVAILABLE, "Sol pool is unavailable");
        },
    };
    decision["pool"] = json!(pool.summary);
    if pool.summary.ready == 0 {
        decision["skipped"] = json!("no_ready_account");
        return request_error(StatusCode::SERVICE_UNAVAILABLE, "No eligible Sol account is ready");
    }
    // A Claude miss must not exclude that account for a supported model.
    // Only the model-local visit set and retry budget are new. The scheduler,
    // RPM windows, request permit and per-request approvals stay shared.
    automatic.pool = Arc::default();
    automatic.kiro_level_retries = Arc::default();
    automatic.sol = Some(Arc::new(pool));
    parts.extensions.insert(automatic.clone());
    native_dispatch(key, Request::from_parts(parts, Body::from(body)), deps).await
}

/// The original model stays on the request. A route decision by itself
/// must never be reported as an upstream send, especially for a busy pool.
pub(super) fn observe(event: &mut UsageEvent, detail: &mut Value) {
    if !detail["sol_pool_fallback"].is_object() {
        return;
    }
    let sent = detail["protocol_attempts"].as_array().is_some_and(|rows| {
        rows.iter()
            .any(|row| row["model"] == review_pool::SOL_MODEL)
    });
    let sol = &mut detail["sol_pool_fallback"];
    sol["sent"] = json!(sent);
    if sent {
        event.mapped_model = Some(review_pool::SOL_MODEL.into());
    } else if sol["skipped"].is_null() {
        sol["skipped"] = json!("pre_dispatch");
    }
}
