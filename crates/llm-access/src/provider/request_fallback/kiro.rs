//! Kiro admission-preserving entry into the shared managed-provider chain.
use super::{
    super::{
        moderation_fallback::{
            dispatch_moderation_fallback, ModerationFallbackConfig, ModerationFallbackInput,
            ModerationFallbackResponseAdapter,
        },
        usage_meta::merge_routing_diagnostics_json,
        ProviderUsageMetadata,
    },
    *,
};

/// An upstream failure can be terminal for a node without being terminal for
/// the request. Native admission rejects caller errors before this point.
/// Content decisions and unclassified permission refusals remain terminal.
pub(in crate::provider) fn allows_failure(status: u16, message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    if [
        "content policy",
        "content_policy",
        "content_filter",
        "contentfilter",
        "safety",
        "moderation",
        "refusal",
        "refused to respond",
        "refused to answer",
        "declined to respond",
        "session is blocked",
        "session blocked",
        "session banned",
    ]
    .iter()
    .any(|needle| message.contains(needle))
    {
        return false;
    }
    match status {
        400..=599 if status != 403 && status != 499 => true,
        403 => [
            "authentication_error",
            "invalid_api_key",
            "invalid_token",
            "token_expired",
            "token_revoked",
            "quota_exceeded",
            "quota_exhausted",
            "insufficient_quota",
            "insufficient_balance",
            "usage_limit_reached",
            "usage_limit_exceeded",
            "credit_balance_exhausted",
            "organization_spend_limit_exceeded",
            "project_spend_limit_exceeded",
            "expired token",
            "token expired",
            "expiredtoken",
            "invalid token",
            "invalidtoken",
            "account suspended",
            "account is suspended",
            "account disabled",
            "account is disabled",
            "accessdeniedexception",
            "temporarily_suspended",
            "feature_not_supported",
            "not authorized to invoke",
            "not authorized to access",
            "does not have access to the model",
        ]
        .iter()
        .any(|needle| message.contains(needle)),
        _ => false,
    }
}

pub(super) async fn dispatch(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
    automatic: AutomaticRequest,
) -> Response {
    let Some(permit) = automatic.kiro_permit.lock().clone() else {
        return super::super::kiro_error::kiro_json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "api_error",
            "Kiro fallback requires successful request admission",
        );
    };
    let config = match deps.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => {
            return super::super::kiro_error::kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "Fallback configuration is unavailable",
            )
        },
    };
    let (parts, body) = request.into_parts();
    let body =
        match to_bytes(body, config.max_request_body_bytes.min(usize::MAX as u64) as usize).await {
            Ok(body) => body,
            Err(_) => {
                return super::super::kiro_error::kiro_json_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid_request_error",
                    "Request body exceeds the configured limit",
                )
            },
        };
    let model = serde_json::from_slice::<Value>(&body)
        .ok()
        .and_then(|value| value["model"].as_str().map(str::to_string));
    let mut meta = ProviderUsageMetadata::from_request_parts(
        &parts.method,
        &parts.uri,
        &parts.headers,
        &deps.geoip,
    )
    .await
    .with_request_body(&body, 0)
    .with_request_activity(deps.request_activity.clone(), &key.key_id);
    merge_routing_diagnostics_json(&mut meta, &automatic.diagnostics.to_string());
    merge_routing_diagnostics_json(&mut meta, &json!({
        "codex_request_chain":automatic.chain,
        "codex_key_route":{"mode":"model_chain", "trigger":"kiro_primary_error", "gateway_moderation":"checked_at_kiro_entry"},
        "kiro_key_route":{"mode":"model_chain", "trigger":"kiro_primary_error"},
        "special_request_type":"kiro_key_fallback",
    }).to_string());
    let mut fallback =
        ModerationFallbackConfig::for_key(&config, &key, model.as_deref().unwrap_or_default());
    fallback.stopped = Some(automatic.stopped);
    fallback.progress = Some(automatic.progress);
    let capture_success_details = automatic.diagnostics["kiro_key_route"]
        ["capture_success_details"]
        .as_bool()
        .unwrap_or(false);
    Box::pin(dispatch_moderation_fallback(ModerationFallbackInput {
        key,
        provider_type: ProviderType::Kiro,
        endpoint: "/v1/messages".into(),
        query: parts.uri.query().map(str::to_owned),
        original_model: model,
        request_headers: parts.headers,
        client_body: body.clone(),
        body,
        response_adapter: ModerationFallbackResponseAdapter::Passthrough,
        config: fallback,
        capture_success_details,
        permit,
        usage_meta: meta,
        control_store: deps.control_store,
        review_id: String::new(),
        review_diagnostics: None,
    }))
    .await
}

#[cfg(test)]
mod tests {
    use super::allows_failure;
    #[test]
    fn infrastructure_permission_and_content_failures_are_distinct() {
        for status in [400, 401, 402, 404, 408, 413, 422, 429, 500, 502, 503, 504, 529] {
            assert!(allows_failure(status, "upstream unavailable"));
            assert!(!allows_failure(status, "content policy refusal"));
        }
        for status in [200, 302, 499] {
            assert!(!allows_failure(status, "upstream unavailable"));
        }
        assert!(allows_failure(403, "AccessDeniedException: account is suspended"));
        assert!(!allows_failure(403, "permission_error: content policy blocked this conversation"));
        for reason in ["invalid_api_key", "quota_exceeded", "token_revoked", "insufficient_balance"]
        {
            assert!(allows_failure(403, reason));
            assert!(!allows_failure(403, &format!("{reason}: content policy refusal")));
        }
        assert!(!allows_failure(403, "Forbidden"));
        assert!(!allows_failure(503, "moderation review unavailable"));
        assert!(allows_failure(502, "tcp connect error: Connection refused (os error 111)"));
    }
}
