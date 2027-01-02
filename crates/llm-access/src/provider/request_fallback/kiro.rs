//! Kiro admission-preserving entry into the shared managed-provider chain.
use super::{
    super::{
        moderation_fallback::{
            dispatch_moderation_fallback, ModerationFallbackConfig, ModerationFallbackInput,
        },
        usage_meta::merge_routing_diagnostics_json,
        ProviderUsageMetadata,
    },
    *,
};

/// Record the final native inference model only once physical evidence is
/// available. A catalog choice or a local RPM refusal alone proves no send.
pub(super) fn observe_model(event: &mut UsageEvent, detail: &Value) {
    if event.mapped_model.is_some()
        || detail["sol_pool_fallback"].is_object()
        || !(detail["kiro_catalog_discovery"]["substitute"].is_object()
            || detail["kiro_policy_fallback"]["triggered"] == true)
    {
        return;
    }
    event.mapped_model = detail["protocol_attempts"]
        .as_array()
        .and_then(|attempts| {
            attempts.iter().rev().find(|entry| {
                entry["scope"] == "inference"
                    && matches!(
                        entry["protocol"].as_str(),
                        Some("kiro_generate" | "kiro_responses")
                    )
            })
        })
        .and_then(|entry| entry["model"].as_str())
        .map(str::to_owned);
}

/// Route an explicit graph only after the ordinary Kiro validation boundary.
#[derive(Clone)]
pub(in crate::provider) struct GraphEntry;

#[derive(Clone)]
pub(in crate::provider) struct GraphAdmitted {
    pub liftgate: super::super::liftgate::Turn,
    pub session: KiroRequestSession,
    pub permit: Arc<super::super::LimitPermit>,
    pub diagnostics: Value,
}

pub(in crate::provider) async fn admit(
    key: &AuthenticatedKey,
    route: &llm_access_core::store::ProviderKiroRoute,
    automatic: Option<&AutomaticRequest>,
    input: super::super::kiro_thinking_guard::KiroThinkingGuardInput<'_>,
    diagnostics: &mut Option<super::super::KiroThinkingGuardDiagnostics>,
    deps: &ProviderDispatchDeps,
) -> Result<Arc<super::super::LimitPermit>, Response> {
    let permit = acquire_permit(key, route, automatic, deps)?;
    if diagnostics.is_none() {
        *diagnostics = automatic.and_then(|request| request.kiro_thinking_guard.lock().clone());
    }
    if diagnostics.is_none() && key.kiro_thinking_guard_enabled {
        *diagnostics =
            Some(super::super::kiro_thinking_guard::inspect_messages(key, input, permit.clone(), deps).await?);
    }
    if let Some(automatic) = automatic {
        // The original request has already passed this guard. Account rotation
        // changes neither its latest user turn nor its admission decision.
        if let Some(diagnostics) = diagnostics.as_ref() {
            *automatic.kiro_thinking_guard.lock() = Some(diagnostics.clone());
        }
        automatic.admit_kiro(permit.clone());
    }
    Ok(permit)
}

pub(in crate::provider) fn acquire_permit(
    key: &AuthenticatedKey,
    route: &llm_access_core::store::ProviderKiroRoute,
    automatic: Option<&AutomaticRequest>,
    deps: &ProviderDispatchDeps,
) -> Result<Arc<super::super::LimitPermit>, Response> {
    let permit = if let Some(automatic) = automatic {
        automatic.acquire_kiro_permit(
            &deps.request_limiter,
            key,
            route.request_max_concurrency,
            route.request_min_start_interval_ms,
        )
    } else {
        super::super::limiter::try_acquire_key_permit(
            &deps.request_limiter,
            key,
            route.request_max_concurrency,
            route.request_min_start_interval_ms,
        )
        .map(Arc::new)
    }
    .map_err(|rejection| super::super::limiter::kiro_key_limit_response(&rejection))?;
    Ok(permit)
}

/// An upstream failure can be terminal for a node without being terminal for
/// the request. Native admission rejects caller errors before this point.
/// Client compaction signals, content decisions and unclassified permission
/// refusals remain terminal.
pub(in crate::provider) fn allows_failure(status: u16, message: &str) -> bool {
    // This is the gateway's client-compaction contract, including budget
    // compaction that cannot fit protected input. Another provider must not
    // consume the same oversized request or replace this signal with its error.
    if client_compaction_required(status, message) {
        return false;
    }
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

pub(super) fn client_compaction_required(status: u16, message: &str) -> bool {
    // Anthropic invalid_request_error SSE frames are classified as HTTP 400.
    matches!(status, 400 | 413)
        && message
            .to_ascii_lowercase()
            .starts_with("prompt is too long")
}

pub(super) async fn dispatch(
    mut key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
    mut automatic: AutomaticRequest,
    continuation: Option<&super::super::liftgate::Continuation>,
) -> Response {
    key.fallback.enabled = true;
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
    meta.protocol_trace = automatic.protocol_trace.at(automatic.chain.attempt);
    // The collector retains the native account history on the source attempt.
    // Never attribute its selections to the next provider.
    if let Some(fields) = automatic.diagnostics.as_object_mut() {
        fields.retain(|field, _| match field.as_str() {
            // These describe the whole request or link to its owner.
            "kiro_primary_failure" | "kiro_key_route" | "kiro_session" | "kiro_thinking_guard" => true,
            "protocol_attempts" | "upstream_protocol" | "protocol_attempts_omitted"
            | "aws_bedrock_capability_failures" | "pool_retry" => false,
            // Native refusals, model switches, compaction and account
            // observations belong only to the leg that produced them.
            _ => !field.starts_with("kiro_"),
        });
    }
    merge_routing_diagnostics_json(&mut meta, &automatic.diagnostics.to_string());
    merge_routing_diagnostics_json(&mut meta, &json!({
        "request_chain":automatic.chain,
        "kiro_key_route":{"mode":"model_chain", "trigger":if continuation.is_some() {"liftgate_tool_return"} else {automatic.trigger}, "gateway_moderation":"checked_at_kiro_entry"},
        "special_request_type":"kiro_key_fallback",
    }).to_string());
    let mut fallback =
        ModerationFallbackConfig::for_key(&config, &key, model.as_deref().unwrap_or_default());
    use super::super::moderation_fallback::priority::Selection;
    let selection = parts
        .extensions
        .get::<Selection>()
        .cloned()
        .unwrap_or_default();
    fallback.select(&selection);
    fallback.stopped = Some(automatic.stopped);
    fallback.progress = Some(automatic.progress);
    let capture_success_details = automatic.diagnostics["kiro_key_route"]
        ["capture_success_details"]
        .as_bool()
        .unwrap_or(false);
    let input = ModerationFallbackInput {
        liftgate: if matches!(selection,Selection::Prefer(_)) { None }
            else { automatic.liftgate.route(&deps, &config.fallback_model_mappings) },
        key,
        provider_type: ProviderType::Kiro,
        endpoint: "/v1/messages".into(),
        query: parts.uri.query().map(str::to_owned),
        original_model: model,
        request_headers: parts.headers,
        client_body: body.clone(),
        body,
        config: fallback,
        capture_success_details,
        permit,
        usage_meta: meta,
        control_store: deps.control_store,
        review_id: String::new(),
        review_diagnostics: None,
    };
    if continuation.is_some() || matches!(selection, Selection::Protected) {
        return Box::pin(super::super::moderation_fallback::dispatch_continuation(
            input,
            continuation,
        ))
        .await;
    }
    Box::pin(dispatch_moderation_fallback(input)).await
}

#[cfg(test)]
mod tests {
    use super::allows_failure;

    #[test]
    fn protocol_validation_does_not_rotate_accounts() {
        use super::super::stream_account_retryable;

        for message in [
            "AWS Bedrock Runtime stream failed (InconsistentResponseStream): invalid group",
            "AWS Bedrock Runtime stream failed (InvalidClientToolArguments): invalid field",
            "Could not restore the client's tool call (argument_name)",
        ] {
            assert!(!stream_account_retryable(502, message));
            assert!(allows_failure(502, message));
        }
        assert!(stream_account_retryable(502, "connection reset"));
        assert!(stream_account_retryable(429, "throttled"));
        assert!(!stream_account_retryable(502, "content policy refusal"));
    }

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
        assert!(!allows_failure(413, "Prompt is too long: input exceeds context window"));
        assert!(!allows_failure(400, "Prompt is too long: input exceeds context window"));
        assert!(allows_failure(413, "upstream request size limit exceeded"));
    }
}
