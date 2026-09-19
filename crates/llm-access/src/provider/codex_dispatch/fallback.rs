//! Account-independent Codex API entry for keys that use managed model chains.
use std::{sync::Arc, time::Instant};

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use llm_access_codex::request::{
    apply_cpa_request_identity, prepare_gateway_request_from_bytes_with_policy, CodexRequestPolicy,
};
use llm_access_core::{provider::ProviderType, store::AuthenticatedKey};
use serde_json::json;

use super::{
    super::{
        codex_auth::normalized_codex_gateway_path,
        codex_sse::record_codex_preflight_failure,
        errors::codex_surface_error_response,
        limiter::{codex_key_limit_message, try_acquire_key_permit},
        moderation_fallback::{
            dispatch_moderation_fallback, ModerationFallbackConfig, ModerationFallbackInput,
        },
        usage_meta::{capture_error_message, merge_routing_diagnostics_json},
        util::clamp_duration_ms,
        CodexPreflightFailureRecord, ProviderDispatchDeps, ProviderUsageMetadata,
        StructuredReviewContext,
    },
    dispatch::prepare_codex_moderation_fallback,
};
pub(super) async fn dispatch(
    mut key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
    let automatic = request
        .extensions()
        .get::<super::automatic::AutomaticRequest>()
        .cloned();
    if automatic.is_some() {
        key.codex_fallback.enabled = true;
    }
    let context = request
        .extensions()
        .get::<StructuredReviewContext>()
        .cloned();
    let caller_credential = request
        .extensions()
        .get::<super::super::CodexCallerCredential>()
        .map(|credential| credential.0.clone())
        .unwrap_or_else(|| key.key_id.clone());
    let method = request.method().clone();
    let headers = request.headers().clone();
    let query = request.uri().query().map(str::to_owned);
    let endpoint = normalized_codex_gateway_path(request.uri().path())
        .unwrap_or_else(|| request.uri().path().to_string());
    let mut meta =
        ProviderUsageMetadata::from_request_parts(&method, request.uri(), &headers, &deps.geoip)
            .await
            .with_request_activity(Arc::clone(&deps.request_activity), &key.key_id);
    meta.structured_review_context = context.clone();
    merge_routing_diagnostics_json(
        &mut meta,
        &json!({
            "codex_key_route": {"mode": "fallback_only", "codex_account_dispatch": false,
                "targets": key.codex_fallback.targets, "gateway_moderation": "bypassed"},
            "special_request_type": "codex_key_fallback",
        })
        .to_string(),
    );
    if let Some(context) = context.as_ref() {
        merge_routing_diagnostics_json(
            &mut meta,
            &super::diagnostics::structured_review_routing_diagnostics(context).to_string(),
        );
    }
    if let Some(automatic) = &automatic {
        merge_routing_diagnostics_json(&mut meta, &automatic.diagnostics.to_string());
        merge_routing_diagnostics_json(
            &mut meta,
            &json!({
                "codex_request_chain": automatic.chain,
                "codex_key_route": {"mode":"fallback_only", "trigger":automatic.trigger,
                    "gateway_moderation":"bypassed", "codex_account_dispatch":false,
                    "targets":key.codex_fallback.targets},
            })
            .to_string(),
        );
    }
    if let Err(message) = key.codex_fallback.clone().normalize() {
        return reject(
            &deps,
            &key,
            &endpoint,
            &mut meta,
            None,
            StatusCode::SERVICE_UNAVAILABLE,
            "codex_fallback_invalid_config",
            message,
        )
        .await;
    }
    if endpoint == "/v1/models" && method == Method::GET {
        return Json(
            json!({"object":"list", "data":key.codex_fallback.targets.iter().map(|target| {
            json!({"id":target.model,"object":"model","created":0,"owned_by":target.provider_type})
        }).collect::<Vec<_>>()}),
        )
        .into_response();
    }
    if method != Method::POST
        || (!matches!(endpoint.as_str(), "/v1/responses" | "/v1/messages" | "/v1/chat/completions")
            && !(automatic.is_some()
                && matches!(
                    endpoint.as_str(),
                    "/v1/responses/compact" | "/v1/guardian" | "/v1/guardian-classifier"
                )))
    {
        return reject(
            &deps,
            &key,
            &endpoint,
            &mut meta,
            None,
            StatusCode::BAD_REQUEST,
            "codex_fallback_unsupported_endpoint",
            "Fallback-only keys support HTTP Responses, Messages and Chat Completions; this \
             endpoint cannot use Codex accounts.",
        )
        .await;
    }
    let config = match deps.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => {
            return reject(
                &deps,
                &key,
                &endpoint,
                &mut meta,
                None,
                StatusCode::SERVICE_UNAVAILABLE,
                "codex_fallback_config_unavailable",
                "Fallback configuration is unavailable.",
            )
            .await
        },
    };
    let max_body = usize::try_from(config.max_request_body_bytes).unwrap_or(usize::MAX);
    let started = Instant::now();
    let body = match to_bytes(request.into_body(), max_body).await {
        Ok(body) => body,
        Err(_) => {
            return reject(
                &deps,
                &key,
                &endpoint,
                &mut meta,
                None,
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "Request body exceeds the configured limit.",
            )
            .await
        },
    };
    meta = meta.with_request_body(&body, clamp_duration_ms(started.elapsed()));
    meta.client_request_body_json = Some(body.clone());
    let parse_started = Instant::now();
    let prepared = {
        let endpoint = endpoint.clone();
        let query = query.clone();
        let headers = headers.clone();
        let body = body.clone();
        let version = config.codex_client_version.clone();
        super::cpu::run(move || {
            let mut prepared = prepare_gateway_request_from_bytes_with_policy(
                &endpoint,
                query.as_deref().unwrap_or_default(),
                method,
                &headers,
                body,
                max_body,
                CodexRequestPolicy {
                    reasoning_effort: Some(key.reasoning_effort),
                    client_version: &version,
                    responses_lite_enabled: key.codex_responses_lite_enabled,
                },
            )?;
            // Preserve the ordinary Codex entry's caller-scoped protocol identity.
            // Generic HTTP clients need not send Codex session headers.
            apply_cpa_request_identity(&mut prepared, &caller_credential, &headers)?;
            Ok(prepared)
        })
        .await
        .and_then(std::convert::identity)
    };
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(error) => {
            return reject(
                &deps,
                &key,
                &endpoint,
                &mut meta,
                None,
                error.status,
                "invalid_request",
                &error.message,
            )
            .await
        },
    };
    meta.mark_pre_handler_done(clamp_duration_ms(parse_started.elapsed()));
    meta.last_message_content = prepared.last_message_content.clone();
    if automatic.is_some() {
        super::super::codex_turn_state::capture_request_classification(
            &mut meta, &prepared, &headers,
        );
    }
    let original_model = prepared
        .client_visible_model
        .clone()
        .or_else(|| prepared.model.clone());
    // This key policy is a direct managed-model route. It does not consult
    // gateway content moderation or existing moderation bans. Explicit nested
    // reviewer calls may still carry correlation from their owning request.
    let review_id = context
        .as_ref()
        .map(|context| context.review_id.clone())
        .unwrap_or_default();
    let (fallback_body, adapter) = match prepare_codex_moderation_fallback(&prepared, &body) {
        Ok(value) => value,
        Err(message) => {
            return reject(
                &deps,
                &key,
                &endpoint,
                &mut meta,
                original_model,
                StatusCode::BAD_REQUEST,
                "codex_fallback_invalid_request",
                &message,
            )
            .await
        },
    };
    let permit = if automatic.is_some() {
        deps.request_limiter
            .try_acquire(format!("fallback:{}", key.key_id), None, None)
            .expect("unlimited fallback scope")
    } else {
        match try_acquire_key_permit(
            &deps.request_limiter,
            &key,
            key.request_max_concurrency,
            key.request_min_start_interval_ms,
        ) {
            Ok(permit) => permit,
            Err(error) => {
                return reject(
                    &deps,
                    &key,
                    &endpoint,
                    &mut meta,
                    original_model,
                    StatusCode::TOO_MANY_REQUESTS,
                    "key_concurrency",
                    &codex_key_limit_message(&error),
                )
                .await
            },
        }
    };
    let fallback_config = ModerationFallbackConfig::for_key(&config, &key);
    let capture_success_details =
        key.codex_full_request_logging_enabled || meta.structured_review_context.is_some();
    dispatch_moderation_fallback(ModerationFallbackInput {
        key,
        provider_type: ProviderType::Codex,
        endpoint,
        query,
        original_model,
        request_headers: headers,
        client_body: body,
        body: fallback_body,
        response_adapter: adapter,
        config: fallback_config,
        capture_success_details,
        permit: Arc::new(permit),
        usage_meta: meta,
        control_store: deps.control_store,
        review_id,
        review_diagnostics: None,
    })
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "Keeps each preflight rejection and its usage record in one operation"
)]
async fn reject(
    deps: &ProviderDispatchDeps,
    key: &AuthenticatedKey,
    endpoint: &str,
    meta: &mut ProviderUsageMetadata,
    model: Option<String>,
    status: StatusCode,
    class: &str,
    message: &str,
) -> Response {
    capture_error_message(meta, message);
    meta.capture_error_class(class);
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store: deps.control_store.as_ref(),
        key,
        endpoint,
        model,
        status,
        meta,
    })
    .await;
    codex_surface_error_response(endpoint, status, message)
}
