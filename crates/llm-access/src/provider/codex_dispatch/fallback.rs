//! Independent model attempts after the Codex primary path has failed.
use std::{sync::Arc, time::Instant};

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    response::Response,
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
pub(in crate::provider) async fn dispatch(
    mut key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
    automatic: super::super::request_fallback::AutomaticRequest,
) -> Response {
    key.codex_fallback.enabled = true;
    let graph_admitted = request
        .extensions()
        .get::<super::graph_admission::GraphAdmitted>()
        .cloned();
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
            "codex_key_route": {"mode": "model_chain", "codex_account_dispatch": false,
                "targets": key.codex_fallback.targets, "graph_enabled": key.codex_fallback.graph.is_some(), "gateway_moderation": "bypassed"},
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
    merge_routing_diagnostics_json(&mut meta, &automatic.diagnostics.to_string());
    merge_routing_diagnostics_json(
        &mut meta,
        &json!({
            "codex_request_chain": automatic.chain,
            "codex_key_route": {"mode":"model_chain", "trigger":automatic.trigger,
                "gateway_moderation":if graph_admitted.is_some() { "checked_at_graph_entry" } else { "bypassed" }, "codex_account_dispatch":false,
                "targets":key.codex_fallback.targets, "graph_enabled":key.codex_fallback.graph.is_some()},
        })
        .to_string(),
    );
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
    deps.codex_session_capacity.identities.configure(
        super::super::codex_session_affinity::CodexAffinityRuntimeConfig::from_admin_config(
            &config,
        )
        .identity_config(),
    );
    if let Err(response) = super::super::codex_capacity_routing::restore_session_identities(
        &deps.codex_session_capacity,
        deps.control_store.as_ref(),
        &mut meta,
        &endpoint,
    )
    .await
    {
        record_codex_preflight_failure(CodexPreflightFailureRecord {
            control_store: deps.control_store.as_ref(),
            key: &key,
            endpoint: &endpoint,
            model: None,
            status: response.status(),
            meta: &mut meta,
        })
        .await;
        return response;
    }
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
        let identities = Arc::clone(&deps.codex_session_capacity.identities);
        super::cpu::run(move || {
            let mut prepared = prepare_gateway_request_from_bytes_with_policy(
                &endpoint,
                query.as_deref().unwrap_or_default(),
                method,
                &headers,
                body,
                max_body,
                CodexRequestPolicy {
                    strip_encrypted_content: key.codex_strip_encrypted_content,
                    reasoning_effort: Some(key.reasoning_effort),
                    reasoning_mode: key.reasoning_mode,
                    client_version: &version,
                    responses_lite_enabled: key.codex_responses_lite_enabled,
                },
            )?;
            // Preserve the ordinary Codex entry's caller-scoped protocol identity.
            // Generic HTTP clients need not send Codex session headers.
            apply_cpa_request_identity(
                &mut prepared,
                &caller_credential,
                &headers,
                &mut identities.scope(),
            )?;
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
    let original_model = prepared
        .client_visible_model
        .clone()
        .or_else(|| prepared.model.clone());
    // The primary path already owns Codex admission and moderation. Explicit nested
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
    let permit = if let Some(admitted) = graph_admitted {
        merge_routing_diagnostics_json(&mut meta, &admitted.diagnostics.to_string());
        admitted.permit
    } else {
        Arc::new(
            deps.request_limiter
                .try_acquire(format!("fallback:{}", key.key_id), None, None)
                .expect("unlimited fallback scope"),
        )
    };
    let mut fallback_config = ModerationFallbackConfig::for_key(
        &config,
        &key,
        original_model.as_deref().unwrap_or_default(),
    );
    fallback_config.stopped = Some(automatic.stopped.clone());
    fallback_config.progress = Some(automatic.progress.clone());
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
        permit,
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
