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
        codex_content_review::{
            apply_codex_content_reviews, CodexContentGate, CodexContentReviewInput,
        },
        codex_sse::record_codex_preflight_failure,
        errors::codex_surface_error_response,
        limiter::{codex_key_limit_message, try_acquire_key_permit},
        moderation_fallback::{
            dispatch_moderation_fallback, ModerationFallbackConfig, ModerationFallbackInput,
        },
        structured_review::ReviewSourceIdentity,
        usage_meta::{capture_error_message, merge_routing_diagnostics_json},
        util::clamp_duration_ms,
        CodexPreflightFailureRecord, ProviderDispatchDeps, ProviderUsageMetadata,
        StructuredReviewContext,
    },
    diagnostics::{reject_codex_content_review_failure, CodexReviewFailureRejection},
    dispatch::prepare_codex_moderation_fallback,
};
use crate::moderation::{
    enforce_existing_moderation_ban, moderation_blocked_message,
    moderation_text_for_codex_dynamic_body, moderation_text_for_json_body,
    screen_key_codex_dynamic_cyber_moderation, screen_key_moderation, ModerationDecision,
    ModerationRequest, MODERATION_PROVIDER_CODEX,
};

pub(super) async fn dispatch(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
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
                "targets": key.codex_fallback.targets},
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
        || !matches!(endpoint.as_str(), "/v1/responses" | "/v1/messages" | "/v1/chat/completions")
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
                    client_version: &version,
                    responses_lite_enabled: key.codex_responses_lite_enabled,
                },
            )?;
            // Match the ordinary Codex entry's caller-scoped identity before
            // moderation. Generic HTTP clients need not send Codex session headers.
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
    let original_model = prepared
        .client_visible_model
        .clone()
        .or_else(|| prepared.model.clone());
    let session = prepared.resolved_session_id.as_deref();
    let mut review_id = context
        .as_ref()
        .map(|context| context.review_id.clone())
        .unwrap_or_default();
    let mut review_diagnostics = None;
    if context.is_none() {
        let existing = enforce_existing_moderation_ban(
            &deps.moderation_gate,
            MODERATION_PROVIDER_CODEX,
            &key.key_id,
            session,
            &body,
        );
        if let ModerationDecision::Block {
            review_id: id,
        } = existing
        {
            if !deps.moderation_gate.review_confirmed(&id) {
                meta.mark_session_blocked();
                return reject(
                    &deps,
                    &key,
                    &endpoint,
                    &mut meta,
                    original_model,
                    StatusCode::FORBIDDEN,
                    "moderation_blocked",
                    &moderation_blocked_message(&id),
                )
                .await;
            }
            review_id = id;
        } else {
            let screened = {
                let key = key.clone();
                let gate = Arc::clone(&deps.moderation_gate);
                let session = session.map(str::to_owned);
                let endpoint = endpoint.clone();
                let model = original_model.clone().unwrap_or_default();
                let headers = headers.clone();
                let body = prepared
                    .client_request_body
                    .clone()
                    .unwrap_or_else(|| body.clone());
                let normalized = prepared.request_body.clone();
                let ip = meta.client_ip.clone();
                super::cpu::run(move || {
                    let input = || ModerationRequest {
                        provider: MODERATION_PROVIDER_CODEX,
                        key: &key,
                        session_id: session.as_deref(),
                        endpoint: &endpoint,
                        model: &model,
                        headers: &headers,
                        body: &body,
                        client_ip: &ip,
                    };
                    // This route always retains the formal safety gate, even if
                    // the normal Codex account route has moderation disabled.
                    [
                        screen_key_moderation(true, &gate, input(), || {
                            moderation_text_for_json_body(&body).unwrap_or_default()
                        }),
                        screen_key_codex_dynamic_cyber_moderation(true, &gate, input(), || {
                            moderation_text_for_codex_dynamic_body(&normalized).unwrap_or_default()
                        }),
                    ]
                })
                .await
            };
            let screenings = match screened {
                Ok(screenings) => screenings,
                Err(error) => {
                    return reject(
                        &deps,
                        &key,
                        &endpoint,
                        &mut meta,
                        original_model,
                        error.status,
                        "moderation_unavailable",
                        &error.message,
                    )
                    .await
                },
            };
            let parent = llm_access_codex::request::resolve_codex_thread_id(&headers)
                .or_else(|| session.map(str::to_owned));
            match apply_codex_content_reviews(
                screenings,
                &deps.moderation_gate,
                &key,
                CodexContentReviewInput {
                    client_body: prepared.client_request_body.as_ref().unwrap_or(&body),
                    normalized_body: &prepared.request_body,
                    source_identity: session.zip(parent.as_deref()).map(
                        |(session_id, parent_thread_id)| ReviewSourceIdentity {
                            session_id,
                            parent_thread_id,
                        },
                    ),
                    excluded_codex_account_name: None,
                },
                &deps,
            )
            .await
            {
                CodexContentGate::Allow {
                    diagnostics,
                } => review_diagnostics = diagnostics,
                CodexContentGate::Block {
                    review_id: id,
                    diagnostics,
                    source,
                } => {
                    if !source.allows_fallback() {
                        meta.mark_session_blocked();
                        return reject(
                            &deps,
                            &key,
                            &endpoint,
                            &mut meta,
                            original_model,
                            StatusCode::FORBIDDEN,
                            "moderation_blocked",
                            &moderation_blocked_message(&id),
                        )
                        .await;
                    }
                    review_id = id;
                    review_diagnostics = diagnostics;
                },
                CodexContentGate::ReviewFailed {
                    review_id,
                    failure,
                    mut diagnostics,
                } => {
                    annotate_review(&mut diagnostics, &key);
                    return reject_codex_content_review_failure(
                        deps.control_store.as_ref(),
                        &key,
                        &prepared,
                        &endpoint,
                        &body,
                        &mut meta,
                        CodexReviewFailureRejection {
                            review_id: &review_id,
                            failure,
                            diagnostics,
                        },
                    )
                    .await;
                },
            }
        }
    }
    if let Some(diagnostics) = review_diagnostics.as_mut() {
        annotate_review(diagnostics, &key);
        if review_id.is_empty() {
            review_id = diagnostics
                .pointer("/codex_content_review/review_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string();
        }
    }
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
    let permit = match try_acquire_key_permit(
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
    };
    let fallback_config = ModerationFallbackConfig::for_key(&config, &key);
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
        permit: Arc::new(permit),
        usage_meta: meta,
        control_store: deps.control_store,
        review_id,
        review_diagnostics: review_diagnostics.map(|value| value.to_string()),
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


fn annotate_review(diagnostics: &mut serde_json::Value, key: &AuthenticatedKey) {
    if let Some(review) = diagnostics
        .get_mut("codex_content_review")
        .and_then(serde_json::Value::as_object_mut)
    {
        review.insert("review_model".into(), json!("key_fallback_chain"));
        review.insert("review_model_chain".into(), json!(key.codex_fallback.targets));
        review.insert("codex_upstream_allowed".into(), json!(false));
    }
}
