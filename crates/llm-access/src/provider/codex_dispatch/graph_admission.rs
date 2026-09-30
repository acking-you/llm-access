//! Request-wide admission for an explicit graph, independent of native pool
//! availability.
use std::sync::Arc;

use axum::{
    body::Bytes,
    http::{request::Parts, StatusCode},
    response::Response,
};
use llm_access_codex::request::{
    prepare_gateway_request_from_bytes_with_policy, CodexRequestPolicy,
};
use llm_access_core::store::{AdminRuntimeConfig, AuthenticatedKey};
use serde_json::{json, Value};

use super::super::{
    codex_auth::normalized_codex_gateway_path,
    codex_content_review::{
        apply_codex_content_reviews, CodexContentGate, CodexContentReviewInput,
    },
    codex_sse::record_codex_preflight_failure,
    errors::codex_surface_error_response,
    limiter::{codex_key_limit_message, try_acquire_key_permit},
    usage_meta::{capture_error_message, merge_routing_diagnostics_json},
    CodexPreflightFailureRecord, LimitPermit, ProviderDispatchDeps, ProviderUsageMetadata,
    StructuredReviewContext,
};
use crate::moderation::{
    enforce_existing_moderation_ban, moderation_blocked_message,
    moderation_text_for_codex_dynamic_body, moderation_text_for_json_body,
    screen_key_codex_dynamic_cyber_moderation, screen_key_moderation, ModerationDecision,
    ModerationRequest, MODERATION_PROVIDER_CODEX,
};

#[derive(Clone)]
pub(in crate::provider) struct GraphAdmitted {
    pub permit: Arc<LimitPermit>,
    pub diagnostics: Value,
}

pub(in crate::provider) async fn check(
    key: &AuthenticatedKey,
    parts: &Parts,
    body: &Bytes,
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
) -> Result<GraphAdmitted, Response> {
    let endpoint =
        normalized_codex_gateway_path(parts.uri.path()).unwrap_or_else(|| parts.uri.path().into());
    let mut meta = ProviderUsageMetadata::from_request_parts(
        &parts.method,
        &parts.uri,
        &parts.headers,
        &deps.geoip,
    )
    .await;
    meta.structured_review_context = parts.extensions.get::<StructuredReviewContext>().cloned();
    let result = check_inner(key, parts, body, config, deps, &endpoint, &mut meta).await;
    match result {
        Ok(admitted) => Ok(admitted),
        Err((status, message)) => {
            capture_error_message(&mut meta, &message);
            meta.capture_error_class("graph_admission_rejected");
            meta.client_request_body_json = Some(body.clone());
            record_codex_preflight_failure(CodexPreflightFailureRecord {
                control_store: deps.control_store.as_ref(),
                key,
                endpoint: &endpoint,
                model: serde_json::from_slice::<Value>(body)
                    .ok()
                    .and_then(|v| v["model"].as_str().map(str::to_owned)),
                status,
                meta: &mut meta,
            })
            .await;
            Err(codex_surface_error_response(&endpoint, status, &message))
        },
    }
}

async fn check_inner(
    key: &AuthenticatedKey,
    parts: &Parts,
    body: &Bytes,
    config: &AdminRuntimeConfig,
    deps: &ProviderDispatchDeps,
    endpoint: &str,
    meta: &mut ProviderUsageMetadata,
) -> Result<GraphAdmitted, (StatusCode, String)> {
    let prepared = {
        let endpoint = endpoint.to_owned();
        let query = parts.uri.query().unwrap_or_default().to_owned();
        let method = parts.method.clone();
        let headers = parts.headers.clone();
        let body = body.clone();
        let client_version = config.codex_client_version.clone();
        let max_bytes = usize::try_from(config.max_request_body_bytes).unwrap_or(usize::MAX);
        let key = key.clone();
        super::cpu::run(move || {
            prepare_gateway_request_from_bytes_with_policy(
                &endpoint,
                &query,
                method,
                &headers,
                body,
                max_bytes,
                CodexRequestPolicy {
                    strip_encrypted_content: key.codex_strip_encrypted_content,
                    reasoning_effort: Some(key.reasoning_effort),
                    reasoning_mode: key.reasoning_mode,
                    client_version: &client_version,
                    responses_lite_enabled: key.codex_responses_lite_enabled,
                },
            )
        })
        .await
        .and_then(std::convert::identity)
        .map_err(|e| (e.status, e.message))?
    };
    if key.codex_fallback.graph.as_ref().is_some_and(|graph| {
        graph
            .stages
            .iter()
            .flat_map(|stage| &stage.nodes)
            .any(|node| node.enabled && node.provider_type != "codex")
    }) {
        if !llm_access_codex::files::input_file_ids_from_bytes(&prepared.request_body)
            .map_err(|error| (error.status, error.message))?
            .is_empty()
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "Routing across services cannot use account-bound file_id references; use a \
                 native Codex route."
                    .into(),
            ));
        }
        let client_body = prepared
            .client_request_body
            .as_ref()
            .unwrap_or(body)
            .clone();
        let has_previous = super::cpu::run(move || {
            serde_json::from_slice::<Value>(&client_body).map(|client| {
                client
                    .get("previous_response_id")
                    .is_some_and(|id| !id.is_null())
            })
        })
        .await
        .map_err(|error| (error.status, error.message))?
        .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid graph request JSON".into()))?;
        if has_previous {
            return Err((
                StatusCode::BAD_REQUEST,
                "Routing across services requires complete input history; previous_response_id \
                 belongs to a single upstream."
                    .into(),
            ));
        }
    }
    let mut diagnostics = json!({"graph_admission":{"validated":true,"moderation":"checked"}});
    // Typed internal review requests retain their existing non-recursive boundary.
    if parts.extensions.get::<StructuredReviewContext>().is_some() {
        diagnostics["graph_admission"]["moderation"] = json!("internal_review");
    } else {
        let stored = deps
            .admin_key_store
            .get_admin_key(&key.key_id)
            .await
            .map_err(|_| {
                (StatusCode::SERVICE_UNAVAILABLE, "Graph key policy is unavailable".into())
            })?
            .ok_or_else(|| {
                (StatusCode::SERVICE_UNAVAILABLE, "Graph key policy is unavailable".into())
            })?;
        let session = prepared.resolved_session_id.as_deref();
        if let ModerationDecision::Block {
            review_id,
        } = enforce_existing_moderation_ban(
            &deps.moderation_gate,
            MODERATION_PROVIDER_CODEX,
            &key.key_id,
            session,
            body,
        ) {
            meta.mark_session_blocked();
            return Err((StatusCode::FORBIDDEN, moderation_blocked_message(&review_id)));
        }
        let model = prepared
            .client_visible_model
            .as_deref()
            .or(prepared.model.as_deref())
            .unwrap_or_default();
        let (ordinary, dynamic) = {
            let key = key.clone();
            let headers = parts.headers.clone();
            let body = body.clone();
            let normalized = prepared.request_body.clone();
            let model = model.to_owned();
            let session = session.map(str::to_owned);
            let endpoint = endpoint.to_owned();
            let client_ip = meta.client_ip.clone();
            let gate = Arc::clone(&deps.moderation_gate);
            super::cpu::run(move || {
                let request = || ModerationRequest {
                    provider: MODERATION_PROVIDER_CODEX,
                    key: &key,
                    session_id: session.as_deref(),
                    endpoint: &endpoint,
                    model: &model,
                    headers: &headers,
                    body: &body,
                    client_ip: &client_ip,
                };
                let ordinary =
                    screen_key_moderation(stored.moderation_enabled, &gate, request(), || {
                        moderation_text_for_json_body(&body).unwrap_or_default()
                    });
                let dynamic = screen_key_codex_dynamic_cyber_moderation(
                    stored.moderation_enabled,
                    &gate,
                    request(),
                    || moderation_text_for_codex_dynamic_body(&normalized).unwrap_or_default(),
                );
                (ordinary, dynamic)
            })
            .await
            .map_err(|e| (e.status, e.message))?
        };
        let parent = llm_access_codex::request::resolve_codex_thread_id(&parts.headers)
            .or_else(|| session.map(str::to_owned));
        match apply_codex_content_reviews(
            [ordinary, dynamic],
            &deps.moderation_gate,
            key,
            CodexContentReviewInput {
                client_body: body,
                normalized_body: &prepared.request_body,
                source_identity: session.zip(parent.as_deref()).map(
                    |(session_id, parent_thread_id)| {
                        super::super::structured_review::ReviewSourceIdentity {
                            session_id,
                            parent_thread_id,
                        }
                    },
                ),
                excluded_codex_account_name: None,
            },
            deps,
        )
        .await
        {
            CodexContentGate::Allow {
                diagnostics: Some(review),
            } => {
                merge_routing_diagnostics_json(meta, &review.to_string());
                diagnostics["graph_content_review"] = review;
            },
            CodexContentGate::Allow {
                diagnostics: None,
            } => {},
            CodexContentGate::Block {
                review_id, ..
            } => {
                meta.mark_session_blocked();
                return Err((StatusCode::FORBIDDEN, moderation_blocked_message(&review_id)));
            },
            CodexContentGate::ReviewFailed {
                review_id,
                failure,
                diagnostics: review,
            } => {
                merge_routing_diagnostics_json(meta, &review.to_string());
                return Err((
                    failure.status(),
                    format!("Content review is temporarily unavailable. Review id: {review_id}."),
                ));
            },
        }
    }
    let permit = try_acquire_key_permit(
        &deps.request_limiter,
        key,
        key.request_max_concurrency,
        key.request_min_start_interval_ms,
    )
    .map_err(|e| (StatusCode::TOO_MANY_REQUESTS, codex_key_limit_message(&e)))?;
    Ok(GraphAdmitted {
        permit: Arc::new(permit),
        diagnostics,
    })
}
