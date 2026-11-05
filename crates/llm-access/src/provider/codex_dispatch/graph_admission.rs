//! Request-wide admission for an explicit graph, independent of native pool
//! availability.
use std::sync::Arc;

use axum::{
    body::Bytes,
    http::{request::Parts, StatusCode},
    response::Response,
};
use llm_access_codex::request::{
    apply_cpa_request_identity, prepare_gateway_request_from_bytes_with_policy, CodexRequestPolicy,
};
use llm_access_core::store::{AdminRuntimeConfig, AuthenticatedKey};
use serde_json::{json, Value};

use super::super::{
    codex_auth::normalized_codex_gateway_path,
    codex_content_review::{
        apply_codex_content_reviews, CodexContentGate, CodexContentReviewInput,
    },
    codex_session_affinity::CodexAffinityRuntimeConfig,
    codex_sse::record_codex_preflight_failure,
    errors::codex_surface_error_response,
    limiter::{codex_key_limit_message, try_acquire_key_permit},
    structured_review::ReviewFailure,
    usage_meta::{capture_error_message, capture_response_body, merge_routing_diagnostics_json},
    CodexCallerCredential, CodexPreflightFailureRecord, LimitPermit, ProviderDispatchDeps,
    ProviderUsageMetadata, StructuredReviewContext,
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

struct AdmissionFailure {
    status: StatusCode,
    message: String,
    review: Option<Box<ReviewFailure>>,
}

impl From<(StatusCode, String)> for AdmissionFailure {
    fn from((status, message): (StatusCode, String)) -> Self {
        Self {
            status,
            message,
            review: None,
        }
    }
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
        Err(failure) => {
            let AdmissionFailure {
                status,
                message,
                review,
            } = failure;
            capture_error_message(
                &mut meta,
                review
                    .as_ref()
                    .map_or(message.as_str(), |failure| failure.message.as_str()),
            );
            meta.capture_error_class(
                review
                    .as_ref()
                    .map_or("graph_admission_rejected", |failure| failure.kind),
            );
            if let Some(response) = review
                .as_ref()
                .and_then(|failure| failure.terminal_response.as_ref())
            {
                capture_response_body(&mut meta, &response.public_body());
            }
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
            Err(review
                .and_then(|failure| failure.terminal_response)
                .map_or_else(
                    || codex_surface_error_response(&endpoint, status, &message),
                    |response| response.into_response(),
                ))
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
) -> Result<GraphAdmitted, AdmissionFailure> {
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
        let client_body = prepared.client_request_body.as_ref().unwrap_or(body);
        super::super::moderation_fallback::validate_portable_history(client_body)
            .map_err(|message| (StatusCode::BAD_REQUEST, message.to_owned()))?;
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
        // Graph admission runs before native dispatch. Resolve the same CPA
        // identity here so headerless clients and prompt-cache sessions can
        // enter review even when a custom service is the first/only node.
        let identities = Arc::clone(&deps.codex_session_capacity.identities);
        identities
            .configure(CodexAffinityRuntimeConfig::from_admin_config(config).identity_config());
        deps.codex_session_capacity
            .restore(deps.control_store.as_ref())
            .await
            .map_err(|error| {
                tracing::warn!(%error, "Codex graph session restore failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Codex session identities could not be restored".into(),
                )
            })?;
        let prepared = {
            let credential = parts
                .extensions
                .get::<CodexCallerCredential>()
                .map(|credential| credential.0.clone())
                .unwrap_or_else(|| key.key_id.clone());
            let headers = parts.headers.clone();
            super::cpu::run(move || {
                let mut prepared = prepared;
                apply_cpa_request_identity(
                    &mut prepared,
                    &credential,
                    &headers,
                    &mut identities.scope(),
                )?;
                Ok(prepared)
            })
            .await
            .and_then(std::convert::identity)
            .map_err(|e| (e.status, e.message))?
        };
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
            return Err((StatusCode::FORBIDDEN, moderation_blocked_message(&review_id)).into());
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
        let parent = prepared.affinity_thread_id.as_deref().or(session);
        match apply_codex_content_reviews(
            [ordinary, dynamic],
            &deps.moderation_gate,
            key,
            CodexContentReviewInput {
                client_body: body,
                normalized_body: &prepared.request_body,
                source_identity: session.zip(parent).map(|(session_id, parent_thread_id)| {
                    super::super::structured_review::ReviewSourceIdentity {
                        session_id,
                        parent_thread_id,
                    }
                }),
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
                return Err((StatusCode::FORBIDDEN, moderation_blocked_message(&review_id)).into());
            },
            CodexContentGate::ReviewFailed {
                review_id: _,
                failure,
                diagnostics: review,
            } => {
                merge_routing_diagnostics_json(meta, &review.to_string());
                return Err(AdmissionFailure {
                    status: failure.status(),
                    message: super::super::structured_review::PUBLIC_REVIEW_ERROR_MESSAGE.into(),
                    review: Some(Box::new(failure)),
                });
            },
        }
    }
    let permit = if let Some(held) = parts
        .extensions
        .get::<super::super::structured_review_kiro::ReviewKeyPermit>()
    {
        held.0.clone()
    } else {
        Arc::new(
            try_acquire_key_permit(
                &deps.request_limiter,
                key,
                key.request_max_concurrency,
                key.request_min_start_interval_ms,
            )
            .map_err(|e| (StatusCode::TOO_MANY_REQUESTS, codex_key_limit_message(&e)))?,
        )
    };
    Ok(GraphAdmitted {
        permit,
        diagnostics,
    })
}
