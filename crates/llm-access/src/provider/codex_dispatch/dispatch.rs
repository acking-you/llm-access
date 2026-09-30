//! Codex proxy dispatch, upstream-response adaptation, and stream relay.
use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime},
};

use axum::{
    body::{to_bytes, Body, Bytes},
    http::{Method, Request, StatusCode},
    response::{IntoResponse, Response},
};
use eventsource_stream::Event as SseEvent;
use llm_access_codex::{
    request::{
        align_responses_lite_prefix_ids, align_responses_store_with_upstream,
        apply_cpa_request_identity, apply_gpt53_codex_spark_mapping,
        extract_last_message_content as extract_codex_last_message_content,
        force_account_installation_id, is_codex_usage_pre_subtraction_candidate,
        prepare_codex_http_request_body, prepare_gateway_request_from_bytes_with_policy,
        CodexRequestPolicy,
    },
    types::{CodexResolvedSessionSource, GatewayResponseAdapter, PreparedGatewayRequest},
};
use llm_access_core::store::{
    is_terminal_codex_auth_error, AuthenticatedKey, ControlStore, ProviderCodexRoute,
};
use serde_json::json;

use super::{
    super::{
        build_codex_affinity_id,
        client::provider_client,
        codex_auth::{
            add_codex_upstream_headers, codex_upstream_base_url, compute_codex_upstream_url,
            load_codex_dispatch_runtime_config, normalized_codex_gateway_path,
            retry_codex_with_recovered_reasoning,
        },
        codex_content_review::{
            apply_codex_content_reviews, CodexContentGate, CodexContentReviewInput,
        },
        codex_environment::apply_route_default_environment,
        codex_error_disposition::{codex_error_disposition, CodexErrorDisposition},
        codex_models::codex_openai_models_response,
        codex_sse::record_codex_preflight_failure,
        codex_upstream_error::{
            classify_codex_upstream_failure, CodexClassifiedUpstreamError, CodexUpstreamErrorClass,
        },
        errors::{
            codex_surface_error_body, codex_surface_error_response,
            randomized_same_account_retry_delay, SameAccountRetryReason,
        },
        limiter::{codex_key_limit_message, codex_key_limit_response, try_acquire_key_permit},
        moderation_fallback::{
            dispatch_moderation_fallback, is_moderation_fallback_hop, ModerationFallbackConfig,
            ModerationFallbackInput, ModerationFallbackResponseAdapter,
        },
        route_selection::{
            hydrate_codex_route_for_dispatch, select_codex_same_account_retry_with_permit,
            CodexRouteSelectionContext, CodexRouteSelectionDiagnostics,
        },
        usage_meta::{
            capture_client_request_body_json, capture_codex_account_installation_id,
            capture_codex_dispatch_request_json, capture_error_body, capture_error_message,
            extract_model_from_json_body, merge_routing_diagnostics_json,
        },
        util::clamp_duration_ms,
        CodexAuthSnapshot, CodexCompletedResponseContext, CodexPreflightFailureRecord,
        CodexStreamContext, CodexUpstreamResponseContext, CodexUpstreamResponseParts, LimitPermit,
        ProviderDispatchDeps, ProviderUsageMetadata, RpmLimitRejection, RpmLimiter,
    },
    retry::PrimaryRetryPolicy,
    *,
};
use crate::{
    codex_refresh,
    moderation::{
        enforce_existing_moderation_ban, moderation_blocked_message,
        moderation_text_for_codex_dynamic_body, moderation_text_for_json_body,
        screen_key_codex_dynamic_cyber_moderation, screen_key_moderation, ModerationDecision,
        ModerationRequest, MODERATION_PROVIDER_CODEX,
    },
};

pub async fn dispatch_codex_proxy(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
    let graph_admitted = request
        .extensions()
        .get::<super::graph_admission::GraphAdmitted>()
        .cloned();
    let automatic = request
        .extensions()
        .get::<super::super::request_fallback::AutomaticRequest>()
        .cloned();
    let automatic_fallback = automatic.is_some();
    let review_deps = deps.clone();
    let structured_review_context = request
        .extensions()
        .get::<super::super::StructuredReviewContext>()
        .cloned();
    let cpa_caller_credential = request
        .extensions()
        .get::<super::super::CodexCallerCredential>()
        .map(|credential| credential.0.clone())
        .unwrap_or_else(|| key.key_id.clone());
    let ProviderDispatchDeps {
        route_store,
        control_store,
        geoip,
        admin_config_store,
        request_limiter,
        rpm_limiter,
        codex_session_capacity,
        codex_account_cooldowns,
        codex_session_affinity,
        codex_session_rejection,
        codex_turn_state,
        request_activity,
        moderation_gate,
        global_request_limiter,
        ..
    } = deps;
    let mut usage_meta = ProviderUsageMetadata::from_request_parts(
        request.method(),
        request.uri(),
        request.headers(),
        &geoip,
    )
    .await
    .with_request_activity(Arc::clone(&request_activity), &key.key_id);
    usage_meta.structured_review_context = structured_review_context.clone();
    if let Some(context) = structured_review_context.as_ref() {
        usage_meta.routing_diagnostics_json =
            Some(structured_review_routing_diagnostics(context).to_string());
    }
    if let Some(automatic) = request
        .extensions()
        .get::<super::super::request_fallback::AutomaticRequest>()
    {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &json!({"codex_request_chain":automatic.chain}).to_string(),
        );
    }
    if let Some(automatic) = &automatic {
        merge_routing_diagnostics_json(&mut usage_meta, &automatic.diagnostics.to_string());
    }
    if let Some(admitted) = &graph_admitted {
        merge_routing_diagnostics_json(&mut usage_meta, &admitted.diagnostics.to_string());
    }
    // Candidate load only. Permit wait is `select_codex_route_with_account_permit`.
    let mut routes = match route_store.resolve_codex_route_report(&key).await {
        Ok(report) if !report.routes.is_empty() => {
            usage_meta.record_codex_route_resolve(&report.timing);
            report.routes
        },
        Ok(report) => {
            usage_meta.record_codex_route_resolve(&report.timing);
            return (StatusCode::SERVICE_UNAVAILABLE, "codex route is not configured")
                .into_response();
        },
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "codex route resolution failed")
                .into_response();
        },
    };
    if let Some(automatic) = &automatic {
        let mut candidates = automatic.pool.candidates.lock();
        // Freeze the pool for this request so additions cannot prolong retries.
        if candidates.is_empty() {
            candidates.extend(routes.iter().map(|route| route.account_name.clone()));
        }
        let visited = automatic.pool.visited.lock();
        routes.retain(|route| {
            candidates.contains(&route.account_name) && !visited.contains(&route.account_name)
        });
    }
    if let Some(held_account) = structured_review_context
        .as_ref()
        .and_then(|context| context.excluded_codex_account_name.as_deref())
    {
        // A source WebSocket owns its account permit for the connection's
        // lifetime. A nested reviewer must use another eligible account;
        // otherwise a max-concurrency=1 route waits on its own permit forever.
        routes.retain(|route| route.account_name != held_account);
        if routes.is_empty() {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "no independent Codex account is available for structured review",
            )
                .into_response();
        }
    }
    let Some(gateway_path) = normalized_codex_gateway_path(request.uri().path()) else {
        return (StatusCode::NOT_FOUND, "unsupported codex gateway endpoint").into_response();
    };
    let query = request
        .uri()
        .query()
        .map(|query| format!("?{query}"))
        .unwrap_or_default();
    let strict_session_rejection_enabled = routes
        .iter()
        .any(|route| route.codex_strict_session_rejection_enabled);
    let upstream_base = codex_upstream_base_url();
    let method = request.method().clone();
    let request_headers = request.headers().clone();
    let moderation_fallback_hop = is_moderation_fallback_hop(&request_headers);
    let runtime_config = match load_codex_dispatch_runtime_config(admin_config_store.as_ref()).await
    {
        Ok(config) => config,
        Err(response) => return response,
    };

    if gateway_path == "/v1/models" && method == Method::GET {
        let Some(route) = routes.into_iter().next() else {
            return (StatusCode::SERVICE_UNAVAILABLE, "codex route is not configured")
                .into_response();
        };
        let route = match hydrate_codex_route_for_dispatch(route, route_store.as_ref()).await {
            Ok(route) => route,
            Err(response) => return response,
        };
        return codex_openai_models_response(
            route,
            route_store,
            &request_headers,
            query.trim_start_matches('?'),
            &upstream_base,
            &runtime_config.client_version,
            (request_activity.as_ref(), &key.key_id),
        )
        .await;
    }

    normalize_codex_rpm_limits(&mut routes);

    let max_request_body_bytes = runtime_config.max_request_body_bytes;
    let body_read_started = Instant::now();
    if let Some(declared_len) = super::super::declared_http_content_length(&request_headers) {
        if declared_len > u64::try_from(max_request_body_bytes).unwrap_or(u64::MAX) {
            usage_meta = usage_meta.with_declared_request_body(
                declared_len,
                clamp_duration_ms(body_read_started.elapsed()),
            );
            return reject_codex_request_body_too_large(
                control_store.as_ref(),
                &key,
                &gateway_path,
                &mut usage_meta,
            )
            .await;
        }
    }
    let body = match to_bytes(request.into_body(), max_request_body_bytes).await {
        Ok(body) => body,
        Err(_) => {
            return reject_codex_request_body_too_large(
                control_store.as_ref(),
                &key,
                &gateway_path,
                &mut usage_meta,
            )
            .await;
        },
    };
    usage_meta =
        usage_meta.with_request_body(&body, clamp_duration_ms(body_read_started.elapsed()));
    if key.codex_full_request_logging_enabled && usage_meta.client_request_body_json.is_none() {
        usage_meta.client_request_body_json = Some(body.clone());
    }
    let parse_started = Instant::now();
    let preparation = {
        let path = gateway_path.clone();
        let query = query.clone();
        let headers = request_headers.clone();
        let body = body.clone();
        let client_version = runtime_config.client_version.clone();
        let responses_lite_enabled = key.codex_responses_lite_enabled;
        let strip_encrypted_content = key.codex_strip_encrypted_content;
        let reasoning_effort = Some(key.reasoning_effort);
        let reasoning_mode = key.reasoning_mode;
        let check_usage_allowance = runtime_config.usage_pre_subtraction_enabled
            && runtime_config.usage_pre_subtraction_tokens > 0;
        super::cpu::run(move || {
            prepare_gateway_request_from_bytes_with_policy(
                &path,
                &query,
                method,
                &headers,
                body.clone(),
                max_request_body_bytes,
                CodexRequestPolicy {
                    strip_encrypted_content,
                    reasoning_effort,
                    reasoning_mode,
                    client_version: &client_version,
                    responses_lite_enabled,
                },
            )
            .map(|prepared| {
                let usage_allowance_eligible = check_usage_allowance
                    && is_codex_usage_pre_subtraction_candidate(
                        &path,
                        &body,
                        prepared.model.as_deref(),
                    );
                (prepared, usage_allowance_eligible)
            })
        })
        .await
        .and_then(std::convert::identity)
    };
    let (mut prepared, usage_allowance_eligible) = match preparation {
        Ok(prepared) => prepared,
        Err(err) => {
            if usage_meta.client_request_body_json.is_none() {
                usage_meta.client_request_body_json = Some(body.clone());
            }
            if usage_meta.last_message_content.is_none() {
                usage_meta.last_message_content =
                    extract_codex_last_message_content(&body).ok().flatten();
            }
            tracing::error!(
                key_id = %key.key_id,
                endpoint = %gateway_path,
                status = %err.status,
                error_message = %err.message,
                "codex request rejected before upstream dispatch"
            );
            capture_error_message(&mut usage_meta, &err.message);
            usage_meta.capture_error_class(if err.status.is_client_error() {
                "invalid_request"
            } else {
                "gateway_preflight"
            });
            capture_error_body(
                &mut usage_meta,
                &codex_surface_error_body(&gateway_path, err.status, &err.message),
            );
            record_codex_preflight_failure(CodexPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                endpoint: &gateway_path,
                model: extract_model_from_json_body(&body),
                status: err.status,
                meta: &mut usage_meta,
            })
            .await;
            return codex_surface_error_response(&gateway_path, err.status, &err.message);
        },
    };
    usage_meta.mark_pre_handler_done(clamp_duration_ms(parse_started.elapsed()));
    if usage_allowance_eligible {
        merge_routing_diagnostics_json(
            &mut usage_meta,
            &json!({
                "codex_usage_pre_subtraction": {
                    "eligible": true,
                    "configured_tokens": runtime_config.usage_pre_subtraction_tokens,
                }
            })
            .to_string(),
        );
    }
    let identity_model = prepared.model.clone();
    let identity = {
        let credential = cpa_caller_credential;
        let headers = request_headers.clone();
        super::cpu::run(move || {
            apply_cpa_request_identity(&mut prepared, &credential, &headers).map(|()| prepared)
        })
        .await
        .and_then(std::convert::identity)
    };
    let mut prepared = match identity {
        Ok(prepared) => prepared,
        Err(err) => {
            capture_error_message(&mut usage_meta, &err.to_string());
            usage_meta.capture_error_class("gateway_preflight");
            record_codex_preflight_failure(CodexPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                endpoint: &gateway_path,
                model: identity_model,
                status: StatusCode::INTERNAL_SERVER_ERROR,
                meta: &mut usage_meta,
            })
            .await;
            return codex_surface_error_response(
                &gateway_path,
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed to derive CPA upstream session identity",
            );
        },
    };
    if let Some(context) = structured_review_context.as_ref() {
        // CPA normally promotes `prompt_cache_key` to the upstream session id.
        // Guardian does not: descendants retain the root session id while
        // carrying their own thread id and a parent-thread cache prefix.
        prepared.upstream_session_id = Some(context.source_session_id.clone());
    }
    usage_meta.last_message_content = prepared.last_message_content.clone();
    let mut limit_ids_by_account =
        resolved_codex_limit_ids_by_account(codex_account_cooldowns.as_ref(), &routes, &prepared);
    if let Some(limit_id) = single_resolved_limit_id(&routes, &limit_ids_by_account) {
        routes = match route_store
            .resolve_codex_route_report_for_limit(&key, Some(&limit_id))
            .await
        {
            Ok(report) if !report.routes.is_empty() => {
                usage_meta.record_codex_route_resolve(&report.timing);
                report.routes
            },
            Ok(report) => {
                usage_meta.record_codex_route_resolve(&report.timing);
                return (StatusCode::SERVICE_UNAVAILABLE, "codex route is not configured")
                    .into_response();
            },
            Err(_) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, "codex route resolution failed")
                    .into_response();
            },
        };
        limit_ids_by_account = resolved_codex_limit_ids_by_account(
            codex_account_cooldowns.as_ref(),
            &routes,
            &prepared,
        );
    }
    let request_file_ids =
        match llm_access_codex::files::input_file_ids_from_bytes(&prepared.request_body) {
            Ok(ids) => ids,
            Err(error) => {
                return codex_surface_error_response(&gateway_path, error.status, &error.message)
            },
        };
    let mut file_ids = request_file_ids
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    if let Some(id) = gateway_path
        .strip_prefix("/v1/files/")
        .and_then(|path| path.strip_suffix("/uploaded"))
    {
        file_ids.push(id);
    }
    if !file_ids.is_empty() {
        if let Some(automatic) = &automatic {
            // Account-bound uploads cannot be replayed on another provider.
            automatic.stopped.store(true, Ordering::Release);
        }
    }
    let file_owner = match llm_access_codex::files::resolve_file_owner(
        route_store.as_ref(),
        &key.key_id,
        &file_ids,
    )
    .await
    {
        Ok(owner) => owner,
        Err(error) => {
            return codex_surface_error_response(&gateway_path, error.status, &error.message)
        },
    };
    if let Some(owner) = &file_owner {
        routes.retain(|route| route.account_name == owner.account_name);
        if routes.is_empty() {
            return codex_surface_error_response(
                &gateway_path,
                StatusCode::SERVICE_UNAVAILABLE,
                "file upload account is unavailable for this key",
            );
        }
    }
    let codex_affinity_id = if let Some(context) = structured_review_context.as_ref() {
        // Account affinity and strict rejection are reviewer-thread state.
        // Keeping that local state off the root session mirrors Guardian's
        // separate child thread without changing the upstream session header.
        build_codex_affinity_id(
            &key.key_id,
            Some(&context.reviewer_thread_id),
            Some(CodexResolvedSessionSource::HeaderThreadId),
        )
    } else {
        codex_session_affinity.request_id(&key.key_id, &prepared, &runtime_config.affinity)
    };
    let subagent_parent_affinity_id = build_codex_affinity_id(
        &key.key_id,
        prepared.affinity_parent_thread_id.as_deref(),
        Some(CodexResolvedSessionSource::MetadataThreadId),
    );
    let fork_parent_affinity_id = build_codex_affinity_id(
        &key.key_id,
        prepared.forked_from_thread_id.as_deref(),
        Some(CodexResolvedSessionSource::MetadataThreadId),
    );
    let codex_model = prepared
        .client_visible_model
        .clone()
        .or_else(|| prepared.model.clone())
        .unwrap_or_default();
    let codex_session_id = prepared
        .resolved_session_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let codex_parent_thread_id =
        llm_access_codex::request::resolve_codex_thread_id(&request_headers)
            .or_else(|| codex_session_id.map(ToString::to_string));
    let codex_review_source_identity = codex_session_id.zip(codex_parent_thread_id.as_deref()).map(
        |(session_id, parent_thread_id)| super::super::structured_review::ReviewSourceIdentity {
            session_id,
            parent_thread_id,
        },
    );
    if automatic_fallback {
        if let Some(response) = super::super::codex_admission::reject_unavailable(
            super::super::codex_admission::AdmissionRequest {
                limiter: &request_limiter,
                rpm: &rpm_limiter,
                rpm_exempt: key.codex_account_rpm_exempt,
                cooldowns: &codex_account_cooldowns,
                routes: &routes,
                failed: &HashSet::new(),
                preferred: None,
                ticket_priorities: None,
                session_counts: None,
                selection: CodexRouteSelectionContext {
                    endpoint: &gateway_path,
                    limit_ids_by_account: &limit_ids_by_account,
                    requested_model: prepared.model.as_deref(),
                },
            },
            &mut usage_meta,
        ) {
            record_codex_terminal_failure_usage(
                control_store.as_ref(),
                &key,
                &prepared,
                &gateway_path,
                &body,
                response.status(),
                &mut usage_meta,
            )
            .await;
            return response;
        }
    }
    let mut content_review_diagnostics = None;
    // Nested policy-review calls carry a typed extension. They must bypass the
    // source key's moderation route or the recalled keyword in the review
    // payload would recursively trigger another review.
    if structured_review_context.is_none() && graph_admitted.is_none() {
        if let ModerationDecision::Block {
            review_id,
        } = enforce_existing_moderation_ban(
            &moderation_gate,
            MODERATION_PROVIDER_CODEX,
            &key.key_id,
            codex_session_id,
            &body,
        ) {
            if moderation_gate.review_confirmed(&review_id)
                && key.moderation_fallback_enabled
                && file_owner.is_none()
                && !automatic_fallback
                && !moderation_fallback_hop
            {
                return dispatch_codex_review_fallback(CodexReviewFallbackInput {
                    key: &key,
                    route: &routes[0],
                    prepared: &prepared,
                    endpoint: &gateway_path,
                    query: query.trim_start_matches('?'),
                    headers: &request_headers,
                    body: &body,
                    review_id: &review_id,
                    review_diagnostics: None,
                    fallback_config: runtime_config.moderation_fallback.clone(),
                    usage_meta,
                    deps: &review_deps,
                })
                .await;
            }
            usage_meta.mark_session_blocked();
            let message = moderation_blocked_message(&review_id);
            return codex_surface_error_response(&gateway_path, StatusCode::FORBIDDEN, &message);
        }
        // Route-selected flow:
        //   authenticated key -> Codex route -> per-key moderation switch
        //                                 \-> global keyword/session gate
        // The switch stays on the route; the global gate keeps only keyword/session
        // snapshot state.
        let screening = {
            let key = key.clone();
            let moderation_enabled = routes[0].moderation_enabled;
            let moderation_gate = Arc::clone(&moderation_gate);
            let session_id = codex_session_id.map(str::to_owned);
            let gateway_path = gateway_path.clone();
            let codex_model = codex_model.clone();
            let request_headers = request_headers.clone();
            let body = body.clone();
            let normalized_body = prepared.request_body.clone();
            let client_ip = usage_meta.client_ip.clone();
            super::cpu::run(move || {
                let codex_session_id = session_id.as_deref();
                let ordinary = screen_key_moderation(
                    moderation_enabled,
                    &moderation_gate,
                    ModerationRequest {
                        provider: MODERATION_PROVIDER_CODEX,
                        key: &key,
                        session_id: codex_session_id,
                        endpoint: &gateway_path,
                        model: &codex_model,
                        headers: &request_headers,
                        body: &body,
                        client_ip: &client_ip,
                    },
                    || moderation_text_for_json_body(&body).unwrap_or_default(),
                );
                let dynamic = screen_key_codex_dynamic_cyber_moderation(
                    moderation_enabled,
                    &moderation_gate,
                    ModerationRequest {
                        provider: MODERATION_PROVIDER_CODEX,
                        key: &key,
                        session_id: codex_session_id,
                        endpoint: &gateway_path,
                        model: &codex_model,
                        headers: &request_headers,
                        body: &body,
                        client_ip: &client_ip,
                    },
                    || moderation_text_for_codex_dynamic_body(&normalized_body).unwrap_or_default(),
                );
                (ordinary, dynamic)
            })
            .await
        };
        let (ordinary, dynamic) = match screening {
            Ok(decisions) => decisions,
            Err(err) => {
                return codex_surface_error_response(&gateway_path, err.status, &err.message);
            },
        };
        match apply_codex_content_reviews(
            [ordinary, dynamic],
            &moderation_gate,
            &key,
            CodexContentReviewInput {
                client_body: &body,
                normalized_body: &prepared.request_body,
                source_identity: codex_review_source_identity,
                excluded_codex_account_name: None,
            },
            &review_deps,
        )
        .await
        {
            CodexContentGate::Allow {
                diagnostics: Some(diagnostics),
            } => content_review_diagnostics = Some(diagnostics),
            CodexContentGate::Allow {
                diagnostics: None,
            } => {},
            CodexContentGate::Block {
                review_id,
                diagnostics,
                source,
            } => {
                if let Some(diagnostics) = diagnostics.as_ref() {
                    tracing::info!(review_id, diagnostics = %diagnostics, "Codex content review blocked request");
                }
                if key.moderation_fallback_enabled
                    && file_owner.is_none()
                    && !automatic_fallback
                    && source.allows_fallback()
                    && !moderation_fallback_hop
                {
                    return dispatch_codex_review_fallback(CodexReviewFallbackInput {
                        key: &key,
                        route: &routes[0],
                        prepared: &prepared,
                        endpoint: &gateway_path,
                        query: query.trim_start_matches('?'),
                        headers: &request_headers,
                        body: &body,
                        review_id: &review_id,
                        review_diagnostics: diagnostics.as_ref(),
                        fallback_config: runtime_config.moderation_fallback.clone(),
                        usage_meta,
                        deps: &review_deps,
                    })
                    .await;
                }
                usage_meta.mark_session_blocked();
                let message = moderation_blocked_message(&review_id);
                return codex_surface_error_response(
                    &gateway_path,
                    StatusCode::FORBIDDEN,
                    &message,
                );
            },
            CodexContentGate::ReviewFailed {
                review_id,
                failure,
                diagnostics,
            } => {
                return reject_codex_content_review_failure(
                    control_store.as_ref(),
                    &key,
                    &prepared,
                    &gateway_path,
                    &body,
                    &mut usage_meta,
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
    if strict_session_rejection_enabled {
        if let Some((affinity_id, rejection)) = codex_affinity_id.as_ref().and_then(|id| {
            codex_session_rejection
                .lookup(id, &runtime_config.affinity)
                .map(|entry| (id, entry))
        }) {
            let message = strict_session_rejection_message(&rejection);
            tracing::warn!(
                key_id = %key.key_id,
                account = %rejection.account_name,
                error_class = %rejection.error_class.as_str(),
                session = %session_preview(&affinity_id.key),
                "codex strict session rejection returned before account selection"
            );
            if usage_meta.client_request_body_json.is_none() {
                usage_meta.client_request_body_json = Some(body.clone());
            }
            capture_error_message(&mut usage_meta, &message);
            usage_meta.capture_error_class(rejection.error_class.as_str());
            usage_meta.mark_session_blocked();
            capture_error_body(
                &mut usage_meta,
                &codex_surface_error_body(&gateway_path, StatusCode::BAD_REQUEST, &message),
            );
            record_codex_preflight_failure(CodexPreflightFailureRecord {
                control_store: control_store.as_ref(),
                key: &key,
                endpoint: &gateway_path,
                model: prepared
                    .client_visible_model
                    .clone()
                    .or_else(|| prepared.model.clone()),
                status: StatusCode::BAD_REQUEST,
                meta: &mut usage_meta,
            })
            .await;
            return codex_surface_error_response(&gateway_path, StatusCode::BAD_REQUEST, &message);
        }
    }
    let current_affinity_account = codex_affinity_id.as_ref().and_then(|affinity_id| {
        codex_session_affinity.lookup(affinity_id, &runtime_config.affinity)
    });
    let inherited_affinity_account = current_affinity_account
        .is_none()
        .then(|| {
            fork_parent_affinity_id.as_ref().and_then(|affinity_id| {
                codex_session_affinity.lookup(affinity_id, &runtime_config.affinity)
            })
        })
        .flatten();
    if let (Some(affinity_id), Some(account_name)) =
        (codex_affinity_id.as_ref(), inherited_affinity_account.as_deref())
    {
        codex_session_affinity.remember(affinity_id, account_name, &runtime_config.affinity);
    }
    let subagent_parent_account = subagent_parent_affinity_id
        .as_ref()
        .and_then(|id| codex_session_affinity.lookup(id, &runtime_config.affinity));
    let parent_affinity_hit =
        subagent_parent_account.is_some() || inherited_affinity_account.is_some();
    let preferred_account_name = subagent_parent_account
        .or(current_affinity_account)
        .or(inherited_affinity_account);
    let session_counts =
        (routes.len() > 1 && codex_affinity_id.is_some() && preferred_account_name.is_none())
            .then(|| codex_session_affinity.account_session_counts(&runtime_config.affinity));
    merge_routing_diagnostics_json(
        &mut usage_meta,
        &json!({
            "codex_session_source": prepared
                .resolved_session_source
                .map(|source| source.as_str()),
            "codex_affinity_hit": preferred_account_name.is_some(),
            "codex_parent_affinity_hit": parent_affinity_hit,
            "codex_new_session_spread": session_counts.is_some(),
        })
        .to_string(),
    );
    if let Some(diagnostics) = content_review_diagnostics {
        merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
    }
    let method = match reqwest::Method::from_bytes(prepared.method.as_str().as_bytes()) {
        Ok(method) => method,
        Err(_) => return (StatusCode::METHOD_NOT_ALLOWED, "unsupported method").into_response(),
    };
    let key_permit = match if graph_admitted.is_some() {
        // The request-wide graph permit is held across every segment and stream.
        // Native lifecycle code still owns a separate, unlimited local permit.
        request_limiter.try_acquire(format!("graph-native:{}", key.key_id), None, None)
    } else {
        try_acquire_key_permit(
            &request_limiter,
            &key,
            routes[0].request_max_concurrency,
            routes[0].request_min_start_interval_ms,
        )
    } {
        Ok(permit) => permit,
        Err(rejection) => {
            let error_message = codex_key_limit_message(&rejection);
            let response = codex_key_limit_response(&gateway_path, &error_message);
            capture_codex_route_rejection(&mut usage_meta, "key_concurrency");
            record_codex_local_rejection_usage(
                control_store.as_ref(),
                &key,
                &prepared,
                &gateway_path,
                &body,
                &mut usage_meta,
                CodexLocalRejectionKind::KeyConcurrency {
                    message: &error_message,
                },
            )
            .await;
            return response;
        },
    };
    let mut capacity_input = super::super::codex_capacity_routing::session_input(
        &key.key_id,
        &prepared,
        &request_headers,
    );
    // This typed context is created only after authenticating the configured
    // review key. Neither model names nor client headers grant this class.
    if structured_review_context.is_some() {
        if let Some(input) = capacity_input.as_mut() {
            input.class = super::super::codex_capacity::SessionClass::InternalReview;
        }
    }
    // A configured next layer takes 429/502/503 immediately. Other account
    // failures retain pool retries; local capacity/ticket misses are not starts.
    let account_attempt_limit =
        if automatic_fallback { routes.len().max(1) } else { runtime_config.account_attempt_limit };
    let retry_policy = PrimaryRetryPolicy {
        attempt_limit: account_attempt_limit,
        next_layer_available: automatic
            .as_ref()
            .is_some_and(|request| request.next_layer_available),
    };
    merge_routing_diagnostics_json(
        &mut usage_meta,
        &json!({"codex_pool_retry": {
            "next_layer_available": retry_policy.next_layer_available,
            "immediate_fallback_statuses": [429, 502, 503],
        }})
        .to_string(),
    );
    let mut key_permit = Some(key_permit);
    let mut failed_accounts = HashSet::new();
    let mut same_account_overload_retries = HashSet::new();
    let mut reasoning_recoveries = 0;
    let mut recovered_request = prepared.clone();
    let mut required_retry_route = None::<(String, String)>;
    let mut attempt_count = 0_usize;
    let local_global_admitted = AtomicBool::new(false);
    let global_admitted = automatic
        .as_ref()
        .map(|request| &request.pool.global_admitted)
        .unwrap_or(&local_global_admitted);
    let mut last_upstream_rate_limit = None::<CodexClassifiedUpstreamError>;
    let mut shortest_local_rpm_rejection = None::<RpmLimitRejection>;
    'account_loop: loop {
        let ticket_priorities = key.codex_turn_state_enabled.then(|| {
            codex_turn_state.routing_priorities(&request_headers, &runtime_config.turn_state_config)
        });
        let route_started = Instant::now();
        let selection = if let Some((account_name, rpm_identity)) = required_retry_route.as_ref() {
            select_codex_same_account_retry_with_permit(
                &request_limiter,
                &routes,
                account_name,
                rpm_identity,
            )
            .await
        } else {
            super::super::codex_capacity_routing::select_capacity_route(
                super::super::codex_capacity_routing::CapacityRoutingContext {
                    store: control_store.as_ref(),
                    limiter: &request_limiter,
                    rpm: &rpm_limiter,
                    rpm_exempt: key.codex_account_rpm_exempt,
                    sessions: &codex_session_capacity,
                    cooldowns: &codex_account_cooldowns,
                    routes: &routes,
                    failed: &failed_accounts,
                    preferred: preferred_account_name.as_deref(),
                    ticket_priorities: ticket_priorities.as_ref(),
                    session_counts: session_counts.as_ref(),
                    selection: CodexRouteSelectionContext {
                        endpoint: &gateway_path,
                        limit_ids_by_account: &limit_ids_by_account,
                        requested_model: prepared.model.as_deref(),
                    },
                    input: capacity_input.as_ref(),
                    meta: &mut usage_meta,
                },
            )
            .await
        };
        let (route, mut account_permit, selection_diagnostics) = match selection {
            Ok(value) => value,
            Err(response) => {
                if response
                    .extensions()
                    .get::<super::super::codex_capacity::CapacityRejection>()
                    .is_some()
                {
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        response.status(),
                        &mut usage_meta,
                    )
                    .await;
                    return response;
                }
                let diagnostics = response
                    .extensions()
                    .get::<CodexRouteSelectionDiagnostics>()
                    .cloned()
                    .unwrap_or_default();
                capture_codex_selection_diagnostics(&mut usage_meta, &diagnostics);
                if let Some(error) = last_upstream_rate_limit.as_ref() {
                    capture_error_message(&mut usage_meta, &error.message);
                    usage_meta.capture_error_class(error.class.as_str());
                    capture_error_body(
                        &mut usage_meta,
                        &codex_surface_error_body(&gateway_path, error.status, &error.message),
                    );
                    let response = codex_saved_upstream_failure_response(&gateway_path, error);
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        response.status(),
                        &mut usage_meta,
                    )
                    .await;
                    return response;
                }
                if response
                    .extensions()
                    .get::<super::super::codex_admission::AdmissionRejection>()
                    .is_some()
                {
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        response.status(),
                        &mut usage_meta,
                    )
                    .await;
                    return response;
                }
                if !diagnostics.reasons.is_empty() {
                    let message = diagnostics.unavailable_message();
                    merge_routing_diagnostics_json(
                        &mut usage_meta,
                        &json!({"codex_pool_rejection": diagnostics.rejection_snapshot()})
                            .to_string(),
                    );
                    record_codex_local_rejection_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        &mut usage_meta,
                        if diagnostics.model_overload_cooldown_count > 0 {
                            CodexLocalRejectionKind::RoutesOverloaded {
                                message: &message,
                            }
                        } else {
                            CodexLocalRejectionKind::RoutesCoolingDown {
                                message: &message,
                            }
                        },
                    )
                    .await;
                }
                return response;
            },
        };
        capture_codex_selection_diagnostics(&mut usage_meta, &selection_diagnostics);
        required_retry_route = None;
        usage_meta.add_routing_wait(clamp_duration_ms(route_started.elapsed()));
        attempt_count = attempt_count.saturating_add(1);
        if let Some(automatic) = &automatic {
            automatic
                .pool
                .visited
                .lock()
                .insert(route.account_name.clone());
            automatic.reserve_primary_successor();
        }
        let selected_rpm_identity = route.rpm_identity.clone();
        let selected_account_name = route.account_name.clone();
        let route = match hydrate_codex_route_for_dispatch(route, route_store.as_ref()).await {
            Ok(route) => route,
            Err(_) => {
                record_account_preflight_failure(
                    &mut usage_meta,
                    &selected_account_name,
                    "route_hydration",
                );
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &selected_rpm_identity);
                if attempt_count >= account_attempt_limit
                    || !has_unfailed_codex_route(&routes, &failed_accounts)
                {
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        StatusCode::BAD_GATEWAY,
                        &mut usage_meta,
                    )
                    .await;
                    return codex_surface_error_response(
                        &gateway_path,
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    );
                }
                continue;
            },
        };
        if file_owner
            .as_ref()
            .is_some_and(|owner| !owner.matches_route(&route))
        {
            return codex_surface_error_response(
                &gateway_path,
                StatusCode::BAD_REQUEST,
                "file upload account identity has changed",
            );
        }
        let mut effective_file_owner;
        let mut auth = match codex_refresh::ensure_context_for_route(
            &route,
            route_store.as_ref(),
            false,
        )
        .await
        {
            Ok(ctx) => {
                effective_file_owner = ctx.file_owner(&route.account_name);
                if file_owner
                    .as_ref()
                    .is_some_and(|owner| *owner != effective_file_owner)
                {
                    return codex_surface_error_response(
                        &gateway_path,
                        StatusCode::BAD_REQUEST,
                        "file upload account identity has changed",
                    );
                }
                CodexAuthSnapshot {
                    access_token: ctx.access_token,
                    account_id: ctx.account_id,
                    installation_id: route.installation_id.clone(),
                    is_fedramp_account: ctx.is_fedramp_account,
                }
            },
            Err(_) => {
                record_account_preflight_failure(
                    &mut usage_meta,
                    &route.account_name,
                    "account_auth",
                );
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                if attempt_count >= account_attempt_limit
                    || !has_unfailed_codex_route(&routes, &failed_accounts)
                {
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        StatusCode::BAD_GATEWAY,
                        &mut usage_meta,
                    )
                    .await;
                    return codex_surface_error_response(
                        &gateway_path,
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    );
                }
                continue;
            },
        };
        let account_preparation = {
            let mut prepared = recovered_request.clone();
            let mut usage_meta = usage_meta;
            let route = route.clone();
            let request_headers = request_headers.clone();
            let upstream_base = upstream_base.clone();
            let owner = key.key_id.clone();
            let capacity_input = capacity_input.clone();
            let codex_session_capacity = Arc::clone(&codex_session_capacity);
            let max_request_body_bytes = runtime_config.max_request_body_bytes;
            super::cpu::run(move || {
                let result = (|| {
                    prepared =
                        apply_gpt53_codex_spark_mapping(&prepared, route.map_gpt53_codex_to_spark)?;
                    prepared = crate::provider::codex_fast_policy::apply_route_fast_policy(
                        &prepared,
                        &route,
                        &mut usage_meta,
                    )?;
                    prepared = align_responses_store_with_upstream(&prepared, &upstream_base)?;
                    capture_codex_account_installation_id(&mut usage_meta, &route.installation_id);
                    force_account_installation_id(
                        &mut prepared,
                        &request_headers,
                        &route.installation_id,
                    )?;
                    super::super::codex_capacity_routing::project_account_identity(
                        &mut prepared,
                        &request_headers,
                        &route,
                        &owner,
                        capacity_input.as_ref(),
                        &mut usage_meta,
                        &codex_session_capacity,
                    )?;
                    align_responses_lite_prefix_ids(&mut prepared);
                    apply_route_default_environment(
                        &mut prepared,
                        &route,
                        max_request_body_bytes,
                        SystemTime::now(),
                        &mut usage_meta,
                    )?;
                    Ok::<_, llm_access_codex::error::CodexGatewayError>(())
                })();
                (prepared, usage_meta, result)
            })
            .await
        };
        let (prepared, updated_usage_meta, result) = match account_preparation {
            Ok(result) => result,
            Err(err) => {
                return codex_surface_error_response(&gateway_path, err.status, &err.message);
            },
        };
        usage_meta = updated_usage_meta;
        if let Err(err) = result {
            return record_codex_route_preflight_rejection(
                CodexRoutePreflightRejection {
                    control_store: control_store.as_ref(),
                    key: &key,
                    endpoint: &gateway_path,
                    client_body: &body,
                    prepared: &prepared,
                    status: err.status,
                    message: &err.message,
                },
                &mut usage_meta,
            )
            .await;
        }
        let upstream_url = compute_codex_upstream_url(&upstream_base, &prepared.upstream_path);
        let client = match provider_client(route.proxy.as_ref()) {
            Ok(client) => client,
            Err(_) => {
                record_account_preflight_failure(
                    &mut usage_meta,
                    &route.account_name,
                    "upstream_client",
                );
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                if attempt_count >= account_attempt_limit
                    || !has_unfailed_codex_route(&routes, &failed_accounts)
                {
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        StatusCode::BAD_GATEWAY,
                        &mut usage_meta,
                    )
                    .await;
                    return codex_surface_error_response(
                        &gateway_path,
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    );
                }
                continue;
            },
        };
        let mut response = match send_codex_attempt(CodexAttemptContext {
            turn_state: &codex_turn_state,
            global_request_limiter: &global_request_limiter,
            global_admitted,
            key: &key,
            config: &runtime_config.turn_state_config,
            client: &client,
            method: &method,
            upstream_url: &upstream_url,
            request_headers: &request_headers,
            prepared: &prepared,
            auth: &auth,
            client_version: &runtime_config.client_version,
            route: &route,
            rpm_limiter: &rpm_limiter,
            rpm_exempt: key.codex_account_rpm_exempt,
            initial_reservation: account_permit.codex_rpm.take(),
            allow_same_account_retry: !automatic_fallback
                && !has_codex_failover_candidate(&routes, &failed_accounts, &route.account_name),
            usage_meta: &mut usage_meta,
        })
        .await
        {
            Ok(response) => response,
            Err(failure) => {
                match handle_codex_attempt_failure(failure, CodexAttemptFailureContext {
                    usage_meta: &mut usage_meta,
                    shortest_local_rpm_rejection: &mut shortest_local_rpm_rejection,
                    routes: &routes,
                    failed_accounts: &mut failed_accounts,
                    route: &route,
                    attempt_count: &mut attempt_count,
                    retry_policy,
                    last_upstream_rate_limit: last_upstream_rate_limit.as_ref(),
                    gateway_path: &gateway_path,
                    decrement_attempt_on_local_skip: true,
                }) {
                    CodexAttemptFailureAction::RespondAndRecord(response) => {
                        record_codex_terminal_failure_usage(
                            control_store.as_ref(),
                            &key,
                            &prepared,
                            &gateway_path,
                            &body,
                            response.status(),
                            &mut usage_meta,
                        )
                        .await;
                        return response;
                    },
                    CodexAttemptFailureAction::RetryAccount => continue 'account_loop,
                }
            },
        };
        if !automatic_fallback
            && matches!(response.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
        {
            match codex_refresh::ensure_context_for_route(&route, route_store.as_ref(), true).await
            {
                Ok(ctx) => {
                    effective_file_owner = ctx.file_owner(&route.account_name);
                    if file_owner
                        .as_ref()
                        .is_some_and(|owner| *owner != effective_file_owner)
                    {
                        return codex_surface_error_response(
                            &gateway_path,
                            StatusCode::BAD_REQUEST,
                            "file upload account identity has changed during refresh",
                        );
                    }
                    auth = CodexAuthSnapshot {
                        access_token: ctx.access_token,
                        account_id: ctx.account_id,
                        installation_id: route.installation_id.clone(),
                        is_fedramp_account: ctx.is_fedramp_account,
                    };
                    let delay =
                        randomized_same_account_retry_delay(SameAccountRetryReason::AuthRefresh);
                    usage_meta
                        .record_same_account_retry(SameAccountRetryReason::AuthRefresh, delay);
                    tokio::time::sleep(delay).await;
                    response = match send_codex_attempt(CodexAttemptContext {
                        turn_state: &codex_turn_state,
                        global_request_limiter: &global_request_limiter,
                        global_admitted,
                        key: &key,
                        config: &runtime_config.turn_state_config,
                        client: &client,
                        method: &method,
                        upstream_url: &upstream_url,
                        request_headers: &request_headers,
                        prepared: &prepared,
                        auth: &auth,
                        client_version: &runtime_config.client_version,
                        route: &route,
                        rpm_limiter: &rpm_limiter,
                        rpm_exempt: key.codex_account_rpm_exempt,
                        initial_reservation: None,
                        allow_same_account_retry: !automatic_fallback
                            && !has_codex_failover_candidate(
                                &routes,
                                &failed_accounts,
                                &route.account_name,
                            ),
                        usage_meta: &mut usage_meta,
                    })
                    .await
                    {
                        Ok(response) => response,
                        Err(failure) => match handle_codex_attempt_failure(
                            failure,
                            CodexAttemptFailureContext {
                                usage_meta: &mut usage_meta,
                                shortest_local_rpm_rejection: &mut shortest_local_rpm_rejection,
                                routes: &routes,
                                failed_accounts: &mut failed_accounts,
                                route: &route,
                                attempt_count: &mut attempt_count,
                                retry_policy,
                                last_upstream_rate_limit: last_upstream_rate_limit.as_ref(),
                                gateway_path: &gateway_path,
                                decrement_attempt_on_local_skip: false,
                            },
                        ) {
                            CodexAttemptFailureAction::RespondAndRecord(response) => {
                                record_codex_terminal_failure_usage(
                                    control_store.as_ref(),
                                    &key,
                                    &prepared,
                                    &gateway_path,
                                    &body,
                                    response.status(),
                                    &mut usage_meta,
                                )
                                .await;
                                return response;
                            },
                            CodexAttemptFailureAction::RetryAccount => continue 'account_loop,
                        },
                    };
                },
                Err(err) => {
                    let error_message = format!("{err:#}");
                    if is_terminal_codex_auth_error(&error_message) {
                        codex_refresh::disable_route_after_confirmed_terminal_auth_failure(
                            &route,
                            route_store.as_ref(),
                            error_message,
                        )
                        .await;
                    }
                    record_account_preflight_failure(
                        &mut usage_meta,
                        &route.account_name,
                        "account_auth_refresh",
                    );
                    usage_meta.mark_failover();
                    exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                    if attempt_count >= account_attempt_limit
                        || !has_unfailed_codex_route(&routes, &failed_accounts)
                    {
                        record_codex_terminal_failure_usage(
                            control_store.as_ref(),
                            &key,
                            &prepared,
                            &gateway_path,
                            &body,
                            StatusCode::BAD_GATEWAY,
                            &mut usage_meta,
                        )
                        .await;
                        return codex_surface_error_response(
                            &gateway_path,
                            StatusCode::BAD_GATEWAY,
                            "all eligible codex accounts failed for this request",
                        );
                    }
                    continue;
                },
            }
        }
        if matches!(response.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            let status = response.status();
            let upstream_headers = response.headers().clone();
            let content_type = upstream_headers
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("application/json")
                .to_string();
            let bytes = match response.bytes().await {
                Ok(bytes) => bytes,
                Err(_) => {
                    if retry_codex_transport_failure(
                        &mut usage_meta,
                        &route,
                        &routes,
                        &mut failed_accounts,
                        attempt_count,
                        retry_policy,
                    ) {
                        continue 'account_loop;
                    }
                    record_codex_terminal_failure_usage(
                        control_store.as_ref(),
                        &key,
                        &prepared,
                        &gateway_path,
                        &body,
                        StatusCode::BAD_GATEWAY,
                        &mut usage_meta,
                    )
                    .await;
                    return codex_surface_error_response(
                        &gateway_path,
                        StatusCode::BAD_GATEWAY,
                        "codex upstream response read failed",
                    );
                },
            };
            codex_refresh::persist_terminal_request_auth_error(
                &route,
                route_store.as_ref(),
                &auth.access_token,
                status,
                &bytes,
            )
            .await;
            if attempt_count < account_attempt_limit
                && routes.iter().any(|candidate| {
                    !failed_accounts.contains(&candidate.account_name)
                        && candidate.account_name != route.account_name
                })
            {
                record_account_retry(
                    &mut usage_meta,
                    &route.account_name,
                    "upstream_auth",
                    Some(status),
                );
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                continue;
            }
            let permits = vec![
                key_permit
                    .take()
                    .expect("codex key permit should be held until response is returned"),
                account_permit,
            ];
            capture_codex_dispatch_request_json(&mut usage_meta, &body, &prepared);
            return codex_outcome_response(
                adapt_codex_upstream_response_from_parts(
                    CodexUpstreamResponseParts {
                        status,
                        upstream_headers,
                        content_type,
                        bytes,
                    },
                    CodexCompletedResponseContext {
                        prepared,
                        key,
                        route,
                        control_store,
                        codex_session_rejection: Arc::clone(&codex_session_rejection),
                        moderation_gate: Arc::clone(&moderation_gate),
                        codex_account_cooldowns: Arc::clone(&codex_account_cooldowns),
                        codex_session_affinity: Arc::clone(&codex_session_affinity),
                        affinity_config: runtime_config.affinity.clone(),
                        upstream_error_cooldown: runtime_config.upstream_error_cooldown,
                        codex_affinity_id: codex_affinity_id.clone(),
                        permits,
                        usage_meta,
                    },
                )
                .await,
            )
            .await;
        }
        if response.status().is_success() && gateway_path == "/v1/files" {
            match super::super::codex_files::record_upload(
                response,
                route_store.as_ref(),
                &key.key_id,
                &effective_file_owner,
            )
            .await
            {
                Ok(buffered) => response = buffered,
                Err(error) => {
                    return codex_surface_error_response(
                        &gateway_path,
                        error.status,
                        &error.message,
                    )
                },
            }
        }
        if response.status().is_success() {
            let allow_same_account_overload_retry =
                !automatic_fallback && !same_account_overload_retries.contains(&route.rpm_identity);
            let permits = vec![
                key_permit
                    .take()
                    .expect("codex key permit should be held until response is returned"),
                account_permit,
            ];
            match classify_codex_upstream_outcome(
                adapt_codex_upstream_response(response, CodexUpstreamResponseContext {
                    // Clone the loop-invariant state so it survives a failover
                    // `continue` (a retry arm re-enters the loop and reuses
                    // these for the next attempt).
                    prepared: prepared.clone(),
                    key: key.clone(),
                    route,
                    control_store: Arc::clone(&control_store),
                    codex_session_rejection: Arc::clone(&codex_session_rejection),
                    moderation_gate: Arc::clone(&moderation_gate),
                    codex_account_cooldowns: Arc::clone(&codex_account_cooldowns),
                    codex_session_affinity: Arc::clone(&codex_session_affinity),
                    affinity_config: runtime_config.affinity.clone(),
                    upstream_error_cooldown: runtime_config.upstream_error_cooldown,
                    codex_affinity_id: codex_affinity_id.clone(),
                    permits,
                    usage_meta,
                })
                .await,
                &routes,
                &mut failed_accounts,
                retry_policy,
                attempt_count,
                runtime_config.upstream_error_cooldown,
                allow_same_account_overload_retry,
            ) {
                CodexLoopStep::Respond(response) => return response,
                CodexLoopStep::Surface {
                    error,
                    ctx,
                } => return record_codex_stream_preflight_failure(error, *ctx).await,
                CodexLoopStep::RetryAccount {
                    usage_meta: retry_usage_meta,
                    key_permit: retry_key_permit,
                    upstream_rate_limit,
                } => {
                    if let Some(error) = upstream_rate_limit {
                        last_upstream_rate_limit = Some(error);
                    }
                    usage_meta = *retry_usage_meta;
                    key_permit = Some(retry_key_permit);
                    continue;
                },
                CodexLoopStep::RetrySameAccount {
                    usage_meta: retry_usage_meta,
                    key_permit: retry_key_permit,
                    account_name,
                    rpm_identity,
                    delay,
                } => {
                    required_retry_route = Some((account_name, rpm_identity.clone()));
                    same_account_overload_retries.insert(rpm_identity);
                    attempt_count = attempt_count.saturating_sub(1);
                    usage_meta = *retry_usage_meta;
                    key_permit = Some(retry_key_permit);
                    tokio::time::sleep(delay).await;
                    continue;
                },
            }
        }
        let mut response_prepared = prepared.clone();
        let mut status = response.status();
        let mut upstream_headers = response.headers().clone();
        let mut content_type = upstream_headers
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("application/json")
            .to_string();
        let mut bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(_) => {
                if retry_codex_transport_failure(
                    &mut usage_meta,
                    &route,
                    &routes,
                    &mut failed_accounts,
                    attempt_count,
                    retry_policy,
                ) {
                    continue 'account_loop;
                }
                record_codex_terminal_failure_usage(
                    control_store.as_ref(),
                    &key,
                    &prepared,
                    &gateway_path,
                    &body,
                    StatusCode::BAD_GATEWAY,
                    &mut usage_meta,
                )
                .await;
                return codex_surface_error_response(
                    &gateway_path,
                    StatusCode::BAD_GATEWAY,
                    "codex upstream response read failed",
                );
            },
        };
        while !automatic_fallback && reasoning_recoveries < 2 {
            if let Some(retry_prepared) =
                retry_codex_with_recovered_reasoning(&response_prepared, status, &bytes)
            {
                reasoning_recoveries += 1;
                // Retain the context correction across later account retries,
                // before applying any account-specific identity/model mapping.
                if let Some(recovered) =
                    retry_codex_with_recovered_reasoning(&recovered_request, status, &bytes)
                {
                    recovered_request = recovered;
                }
                usage_meta.record_same_account_retry(
                    SameAccountRetryReason::InvalidReasoningContext,
                    std::time::Duration::ZERO,
                );
                merge_routing_diagnostics_json(
                    &mut usage_meta,
                    &json!({"reasoning_recovery": {
                        "attempts": reasoning_recoveries,
                        "trigger_status": status.as_u16(),
                        "mode": "visible_history_replay"
                    }})
                    .to_string(),
                );
                response = match send_codex_attempt(CodexAttemptContext {
                    turn_state: &codex_turn_state,
                    global_request_limiter: &global_request_limiter,
                    global_admitted,
                    key: &key,
                    config: &runtime_config.turn_state_config,
                    client: &client,
                    method: &method,
                    upstream_url: &upstream_url,
                    request_headers: &request_headers,
                    prepared: &retry_prepared,
                    auth: &auth,
                    client_version: &runtime_config.client_version,
                    route: &route,
                    rpm_limiter: &rpm_limiter,
                    rpm_exempt: key.codex_account_rpm_exempt,
                    initial_reservation: None,
                    allow_same_account_retry: !automatic_fallback
                        && !has_codex_failover_candidate(
                            &routes,
                            &failed_accounts,
                            &route.account_name,
                        ),
                    usage_meta: &mut usage_meta,
                })
                .await
                {
                    Ok(response) => response,
                    Err(failure) => {
                        match handle_codex_attempt_failure(failure, CodexAttemptFailureContext {
                            usage_meta: &mut usage_meta,
                            shortest_local_rpm_rejection: &mut shortest_local_rpm_rejection,
                            routes: &routes,
                            failed_accounts: &mut failed_accounts,
                            route: &route,
                            attempt_count: &mut attempt_count,
                            retry_policy,
                            last_upstream_rate_limit: last_upstream_rate_limit.as_ref(),
                            gateway_path: &gateway_path,
                            decrement_attempt_on_local_skip: false,
                        }) {
                            CodexAttemptFailureAction::RespondAndRecord(response) => {
                                record_codex_terminal_failure_usage(
                                    control_store.as_ref(),
                                    &key,
                                    &retry_prepared,
                                    &gateway_path,
                                    &body,
                                    response.status(),
                                    &mut usage_meta,
                                )
                                .await;
                                return response;
                            },
                            CodexAttemptFailureAction::RetryAccount => continue 'account_loop,
                        }
                    },
                };
                if response.status().is_success() {
                    let allow_same_account_overload_retry = !automatic_fallback
                        && !same_account_overload_retries.contains(&route.rpm_identity);
                    let permits = vec![
                        key_permit
                            .take()
                            .expect("codex key permit should be held until response is returned"),
                        account_permit,
                    ];
                    match classify_codex_upstream_outcome(
                        adapt_codex_upstream_response(response, CodexUpstreamResponseContext {
                            prepared: retry_prepared.clone(),
                            key: key.clone(),
                            route,
                            control_store: Arc::clone(&control_store),
                            codex_session_rejection: Arc::clone(&codex_session_rejection),
                            moderation_gate: Arc::clone(&moderation_gate),
                            codex_account_cooldowns: Arc::clone(&codex_account_cooldowns),
                            codex_session_affinity: Arc::clone(&codex_session_affinity),
                            affinity_config: runtime_config.affinity.clone(),
                            upstream_error_cooldown: runtime_config.upstream_error_cooldown,
                            codex_affinity_id: codex_affinity_id.clone(),
                            permits,
                            usage_meta,
                        })
                        .await,
                        &routes,
                        &mut failed_accounts,
                        retry_policy,
                        attempt_count,
                        runtime_config.upstream_error_cooldown,
                        allow_same_account_overload_retry,
                    ) {
                        CodexLoopStep::Respond(response) => return response,
                        CodexLoopStep::Surface {
                            error,
                            ctx,
                        } => return record_codex_stream_preflight_failure(error, *ctx).await,
                        CodexLoopStep::RetryAccount {
                            usage_meta: retry_usage_meta,
                            key_permit: retry_key_permit,
                            upstream_rate_limit,
                        } => {
                            if let Some(error) = upstream_rate_limit {
                                last_upstream_rate_limit = Some(error);
                            }
                            usage_meta = *retry_usage_meta;
                            key_permit = Some(retry_key_permit);
                            continue 'account_loop;
                        },
                        CodexLoopStep::RetrySameAccount {
                            usage_meta: retry_usage_meta,
                            key_permit: retry_key_permit,
                            account_name,
                            rpm_identity,
                            delay,
                        } => {
                            required_retry_route = Some((account_name, rpm_identity.clone()));
                            same_account_overload_retries.insert(rpm_identity);
                            attempt_count = attempt_count.saturating_sub(1);
                            usage_meta = *retry_usage_meta;
                            key_permit = Some(retry_key_permit);
                            tokio::time::sleep(delay).await;
                            continue 'account_loop;
                        },
                    }
                }
                response_prepared = retry_prepared;
                status = response.status();
                upstream_headers = response.headers().clone();
                content_type = upstream_headers
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("application/json")
                    .to_string();
                bytes = match response.bytes().await {
                    Ok(bytes) => bytes,
                    Err(_) => {
                        if retry_codex_transport_failure(
                            &mut usage_meta,
                            &route,
                            &routes,
                            &mut failed_accounts,
                            attempt_count,
                            retry_policy,
                        ) {
                            continue 'account_loop;
                        }
                        record_codex_terminal_failure_usage(
                            control_store.as_ref(),
                            &key,
                            &prepared,
                            &gateway_path,
                            &body,
                            StatusCode::BAD_GATEWAY,
                            &mut usage_meta,
                        )
                        .await;
                        return codex_surface_error_response(
                            &gateway_path,
                            StatusCode::BAD_GATEWAY,
                            "codex upstream response read failed",
                        );
                    },
                };
            } else {
                break;
            }
        }
        let classified_error =
            classify_codex_upstream_failure(status, &upstream_headers, bytes.clone());
        if is_codex_upstream_quota(&classified_error) {
            capture_codex_route_rejection(&mut usage_meta, "upstream_quota");
        }
        let disposition = codex_error_disposition(&classified_error);
        let should_retry = record_retry_decision(
            &mut usage_meta,
            &route.account_name,
            &classified_error,
            attempt_count,
            retry_policy,
            has_codex_failover_candidate(&routes, &failed_accounts, &route.account_name),
        );
        if status == StatusCode::TOO_MANY_REQUESTS
            && !matches!(disposition, CodexErrorDisposition::ReturnToClient { .. })
        {
            last_upstream_rate_limit = Some(classified_error.clone());
        }
        log_codex_error_disposition(
            &key,
            &route.account_name,
            attempt_count,
            status,
            &classified_error,
            disposition,
        );
        match disposition {
            CodexErrorDisposition::ReturnToClient {
                strict_session_block,
            } => {
                if strict_session_block {
                    maybe_remember_codex_session_rejection(
                        codex_session_rejection.as_ref(),
                        route.codex_strict_session_rejection_enabled,
                        codex_affinity_id.as_ref(),
                        &classified_error,
                        &route.account_name,
                        &runtime_config.affinity,
                    );
                }
            },
            CodexErrorDisposition::FailoverWithCooldown {
                cooldown,
            } => {
                let cooldown = effective_codex_disposition_cooldown(
                    &classified_error,
                    cooldown,
                    runtime_config.upstream_error_cooldown,
                );
                let decision = mark_codex_disposition_cooldown(
                    &codex_account_cooldowns,
                    &route.account_name,
                    response_prepared.model.as_deref(),
                    &classified_error,
                    cooldown,
                );
                capture_codex_cooldown_event(
                    &mut usage_meta,
                    &route.account_name,
                    response_prepared.model.as_deref(),
                    &classified_error,
                    decision.cooldown,
                    decision.scope,
                );
            },
            CodexErrorDisposition::Failover => {},
        }
        if should_retry {
            record_account_retry(
                &mut usage_meta,
                &route.account_name,
                classified_error.class.as_str(),
                Some(status),
            );
            usage_meta.mark_failover();
            exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
            continue;
        }
        let permits = vec![
            key_permit
                .take()
                .expect("codex key permit should be held until response is returned"),
            account_permit,
        ];
        capture_codex_dispatch_request_json(&mut usage_meta, &body, &response_prepared);
        return codex_outcome_response(
            adapt_codex_upstream_response_from_parts(
                CodexUpstreamResponseParts {
                    status,
                    upstream_headers,
                    content_type,
                    bytes,
                },
                CodexCompletedResponseContext {
                    prepared: response_prepared,
                    key,
                    route,
                    control_store,
                    codex_session_rejection: Arc::clone(&codex_session_rejection),
                    moderation_gate: Arc::clone(&moderation_gate),
                    codex_account_cooldowns: Arc::clone(&codex_account_cooldowns),
                    codex_session_affinity: Arc::clone(&codex_session_affinity),
                    affinity_config: runtime_config.affinity.clone(),
                    upstream_error_cooldown: runtime_config.upstream_error_cooldown,
                    codex_affinity_id: codex_affinity_id.clone(),
                    permits,
                    usage_meta,
                },
            )
            .await,
        )
        .await;
    }
}

struct CodexReviewFallbackInput<'a> {
    key: &'a AuthenticatedKey,
    route: &'a ProviderCodexRoute,
    prepared: &'a PreparedGatewayRequest,
    endpoint: &'a str,
    query: &'a str,
    headers: &'a axum::http::HeaderMap,
    body: &'a Bytes,
    review_id: &'a str,
    review_diagnostics: Option<&'a serde_json::Value>,
    fallback_config: ModerationFallbackConfig,
    usage_meta: ProviderUsageMetadata,
    deps: &'a ProviderDispatchDeps,
}

pub(super) fn prepare_codex_moderation_fallback(
    prepared: &PreparedGatewayRequest,
    raw_client_body: &Bytes,
) -> Result<(Bytes, ModerationFallbackResponseAdapter), String> {
    if prepared.response_adapter != GatewayResponseAdapter::ChatCompletions {
        // `PreparedGatewayRequest` retains the exact client protocol body after
        // local content decoding. Prefer it over the wire bytes so zstd-encoded
        // Responses/Messages requests are not forwarded as compressed JSON
        // after the content-encoding header has been removed.
        return Ok((
            prepared
                .client_request_body
                .as_ref()
                .unwrap_or(raw_client_body)
                .clone(),
            ModerationFallbackResponseAdapter::Passthrough,
        ));
    }
    // Convert the original Chat request, before native Codex model defaults or
    // key policy were applied. The destination receives the key policy through
    // trusted headers and evaluates it against its own model capabilities.
    let client = serde_json::from_slice::<serde_json::Value>(
        prepared
            .client_request_body
            .as_ref()
            .unwrap_or(raw_client_body),
    )
    .map_err(|error| format!("failed to decode Chat fallback request: {error}"))?;
    let object = client
        .as_object()
        .ok_or_else(|| "Chat fallback request is not a JSON object".to_string())?;
    let (adapted, tool_name_restore_map) =
        llm_access_codex::request::adapt_openai_chat_completions_request(object)
            .map_err(|error| format!("failed to adapt Chat fallback request: {}", error.message))?;
    let body = serde_json::to_vec(&adapted)
        .map(Bytes::from)
        .map_err(|error| format!("failed to encode normalized fallback request: {error}"))?;
    Ok((body, ModerationFallbackResponseAdapter::ResponsesToChat {
        tool_name_restore_map,
    }))
}

async fn dispatch_codex_review_fallback(input: CodexReviewFallbackInput<'_>) -> Response {
    let CodexReviewFallbackInput {
        key,
        route,
        prepared,
        endpoint,
        query,
        headers,
        body,
        review_id,
        review_diagnostics,
        fallback_config,
        mut usage_meta,
        deps,
    } = input;
    let (fallback_body, response_adapter) = match prepare_codex_moderation_fallback(prepared, body)
    {
        Ok(prepared) => prepared,
        Err(error) => {
            let message = format!("failed to prepare moderation fallback request: {error}");
            capture_client_request_body_json(&mut usage_meta, body);
            capture_error_message(&mut usage_meta, &message);
            usage_meta.capture_error_class("moderation_fallback_request_adaptation");
            record_codex_preflight_failure(CodexPreflightFailureRecord {
                control_store: deps.control_store.as_ref(),
                key,
                endpoint,
                model: prepared
                    .client_visible_model
                    .clone()
                    .or_else(|| prepared.model.clone()),
                status: StatusCode::INTERNAL_SERVER_ERROR,
                meta: &mut usage_meta,
            })
            .await;
            return codex_surface_error_response(
                endpoint,
                StatusCode::INTERNAL_SERVER_ERROR,
                &message,
            );
        },
    };
    let permit = match try_acquire_key_permit(
        &deps.request_limiter,
        key,
        route.request_max_concurrency,
        route.request_min_start_interval_ms,
    ) {
        Ok(permit) => permit,
        Err(rejection) => {
            let message = codex_key_limit_message(&rejection);
            let response = codex_key_limit_response(endpoint, &message);
            capture_codex_route_rejection(&mut usage_meta, "key_concurrency");
            record_codex_local_rejection_usage(
                deps.control_store.as_ref(),
                key,
                prepared,
                endpoint,
                body,
                &mut usage_meta,
                CodexLocalRejectionKind::KeyConcurrency {
                    message: &message,
                },
            )
            .await;
            return response;
        },
    };
    dispatch_moderation_fallback(ModerationFallbackInput {
        key: key.clone(),
        provider_type: llm_access_core::provider::ProviderType::Codex,
        endpoint: endpoint.to_string(),
        query: (!query.is_empty()).then(|| query.to_string()),
        original_model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        request_headers: headers.clone(),
        client_body: body.clone(),
        body: fallback_body,
        response_adapter,
        config: fallback_config,
        capture_success_details: true,
        permit: Arc::new(permit),
        usage_meta,
        control_store: Arc::clone(&deps.control_store),
        review_id: review_id.to_string(),
        review_diagnostics: review_diagnostics.map(ToString::to_string),
    })
    .await
}

/// One account attempt owns exactly one initial RPM reservation plus any
/// codex-rs-compatible 503 retries. Keeping request construction and
/// reservation in one helper prevents the normal, auth-refresh, and encrypted
/// reasoning retry paths from drifting apart.
struct CodexAttemptContext<'a> {
    global_request_limiter: &'a crate::global_request_limiter::GlobalRequestLimiter,
    global_admitted: &'a AtomicBool,
    turn_state: &'a std::sync::Arc<super::super::codex_turn_state::TurnStateRuntime>,
    key: &'a AuthenticatedKey,
    config: &'a llm_access_core::store::AdminRuntimeConfig,
    client: &'a reqwest::Client,
    method: &'a reqwest::Method,
    upstream_url: &'a str,
    request_headers: &'a axum::http::HeaderMap,
    prepared: &'a llm_access_codex::types::PreparedGatewayRequest,
    auth: &'a CodexAuthSnapshot,
    client_version: &'a str,
    route: &'a ProviderCodexRoute,
    rpm_limiter: &'a RpmLimiter,
    rpm_exempt: bool,
    initial_reservation: Option<super::super::RpmReservation>,
    allow_same_account_retry: bool,
    usage_meta: &'a mut ProviderUsageMetadata,
}

async fn send_codex_attempt(
    context: CodexAttemptContext<'_>,
) -> Result<reqwest::Response, CodexRequestSendError> {
    let CodexAttemptContext {
        turn_state,
        global_request_limiter,
        global_admitted,
        key,
        config,
        client,
        method,
        upstream_url,
        request_headers,
        prepared,
        auth,
        client_version,
        route,
        rpm_limiter,
        rpm_exempt,
        initial_reservation,
        allow_same_account_retry,
        usage_meta,
    } = context;
    usage_meta.codex_turn_state_feedback = None;
    usage_meta.codex_turn_state_metrics = None;
    let injection =
        turn_state
            .select(key, route, auth, prepared, request_headers, config)
            .map_err(|reason| {
                merge_routing_diagnostics_json(usage_meta, &serde_json::json!({"codex_turn_state": {
                "enabled": key.codex_turn_state_enabled, "injected": false, "outcome": reason,
                "account_name": route.account_name,
            }}).to_string());
                super::super::codex_turn_state::capture_request_classification(
                    usage_meta,
                    prepared,
                    request_headers,
                );
                if reason == "state_unavailable" {
                    CodexRequestSendError::TurnStateUnavailable
                } else {
                    CodexRequestSendError::Preparation(
                        llm_access_codex::error::CodexGatewayError::new(
                            StatusCode::SERVICE_UNAVAILABLE,
                            reason,
                        ),
                    )
                }
            })?;
    if injection.requires_model_fallback() {
        injection.capture(turn_state, usage_meta);
        return Err(CodexRequestSendError::TurnStateUnavailable);
    }
    let selected_client = injection
        .egress
        .as_ref()
        .map(|proxy| provider_client(proxy.as_ref()))
        .transpose()
        .map_err(|_| CodexRequestSendError::Transport)?;
    let client = selected_client.as_ref().unwrap_or(client);
    let mut injected_prepared = prepared.clone();
    if injection.value().is_some()
        && !prepared.request_body.is_empty()
        && prepared
            .content_type
            .to_ascii_lowercase()
            .starts_with("application/json")
    {
        let mut body: serde_json::Value = serde_json::from_slice(&prepared.request_body)
            .map_err(|_| CodexRequestSendError::Transport)?;
        injection.apply_body(&mut body, false);
        injected_prepared.request_body = Bytes::from(body.to_string());
    }
    let prepared = &injected_prepared;
    let compression_request = prepared.clone();
    let wire_body = super::cpu::run(move || prepare_codex_http_request_body(&compression_request))
        .await
        .and_then(std::convert::identity)
        .map_err(CodexRequestSendError::Preparation)?;
    let rpm_scope = format!("codex:{}", route.rpm_identity);
    let reservation = if initial_reservation.is_some() {
        initial_reservation
    } else {
        super::super::codex_capacity_routing::reserve_account_rpm(
            rpm_limiter,
            &rpm_scope,
            route.account_request_rpm_limit,
            rpm_exempt,
            Instant::now(),
        )
        .map_err(CodexRequestSendError::Rpm)?
    };
    // Charge primary admission only when a prepared request has a ticket and
    // an account RPM reservation. Local misses and the managed chain are free
    // of this Codex-side admission; actual Codex starts remain accounted for.
    if prepared.method == Method::POST && !global_admitted.load(Ordering::Acquire) {
        global_request_limiter
            .admit()
            .await
            .map_err(CodexRequestSendError::GlobalAdmission)?;
        global_admitted.store(true, Ordering::Release);
    }
    super::super::codex_capacity_routing::capture_account_capacity(
        usage_meta,
        route,
        rpm_limiter,
        rpm_exempt,
    );
    // Earlier failures remain in the timeline. Terminal fields describe only
    // the attempt that ultimately completes or fails.
    usage_meta.error_message = None;
    usage_meta.error_class = None;
    usage_meta.error_body = None;
    let request = injection.apply_http(add_codex_upstream_headers(
        client.request(method.clone(), upstream_url),
        request_headers,
        prepared,
        &wire_body,
        auth,
        client_version,
    ));
    let retry_request = || {
        injection.apply_http(add_codex_upstream_headers(
            client.request(method.clone(), upstream_url),
            request_headers,
            prepared,
            &wire_body,
            auth,
            client_version,
        ))
    };
    injection.capture(turn_state, usage_meta);
    let response = send_codex_request_with_http_retries(
        client,
        request,
        retry_request,
        reservation,
        CodexHttpRetryContext {
            meta: usage_meta,
            rpm_limiter,
            rpm_scope: &rpm_scope,
            rpm_limit: route.account_request_rpm_limit,
            rpm_exempt,
            allow_same_account_retry,
        },
    )
    .await
    .inspect_err(|error| {
        if matches!(error, CodexRequestSendError::Transport) {
            if let Some(metrics) = &usage_meta.codex_turn_state_metrics {
                metrics.failure();
            }
        }
    })?;
    usage_meta.mark_upstream_headers();
    turn_state.observe(&injection, response.headers(), response.status().as_u16(), usage_meta);
    Ok(response)
}

enum CodexAttemptFailureAction {
    RetryAccount,
    RespondAndRecord(Response),
}

async fn record_codex_terminal_failure_usage(
    control_store: &dyn ControlStore,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    endpoint: &str,
    body: &Bytes,
    status: StatusCode,
    meta: &mut ProviderUsageMetadata,
) {
    capture_codex_dispatch_request_json(meta, body, prepared);
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint,
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        status,
        meta,
    })
    .await;
}

struct CodexRoutePreflightRejection<'a> {
    control_store: &'a dyn ControlStore,
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    client_body: &'a Bytes,
    prepared: &'a llm_access_codex::types::PreparedGatewayRequest,
    status: StatusCode,
    message: &'a str,
}

async fn record_codex_route_preflight_rejection(
    rejection: CodexRoutePreflightRejection<'_>,
    meta: &mut ProviderUsageMetadata,
) -> Response {
    let CodexRoutePreflightRejection {
        control_store,
        key,
        endpoint,
        client_body,
        prepared,
        status,
        message,
    } = rejection;
    tracing::error!(
        key_id = %key.key_id,
        endpoint,
        %status,
        error_message = message,
        "codex request rejected after route-specific normalization"
    );
    capture_client_request_body_json(meta, client_body);
    capture_error_message(meta, message);
    meta.capture_error_class(if status.is_client_error() {
        "invalid_request"
    } else {
        "gateway_preflight"
    });
    capture_error_body(meta, &codex_surface_error_body(endpoint, status, message));
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint,
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        status,
        meta,
    })
    .await;
    codex_surface_error_response(endpoint, status, message)
}

/// Convert a local send failure into the one action the account loop needs.
/// This keeps RPM diagnostics, account exclusion, and terminal responses
/// identical for initial sends and same-account retries.
struct CodexAttemptFailureContext<'a> {
    usage_meta: &'a mut ProviderUsageMetadata,
    shortest_local_rpm_rejection: &'a mut Option<RpmLimitRejection>,
    routes: &'a [ProviderCodexRoute],
    failed_accounts: &'a mut HashSet<String>,
    route: &'a ProviderCodexRoute,
    attempt_count: &'a mut usize,
    retry_policy: PrimaryRetryPolicy,
    last_upstream_rate_limit: Option<&'a CodexClassifiedUpstreamError>,
    gateway_path: &'a str,
    decrement_attempt_on_local_skip: bool,
}

fn handle_codex_attempt_failure(
    failure: CodexRequestSendError,
    context: CodexAttemptFailureContext<'_>,
) -> CodexAttemptFailureAction {
    let CodexAttemptFailureContext {
        usage_meta,
        shortest_local_rpm_rejection,
        routes,
        failed_accounts,
        route,
        attempt_count,
        retry_policy,
        last_upstream_rate_limit,
        gateway_path,
        decrement_attempt_on_local_skip,
    } = context;
    match failure {
        CodexRequestSendError::GlobalAdmission(rejection) => {
            let event = rejection.websocket_event();
            capture_error_message(
                usage_meta,
                event["error"]["message"]
                    .as_str()
                    .unwrap_or("Codex admission failed"),
            );
            usage_meta.capture_error_class("global_request_limit");
            CodexAttemptFailureAction::RespondAndRecord(rejection.into_response())
        },
        CodexRequestSendError::TurnStateUnavailable => {
            // A missing local ticket is an account-selection miss, not an
            // upstream attempt. Exhaust the eligible Codex pool before the
            // outer owner starts the independent model chain.
            failed_accounts.insert(route.account_name.clone());
            if decrement_attempt_on_local_skip {
                *attempt_count = attempt_count.saturating_sub(1);
            }
            super::super::usage_meta::append_routing_diagnostic_event(
                usage_meta,
                "codex_session_events",
                json!({"decision":"skip", "account":route.account_name,
                    "reason":"turn_state_unavailable", "phase":"route_preflight",
                    "upstream_attempted":false}),
            );
            if has_unfailed_codex_route(routes, failed_accounts) {
                usage_meta.mark_failover();
                return CodexAttemptFailureAction::RetryAccount;
            }
            capture_error_message(usage_meta, "No usable account turn-state ticket");
            usage_meta.capture_error_class("turn_state_unavailable");
            CodexAttemptFailureAction::RespondAndRecord(codex_surface_error_response(
                gateway_path,
                StatusCode::SERVICE_UNAVAILABLE,
                "No usable account turn-state ticket",
            ))
        },
        CodexRequestSendError::Preparation(error) => {
            capture_error_message(usage_meta, &error.message);
            usage_meta.capture_error_class("gateway_preflight");
            capture_error_body(
                usage_meta,
                &codex_surface_error_body(gateway_path, error.status, &error.message),
            );
            CodexAttemptFailureAction::RespondAndRecord(codex_surface_error_response(
                gateway_path,
                error.status,
                &error.message,
            ))
        },
        CodexRequestSendError::Rpm(rejection) => {
            capture_codex_local_rpm_rejection(usage_meta, rejection);
            record_account_retry(
                usage_meta,
                &route.account_name,
                "account_rpm_limit",
                Some(StatusCode::TOO_MANY_REQUESTS),
            );
            *shortest_local_rpm_rejection =
                Some(shorter_rpm_rejection(shortest_local_rpm_rejection.take(), rejection));
            usage_meta.mark_failover();
            exclude_codex_rpm_identity(routes, failed_accounts, &route.rpm_identity);
            if decrement_attempt_on_local_skip {
                *attempt_count = attempt_count.saturating_sub(1);
            }
            if *attempt_count >= retry_policy.attempt_limit
                || !has_unfailed_codex_route(routes, failed_accounts)
            {
                let response = last_upstream_rate_limit.map_or_else(
                    || {
                        codex_rpm_limit_response(
                            gateway_path,
                            shortest_local_rpm_rejection.unwrap_or(rejection),
                        )
                    },
                    |error| codex_saved_upstream_failure_response(gateway_path, error),
                );
                if let Some(error) = last_upstream_rate_limit {
                    capture_error_message(usage_meta, &error.message);
                    usage_meta.capture_error_class(error.class.as_str());
                    capture_error_body(
                        usage_meta,
                        &codex_surface_error_body(gateway_path, error.status, &error.message),
                    );
                } else {
                    let message = "Codex request was blocked by the local account RPM limiter \
                                   after an upstream retry";
                    capture_error_message(usage_meta, message);
                    usage_meta.capture_error_class("account_rpm_limit");
                    capture_error_body(
                        usage_meta,
                        &codex_surface_error_body(
                            gateway_path,
                            StatusCode::TOO_MANY_REQUESTS,
                            message,
                        ),
                    );
                }
                return CodexAttemptFailureAction::RespondAndRecord(response);
            }
            CodexAttemptFailureAction::RetryAccount
        },
        CodexRequestSendError::Transport => {
            if retry_codex_transport_failure(
                usage_meta,
                route,
                routes,
                failed_accounts,
                *attempt_count,
                retry_policy,
            ) {
                CodexAttemptFailureAction::RetryAccount
            } else {
                CodexAttemptFailureAction::RespondAndRecord(codex_surface_error_response(
                    gateway_path,
                    StatusCode::BAD_GATEWAY,
                    "codex upstream transport failed",
                ))
            }
        },
    }
}

/// Response adaptation is a pre-commit boundary: before the first downstream
/// byte, a recoverable stream failure can still return its owned context to the
/// account loop for failover. After the first byte, `stream` must surface the
/// failure on the same response.
pub(super) enum CodexUpstreamOutcome {
    Responded(Response),
    Failover { error: CodexClassifiedUpstreamError, ctx: Box<CodexStreamContext> },
}

pub(super) struct CodexPreflightEvent {
    pub(super) event: SseEvent,
    pub(super) chunks: Vec<Bytes>,
}

/// What the dispatch loop should do with an adapted upstream outcome.
enum CodexLoopStep {
    Respond(Response),
    Surface {
        error: CodexClassifiedUpstreamError,
        ctx: Box<CodexStreamContext>,
    },
    RetryAccount {
        usage_meta: Box<ProviderUsageMetadata>,
        key_permit: LimitPermit,
        upstream_rate_limit: Option<CodexClassifiedUpstreamError>,
    },
    RetrySameAccount {
        usage_meta: Box<ProviderUsageMetadata>,
        key_permit: LimitPermit,
        account_name: String,
        rpm_identity: String,
        delay: Duration,
    },
}

/// Applies the same disposition-driven cooldown + failover policy used by the
/// non-2xx path to an in-stream failure surfaced via [`CodexUpstreamOutcome`].
/// Returns a retry step (caller restores `usage_meta`/`key_permit` and
/// continues the loop) when the same or another account can be tried,
/// otherwise the response to return.
fn classify_codex_upstream_outcome(
    outcome: CodexUpstreamOutcome,
    routes: &[ProviderCodexRoute],
    failed_accounts: &mut HashSet<String>,
    retry_policy: PrimaryRetryPolicy,
    attempt_count: usize,
    configured_upstream_error_cooldown: Duration,
    allow_same_account_overload_retry: bool,
) -> CodexLoopStep {
    let (error, mut ctx) = match outcome {
        CodexUpstreamOutcome::Responded(response) => return CodexLoopStep::Respond(response),
        CodexUpstreamOutcome::Failover {
            error,
            ctx,
        } => (error, ctx),
    };
    // Finalize the failed ticket before a retry replaces the attempt metadata.
    if let Some(metrics) = &ctx.usage_meta.codex_turn_state_metrics {
        metrics.failure();
    }
    if is_codex_upstream_quota(&error) {
        capture_codex_route_rejection(&mut ctx.usage_meta, "upstream_quota");
    }
    let disposition = codex_error_disposition(&error);
    let account_name = ctx.route.account_name.clone();
    if error.class == CodexUpstreamErrorClass::ServerOverloaded
        && allow_same_account_overload_retry
        && !has_codex_failover_candidate(routes, failed_accounts, &account_name)
    {
        super::super::codex_observability::event(
            &mut ctx.usage_meta,
            serde_json::json!({"decision":"retry_same_account","account":account_name,
            "reason":"single_account_overload","status":error.status.as_u16(),"error_class":error.class.as_str(),"attempt":attempt_count,"attempt_limit":retry_policy.attempt_limit}),
        );
        let rpm_identity = ctx.route.rpm_identity.clone();
        let CodexStreamContext {
            permits,
            mut usage_meta,
            ..
        } = *ctx;
        let delay = record_codex_overload_retry(&mut usage_meta, 1, "codex_sse_precommit");
        let mut permits = permits.into_iter();
        let key_permit = permits
            .next()
            .expect("codex key permit should be first in the stream context permits");
        return CodexLoopStep::RetrySameAccount {
            usage_meta: Box::new(usage_meta),
            key_permit,
            account_name,
            rpm_identity,
            delay,
        };
    }
    let should_retry = record_retry_decision(
        &mut ctx.usage_meta,
        &account_name,
        &error,
        attempt_count,
        retry_policy,
        has_codex_failover_candidate(routes, failed_accounts, &account_name),
    );
    match disposition {
        CodexErrorDisposition::ReturnToClient {
            strict_session_block,
        } => {
            if strict_session_block {
                maybe_remember_codex_session_rejection(
                    ctx.codex_session_rejection.as_ref(),
                    ctx.route.codex_strict_session_rejection_enabled,
                    ctx.codex_affinity_id.as_ref(),
                    &error,
                    &account_name,
                    &ctx.affinity_config,
                );
            }
        },
        CodexErrorDisposition::FailoverWithCooldown {
            cooldown,
        } => {
            let cooldown = effective_codex_disposition_cooldown(
                &error,
                cooldown,
                configured_upstream_error_cooldown,
            );
            let decision = mark_codex_disposition_cooldown(
                ctx.codex_account_cooldowns.as_ref(),
                &account_name,
                ctx.prepared.model.as_deref(),
                &error,
                cooldown,
            );
            capture_codex_cooldown_event(
                &mut ctx.usage_meta,
                &account_name,
                ctx.prepared.model.as_deref(),
                &error,
                decision.cooldown,
                decision.scope,
            );
        },
        CodexErrorDisposition::Failover => {},
    }
    if should_retry {
        exclude_codex_rpm_identity(routes, failed_accounts, &ctx.route.rpm_identity);
        let upstream_rate_limit =
            (error.status == StatusCode::TOO_MANY_REQUESTS).then(|| error.clone());
        let CodexStreamContext {
            permits,
            mut usage_meta,
            ..
        } = *ctx;
        record_account_retry(
            &mut usage_meta,
            &account_name,
            error.class.as_str(),
            Some(error.status),
        );
        usage_meta.mark_failover();
        let mut permits = permits.into_iter();
        let key_permit = permits
            .next()
            .expect("codex key permit should be first in the stream context permits");
        // The account permit (next item) is dropped here, releasing the slot
        // before the loop selects another account.
        return CodexLoopStep::RetryAccount {
            usage_meta: Box::new(usage_meta),
            key_permit,
            upstream_rate_limit,
        };
    }
    CodexLoopStep::Surface {
        error,
        ctx,
    }
}

async fn reject_codex_request_body_too_large(
    control_store: &dyn ControlStore,
    key: &AuthenticatedKey,
    gateway_path: &str,
    usage_meta: &mut ProviderUsageMetadata,
) -> Response {
    let message = "request body is too large";
    capture_error_message(usage_meta, message);
    usage_meta.capture_error_class("invalid_request");
    capture_error_body(
        usage_meta,
        &codex_surface_error_body(gateway_path, StatusCode::BAD_REQUEST, message),
    );
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint: gateway_path,
        model: None,
        status: StatusCode::BAD_REQUEST,
        meta: usage_meta,
    })
    .await;
    codex_surface_error_response(gateway_path, StatusCode::BAD_REQUEST, message)
}

/// Collapses an outcome to a client `Response` for terminal paths that cannot
/// fail over (the loop already exhausted accounts, or is surfacing a non-2xx
/// error). A `Failover` here is treated as a surface.
async fn codex_outcome_response(outcome: CodexUpstreamOutcome) -> Response {
    match outcome {
        CodexUpstreamOutcome::Responded(response) => response,
        CodexUpstreamOutcome::Failover {
            error,
            ctx,
        } => record_codex_stream_preflight_failure(error, *ctx).await,
    }
}

fn log_codex_error_disposition(
    key: &AuthenticatedKey,
    account_name: &str,
    attempt: usize,
    status: StatusCode,
    error: &CodexClassifiedUpstreamError,
    disposition: CodexErrorDisposition,
) {
    tracing::warn!(
        key_id = %key.key_id,
        account = %account_name,
        attempt,
        status = %status.as_u16(),
        error_class = %error.class.as_str(),
        disposition = %disposition.as_str(),
        limit_id = ?error.limit_id,
        limit_name = ?error.limit_name,
        primary_reset_at = ?error.primary_reset_at,
        secondary_reset_at = ?error.secondary_reset_at,
        error_message = %error.message,
        "codex upstream error classified"
    );
}

fn record_retry_decision(
    meta: &mut ProviderUsageMetadata,
    account: &str,
    error: &CodexClassifiedUpstreamError,
    attempt: usize,
    policy: PrimaryRetryPolicy,
    candidate: bool,
) -> bool {
    let limit = policy.attempt_limit;
    let reason =
        if matches!(codex_error_disposition(error), CodexErrorDisposition::ReturnToClient { .. }) {
            "non_retryable"
        } else if policy.advances_layer(error.status) {
            "next_layer"
        } else if attempt >= limit {
            "attempt_limit"
        } else if !candidate {
            "candidate_exhausted"
        } else {
            "retryable"
        };
    super::super::codex_observability::event(
        meta,
        serde_json::json!({"decision":if reason == "next_layer" {"fallback_layer"} else if reason == "retryable" {"retry_account"} else {"retry_stopped"},
        "account":account, "status":error.status.as_u16(),"error_class":error.class.as_str(),"reason":reason,
        "attempt":attempt,"attempt_limit":limit,"has_alternative":candidate,"downstream_committed":false}),
    );
    reason == "retryable"
}

fn record_account_retry(
    meta: &mut ProviderUsageMetadata,
    account: &str,
    reason: &str,
    status: Option<StatusCode>,
) {
    super::super::usage_meta::append_routing_diagnostic_event(
        meta,
        "codex_session_events",
        serde_json::json!({
            "decision":"retry_account", "account":account, "reason":reason,
            "status":status.map(|status| status.as_u16()), "phase":"upstream_precommit",
        }),
    );
}

/// No bytes have reached the client at these failure boundaries. Release the
/// current account through the outer loop, retaining the original request for
/// the next account's identity projection. Exhaustion still produces Usage.
fn retry_codex_transport_failure(
    meta: &mut ProviderUsageMetadata,
    route: &ProviderCodexRoute,
    routes: &[ProviderCodexRoute],
    failed: &mut HashSet<String>,
    attempt: usize,
    policy: PrimaryRetryPolicy,
) -> bool {
    meta.capture_error_class("upstream_transport");
    capture_error_message(meta, "codex upstream transport failed before downstream response");
    let candidate = has_codex_failover_candidate(routes, failed, &route.account_name);
    let limit = policy.attempt_limit;
    let next_layer = policy.advances_layer(StatusCode::BAD_GATEWAY);
    let retry = !next_layer && attempt < limit && candidate;
    super::super::codex_observability::event(
        meta,
        serde_json::json!({"decision":if next_layer {"fallback_layer"} else if retry {"retry_account"} else {"retry_stopped"},
        "account":route.account_name,"status":502,"error_class":"upstream_transport",
        "reason":if next_layer {"next_layer"} else if attempt >= limit {"attempt_limit"} else if !candidate {"candidate_exhausted"} else {"retryable"},
        "attempt":attempt,"attempt_limit":limit,"has_alternative":candidate,"downstream_committed":false}),
    );
    if retry {
        record_account_retry(
            meta,
            &route.account_name,
            "upstream_transport",
            Some(StatusCode::BAD_GATEWAY),
        );
        meta.mark_failover();
    }
    exclude_codex_rpm_identity(routes, failed, &route.rpm_identity);
    retry
}

fn record_account_preflight_failure(meta: &mut ProviderUsageMetadata, account: &str, reason: &str) {
    meta.capture_error_class(reason);
    capture_error_message(meta, "Codex account could not be prepared for dispatch");
    super::super::usage_meta::append_routing_diagnostic_event(
        meta,
        "codex_session_events",
        serde_json::json!({"decision":"skip", "account":account, "reason":reason, "phase":"route_preflight"}),
    );
}

#[cfg(test)]
mod moderation_fallback_tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn passthrough_fallback_uses_the_locally_decoded_client_body() {
        let decoded = Bytes::from_static(br#"{"model":"gpt-5.5","stream":true}"#);
        let prepared = PreparedGatewayRequest {
            original_path: "/v1/responses".to_string(),
            upstream_path: "/backend-api/codex/responses".to_string(),
            method: Method::POST,
            client_request_body: Some(decoded.clone()),
            request_body: decoded.clone(),
            model: Some("gpt-5.5".to_string()),
            client_visible_model: None,
            wants_stream: true,
            force_upstream_stream: false,
            content_type: "application/json".to_string(),
            response_adapter: GatewayResponseAdapter::Responses,
            use_responses_lite: false,
            thread_anchor: None,
            resolved_session_id: None,
            resolved_session_source: None,
            upstream_session_id: None,
            upstream_identity_headers: None,
            strip_account_bound_turn_state: false,
            account_identity_restore_map: Default::default(),
            forked_from_thread_id: None,
            affinity_thread_id: None,
            affinity_parent_thread_id: None,
            tool_name_restore_map: BTreeMap::new(),
            billable_multiplier: 1,
            last_message_content: None,
            guardian_role: None,
        };

        let (fallback_body, response_adapter) =
            prepare_codex_moderation_fallback(&prepared, &Bytes::from_static(b"compressed-wire"))
                .expect("prepare fallback");

        assert_eq!(fallback_body, decoded);
        assert!(matches!(response_adapter, ModerationFallbackResponseAdapter::Passthrough));
    }
}

#[cfg(test)]
mod quota_cooldown_tests {
    use axum::{
        body::Bytes,
        http::{HeaderMap, HeaderValue, StatusCode},
    };

    use super::*;
    use crate::provider::{codex_upstream_error::CodexUpstreamErrorClass, util::now_millis};

    const FALLBACK: Duration = Duration::from_secs(300);

    fn classified_quota(
        primary_used_percent: Option<&str>,
        primary_reset_after: u64,
        secondary_used_percent: Option<&str>,
        secondary_reset_after: u64,
    ) -> CodexClassifiedUpstreamError {
        let now = now_millis().max(0) as u64 / 1_000;
        let mut headers = HeaderMap::new();
        headers.insert("x-codex-active-limit", HeaderValue::from_static("codex_weekly"));
        if let Some(used_percent) = primary_used_percent {
            headers.insert(
                "x-codex-weekly-primary-used-percent",
                HeaderValue::from_str(used_percent).expect("primary used percent"),
            );
        }
        headers.insert(
            "x-codex-weekly-primary-reset-at",
            HeaderValue::from_str(&(now + primary_reset_after).to_string()).expect("primary reset"),
        );
        if let Some(used_percent) = secondary_used_percent {
            headers.insert(
                "x-codex-weekly-secondary-used-percent",
                HeaderValue::from_str(used_percent).expect("secondary used percent"),
            );
        }
        headers.insert(
            "x-codex-weekly-secondary-reset-at",
            HeaderValue::from_str(&(now + secondary_reset_after).to_string())
                .expect("secondary reset"),
        );
        classify_codex_upstream_failure(
            StatusCode::TOO_MANY_REQUESTS,
            &headers,
            Bytes::from_static(
                br#"{"error":{"type":"usage_limit_reached","message":"Usage limit reached."}}"#,
            ),
        )
    }

    fn assert_near_seconds(actual: Duration, expected: u64) {
        assert!(
            (expected.saturating_sub(1)..=expected).contains(&actual.as_secs()),
            "expected about {expected}s, got {actual:?}"
        );
    }

    #[test]
    fn codex_quota_cooldown_uses_exhausted_secondary_reset_not_earlier_primary() {
        let error = classified_quota(Some("50"), 60, Some("100"), 360);

        assert_near_seconds(codex_quota_cooldown(&error, FALLBACK), 360);
    }

    #[test]
    fn codex_quota_cooldown_uses_latest_reset_when_both_windows_are_exhausted() {
        let error = classified_quota(Some("100"), 60, Some("100"), 360);

        assert_near_seconds(codex_quota_cooldown(&error, FALLBACK), 360);
    }

    #[test]
    fn codex_quota_cooldown_ignores_later_non_exhausted_secondary_reset() {
        let error = classified_quota(Some("100"), 60, Some("20"), 360);

        assert_near_seconds(codex_quota_cooldown(&error, FALLBACK), 60);
    }

    #[test]
    fn codex_quota_cooldown_uses_fallback_when_window_exhaustion_is_unknown() {
        let error = classified_quota(None, 60, None, 360);

        assert_eq!(codex_quota_cooldown(&error, FALLBACK), FALLBACK);
    }

    #[test]
    fn configured_cooldown_overrides_server_overload_default() {
        let error = CodexClassifiedUpstreamError {
            class: CodexUpstreamErrorClass::ServerOverloaded,
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "server overloaded".to_string(),
            body: Bytes::new(),
            machine_code: Some("server_is_overloaded".to_string()),
            limit_id: None,
            limit_name: None,
            limit_window_minutes: None,
            primary_used_percent: None,
            primary_reset_at: None,
            secondary_used_percent: None,
            secondary_reset_at: None,
            retry_after: None,
        };
        let configured = Duration::from_secs(17);

        assert_eq!(
            effective_codex_disposition_cooldown(&error, Duration::from_secs(60), configured),
            configured
        );
    }

    #[test]
    fn configured_cooldown_does_not_replace_quota_disposition() {
        let error = classified_quota(Some("100"), 360, None, 60);
        let configured = Duration::from_secs(17);

        assert_eq!(effective_codex_disposition_cooldown(&error, FALLBACK, configured), FALLBACK);
    }
}
