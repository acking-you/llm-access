//! Codex proxy dispatch, upstream-response adaptation, and stream relay.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use async_stream::stream;
use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, Method, Request, StatusCode},
    response::{IntoResponse, Response},
};
use eventsource_stream::{Event as SseEvent, Eventsource};
use futures_util::{StreamExt, TryStreamExt};
use llm_access_codex::{
    anthropic_messages::{
        convert_json_response_to_anthropic_message, convert_response_event_to_anthropic_sse_chunks,
        AnthropicStreamMetadata,
    },
    request::{
        align_responses_lite_prefix_ids, align_responses_store_with_upstream,
        apply_codex_fast_policy, apply_cpa_request_identity, apply_gpt53_codex_spark_mapping,
        extract_last_message_content as extract_codex_last_message_content,
        force_account_installation_id, is_codex_usage_pre_subtraction_candidate,
        prepare_gateway_request_from_bytes_with_policy, CodexRequestPolicy,
    },
    response::{
        adapt_completed_response_json, apply_upstream_response_headers,
        convert_json_response_to_chat_completion, convert_response_event_to_chat_chunk,
        encode_json_sse_chunk, encode_sse_event_with_model_alias, extract_usage_from_bytes,
        is_terminal_usage_event, rewrite_json_response_model_alias, rewrite_json_value_model_alias,
        subtract_openai_usage_in_value, SseUsageCollector,
    },
    types::{ChatStreamMetadata, CodexResolvedSessionSource, GatewayResponseAdapter},
};
use llm_access_core::{
    moderation::normalize_moderation_text,
    store::{
        is_terminal_codex_auth_error, AuthenticatedKey, ControlStore, NewModerationBannedSession,
        ProviderCodexRoute, MODERATION_UPSTREAM_POLICY_HASH_PREFIX,
    },
};
use serde_json::{json, Value};

use super::{
    build_codex_affinity_id,
    client::provider_client,
    codex_auth::{
        add_codex_upstream_headers, codex_upstream_base_url, compute_codex_upstream_url,
        is_codex_invalid_encrypted_content_response, load_codex_dispatch_runtime_config,
        normalized_codex_gateway_path, retry_codex_without_encrypted_reasoning,
    },
    codex_content_review::{
        apply_codex_content_reviews, CodexContentGate, CodexContentReviewInput,
    },
    codex_error_disposition::{codex_error_disposition, CodexErrorDisposition},
    codex_models::codex_openai_models_response,
    codex_session_rejection::CodexSessionRejectionEntry,
    codex_sse::{
        completed_response_from_sse_bytes, missing_codex_usage, record_codex_preflight_failure,
        record_codex_usage,
    },
    codex_stream_error::codex_stream_failure_chunks,
    codex_upstream_error::{
        classify_codex_sse_event_failure, classify_codex_success_error_body,
        classify_codex_upstream_failure, CodexClassifiedUpstreamError, CodexUpstreamErrorClass,
    },
    errors::{
        codex_all_routes_cooling_down_body, codex_error_type_for_status, codex_http_retry_delay,
        codex_surface_error_body, codex_surface_error_body_with_code, codex_surface_error_response,
        codex_surface_error_response_with_code, extract_error_message_from_json_value,
        randomized_same_account_retry_delay, summarize_error_bytes, SameAccountRetryReason,
    },
    limiter::{codex_key_limit_message, codex_key_limit_response, try_acquire_key_permit},
    route_selection::{
        hydrate_codex_route_for_dispatch, select_codex_route_with_account_permit,
        CodexRouteSelectionContext, CodexRouteSelectionDiagnostics,
    },
    usage_meta::{
        append_routing_diagnostic_event, capture_client_request_body_json,
        capture_codex_account_installation_id, capture_codex_dispatch_request_json,
        capture_codex_prepared_request_json, capture_error_body, capture_error_bytes,
        capture_error_message, extract_model_from_json_body, merge_routing_diagnostics_json,
        send_upstream_request, strip_codex_stream_request_bodies,
    },
    util::{clamp_duration_ms, now_millis},
    CodexAccountCooldowns, CodexAffinityId, CodexAffinityRuntimeConfig, CodexAuthSnapshot,
    CodexCompletedResponseContext, CodexPreflightFailureRecord, CodexSessionAffinity,
    CodexStreamContext, CodexStreamRecordGuard, CodexUpstreamResponseContext,
    CodexUpstreamResponseParts, LimitPermit, ProviderDispatchDeps, ProviderUsageMetadata,
    RpmLimitRejection, RpmLimiter, RpmReservation, StreamRecordState,
};
use crate::{
    codex_refresh,
    moderation::{
        derived_moderation_session_key, enforce_existing_moderation_ban,
        moderation_blocked_message, moderation_body_text, moderation_hit_key_parts,
        moderation_match_prefix_sha256, moderation_session_key,
        moderation_text_for_codex_dynamic_body, moderation_text_for_json_body,
        screen_key_codex_dynamic_cyber_moderation, screen_key_moderation, ModerationDecision,
        ModerationGate, ModerationRequest, MODERATION_PROVIDER_CODEX,
    },
};

pub async fn dispatch_codex_proxy(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
    let review_deps = deps.clone();
    let structured_review_context = request
        .extensions()
        .get::<super::StructuredReviewContext>()
        .cloned();
    let cpa_caller_credential = request
        .extensions()
        .get::<super::CodexCallerCredential>()
        .map(|credential| credential.0.clone())
        .unwrap_or_else(|| key.key_id.clone());
    let ProviderDispatchDeps {
        route_store,
        control_store,
        geoip,
        admin_config_store,
        request_limiter,
        rpm_limiter,
        codex_account_cooldowns,
        codex_session_affinity,
        codex_session_rejection,
        request_activity,
        moderation_gate,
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
    if let Some(declared_len) = super::declared_http_content_length(&request_headers) {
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
    if key.codex_full_request_logging_enabled {
        capture_client_request_body_json(&mut usage_meta, &body);
    }
    let parse_started = Instant::now();
    let mut prepared = match prepare_gateway_request_from_bytes_with_policy(
        &gateway_path,
        &query,
        method,
        &request_headers,
        body.clone(),
        max_request_body_bytes,
        CodexRequestPolicy {
            client_version: &runtime_config.client_version,
            responses_lite_enabled: key.codex_responses_lite_enabled,
        },
    ) {
        Ok(prepared) => prepared,
        Err(err) => {
            capture_client_request_body_json(&mut usage_meta, &body);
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
    if runtime_config.usage_pre_subtraction_enabled
        && is_codex_usage_pre_subtraction_candidate(&gateway_path, &body, prepared.model.as_deref())
        && runtime_config.usage_pre_subtraction_tokens > 0
    {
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
    if let Err(err) =
        apply_cpa_request_identity(&mut prepared, &cpa_caller_credential, &request_headers)
    {
        capture_error_message(&mut usage_meta, &err.to_string());
        usage_meta.capture_error_class("gateway_preflight");
        record_codex_preflight_failure(CodexPreflightFailureRecord {
            control_store: control_store.as_ref(),
            key: &key,
            endpoint: &gateway_path,
            model: prepared.model.clone(),
            status: StatusCode::INTERNAL_SERVER_ERROR,
            meta: &mut usage_meta,
        })
        .await;
        return codex_surface_error_response(
            &gateway_path,
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to derive CPA upstream session identity",
        );
    }
    if let Some(context) = structured_review_context.as_ref() {
        // CPA normally promotes `prompt_cache_key` to the upstream session id.
        // Guardian does not: descendants retain the root session id while
        // carrying their own thread id and a parent-thread cache prefix.
        prepared.upstream_session_id = Some(context.source_session_id.clone());
    }
    usage_meta.last_message_content = prepared.last_message_content.clone();
    if key.codex_full_request_logging_enabled {
        capture_codex_dispatch_request_json(&mut usage_meta, &body, &prepared);
    }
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
        build_codex_affinity_id(
            &key.key_id,
            prepared.resolved_session_id.as_deref(),
            prepared.resolved_session_source,
        )
    };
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
        |(session_id, parent_thread_id)| super::structured_review::ReviewSourceIdentity {
            session_id,
            parent_thread_id,
        },
    );
    let mut content_review_diagnostics = None;
    // Nested policy-review calls carry a typed extension. They must bypass the
    // source key's moderation route or the recalled keyword in the review
    // payload would recursively trigger another review.
    if structured_review_context.is_none() {
        if let ModerationDecision::Block {
            review_id,
        } = enforce_existing_moderation_ban(
            &moderation_gate,
            MODERATION_PROVIDER_CODEX,
            &key.key_id,
            codex_session_id,
            &body,
        ) {
            usage_meta.mark_session_blocked();
            let message = moderation_blocked_message(&review_id);
            return codex_surface_error_response(&gateway_path, StatusCode::FORBIDDEN, &message);
        }
        // Route-selected flow:
        //   authenticated key -> Codex route -> per-key moderation switch
        //                                 \-> global keyword/session gate
        // The switch stays on the route; the global gate keeps only keyword/session
        // snapshot state.
        let ordinary = screen_key_moderation(
            routes[0].moderation_enabled,
            &moderation_gate,
            ModerationRequest {
                provider: MODERATION_PROVIDER_CODEX,
                key: &key,
                session_id: codex_session_id,
                endpoint: &gateway_path,
                model: &codex_model,
                headers: &request_headers,
                body: &body,
                client_ip: &usage_meta.client_ip,
            },
            || moderation_text_for_json_body(&body).unwrap_or_default(),
        );
        let dynamic = screen_key_codex_dynamic_cyber_moderation(
            routes[0].moderation_enabled,
            &moderation_gate,
            ModerationRequest {
                provider: MODERATION_PROVIDER_CODEX,
                key: &key,
                session_id: codex_session_id,
                endpoint: &gateway_path,
                model: &codex_model,
                headers: &request_headers,
                body: &body,
                client_ip: &usage_meta.client_ip,
            },
            || moderation_text_for_codex_dynamic_body(&prepared.request_body).unwrap_or_default(),
        );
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
            } => {
                if let Some(diagnostics) = diagnostics {
                    tracing::info!(review_id, diagnostics = %diagnostics, "Codex content review blocked request");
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
                kind,
                message,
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
                        kind,
                        message: &message,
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
            capture_client_request_body_json(&mut usage_meta, &body);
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
    let parent_affinity_hit = inherited_affinity_account.is_some();
    let preferred_account_name = current_affinity_account.or(inherited_affinity_account);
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
    let key_permit = match try_acquire_key_permit(
        &request_limiter,
        &key,
        routes[0].request_max_concurrency,
        routes[0].request_min_start_interval_ms,
    ) {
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
    let account_attempt_limit = runtime_config.account_attempt_limit;
    let mut key_permit = Some(key_permit);
    let mut failed_accounts = HashSet::new();
    let mut attempt_count = 0_usize;
    let mut last_upstream_rate_limit = None::<CodexClassifiedUpstreamError>;
    let mut shortest_local_rpm_rejection = None::<RpmLimitRejection>;
    'account_loop: loop {
        let route_started = Instant::now();
        let (route, account_permit, selection_diagnostics) =
            match select_codex_route_with_account_permit(
                &request_limiter,
                &codex_account_cooldowns,
                &routes,
                &failed_accounts,
                preferred_account_name.as_deref(),
                session_counts.as_ref(),
                CodexRouteSelectionContext {
                    endpoint: &gateway_path,
                    limit_ids_by_account: &limit_ids_by_account,
                },
            )
            .await
            {
                Ok(value) => value,
                Err(response) => {
                    if let Some(error) = last_upstream_rate_limit.as_ref() {
                        return codex_saved_upstream_failure_response(&gateway_path, error);
                    }
                    let diagnostics = response
                        .extensions()
                        .get::<CodexRouteSelectionDiagnostics>()
                        .cloned()
                        .unwrap_or_default();
                    capture_codex_selection_diagnostics(&mut usage_meta, &diagnostics);
                    if !diagnostics.reasons.is_empty() {
                        record_codex_local_rejection_usage(
                            control_store.as_ref(),
                            &key,
                            &prepared,
                            &gateway_path,
                            &body,
                            &mut usage_meta,
                            CodexLocalRejectionKind::AllRoutesCoolingDown,
                        )
                        .await;
                    }
                    return response;
                },
            };
        capture_codex_selection_diagnostics(&mut usage_meta, &selection_diagnostics);
        usage_meta.add_routing_wait(clamp_duration_ms(route_started.elapsed()));
        attempt_count = attempt_count.saturating_add(1);
        let selected_rpm_identity = route.rpm_identity.clone();
        let route = match hydrate_codex_route_for_dispatch(route, route_store.as_ref()).await {
            Ok(route) => route,
            Err(_) => {
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &selected_rpm_identity);
                if attempt_count >= account_attempt_limit {
                    return (
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    )
                        .into_response();
                }
                continue;
            },
        };
        let mut auth = match codex_refresh::ensure_context_for_route(
            &route,
            route_store.as_ref(),
            false,
        )
        .await
        {
            Ok(ctx) => CodexAuthSnapshot {
                access_token: ctx.access_token,
                account_id: ctx.account_id,
                installation_id: route.installation_id.clone(),
                is_fedramp_account: ctx.is_fedramp_account,
            },
            Err(_) => {
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                if attempt_count >= account_attempt_limit {
                    return (
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    )
                        .into_response();
                }
                continue;
            },
        };
        let prepared =
            match apply_gpt53_codex_spark_mapping(&prepared, route.map_gpt53_codex_to_spark) {
                Ok(prepared) => prepared,
                Err(err) => return (err.status, err.message).into_response(),
            };
        let prepared = match apply_codex_fast_policy(&prepared, route.codex_fast_enabled) {
            Ok(prepared) => prepared,
            Err(err) => return (err.status, err.message).into_response(),
        };
        let mut prepared = match align_responses_store_with_upstream(&prepared, &upstream_base) {
            Ok(prepared) => prepared,
            Err(err) => {
                tracing::error!(
                    key_id = %key.key_id,
                    endpoint = %gateway_path,
                    status = %err.status,
                    error_message = %err.message,
                    "codex request rejected after route-specific normalization"
                );
                capture_client_request_body_json(&mut usage_meta, &body);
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
                    model: prepared
                        .client_visible_model
                        .clone()
                        .or_else(|| prepared.model.clone()),
                    status: err.status,
                    meta: &mut usage_meta,
                })
                .await;
                return codex_surface_error_response(&gateway_path, err.status, &err.message);
            },
        };
        // Store alignment strips provider-specific item ids for non-Azure
        // routes. Rebuild the Responses Lite prefix ids afterwards so the
        // request still matches Codex's deterministic prompt identity.
        align_responses_lite_prefix_ids(&mut prepared);
        if let Err(err) =
            force_account_installation_id(&mut prepared, &request_headers, &route.installation_id)
        {
            capture_codex_account_installation_id(&mut usage_meta, &route.installation_id);
            capture_client_request_body_json(&mut usage_meta, &body);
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
                model: prepared
                    .client_visible_model
                    .clone()
                    .or_else(|| prepared.model.clone()),
                status: err.status,
                meta: &mut usage_meta,
            })
            .await;
            return codex_surface_error_response(&gateway_path, err.status, &err.message);
        }
        capture_codex_account_installation_id(&mut usage_meta, &route.installation_id);
        let upstream_url = compute_codex_upstream_url(&upstream_base, &prepared.upstream_path);
        let client = match provider_client(route.proxy.as_ref()) {
            Ok(client) => client,
            Err(_) => {
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                if attempt_count >= account_attempt_limit {
                    return (
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    )
                        .into_response();
                }
                continue;
            },
        };
        let upstream = add_codex_upstream_headers(
            client.request(method.clone(), upstream_url.clone()),
            &request_headers,
            &prepared,
            &auth,
            &runtime_config.client_version,
        );
        let rpm_reservation = match rpm_limiter.try_reserve(
            &format!("codex:{}", route.rpm_identity),
            route.account_request_rpm_limit,
            Instant::now(),
        ) {
            Ok(reservation) => reservation,
            Err(rejection) => {
                capture_codex_local_rpm_rejection(&mut usage_meta, rejection);
                shortest_local_rpm_rejection =
                    Some(shorter_rpm_rejection(shortest_local_rpm_rejection, rejection));
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                attempt_count = attempt_count.saturating_sub(1);
                if attempt_count >= account_attempt_limit
                    || !has_unfailed_codex_route(&routes, &failed_accounts)
                {
                    return last_upstream_rate_limit.as_ref().map_or_else(
                        || {
                            codex_rpm_limit_response(
                                &gateway_path,
                                shortest_local_rpm_rejection.unwrap_or(rejection),
                            )
                        },
                        |error| codex_saved_upstream_failure_response(&gateway_path, error),
                    );
                }
                continue;
            },
        };
        let retry_request = || {
            add_codex_upstream_headers(
                client.request(method.clone(), upstream_url.clone()),
                &request_headers,
                &prepared,
                &auth,
                &runtime_config.client_version,
            )
        };
        let mut response = match send_codex_request_with_http_retries(
            &client,
            upstream,
            retry_request,
            rpm_reservation,
            CodexHttpRetryContext {
                meta: &mut usage_meta,
                rpm_limiter: &rpm_limiter,
                rpm_scope: &format!("codex:{}", route.rpm_identity),
                rpm_limit: route.account_request_rpm_limit,
            },
        )
        .await
        {
            Ok(response) => {
                usage_meta.mark_upstream_headers();
                response
            },
            Err(CodexRequestSendError::Rpm(rejection)) => {
                capture_codex_local_rpm_rejection(&mut usage_meta, rejection);
                shortest_local_rpm_rejection =
                    Some(shorter_rpm_rejection(shortest_local_rpm_rejection, rejection));
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                if attempt_count >= account_attempt_limit
                    || !has_unfailed_codex_route(&routes, &failed_accounts)
                {
                    return last_upstream_rate_limit.as_ref().map_or_else(
                        || {
                            codex_rpm_limit_response(
                                &gateway_path,
                                shortest_local_rpm_rejection.unwrap_or(rejection),
                            )
                        },
                        |error| codex_saved_upstream_failure_response(&gateway_path, error),
                    );
                }
                continue;
            },
            Err(CodexRequestSendError::Transport) => {
                usage_meta.mark_failover();
                exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                if attempt_count >= account_attempt_limit {
                    return (
                        StatusCode::BAD_GATEWAY,
                        "all eligible codex accounts failed for this request",
                    )
                        .into_response();
                }
                continue;
            },
        };
        if matches!(response.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            match codex_refresh::ensure_context_for_route(&route, route_store.as_ref(), true).await
            {
                Ok(ctx) => {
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
                    let retry = add_codex_upstream_headers(
                        client.request(method.clone(), upstream_url.clone()),
                        &request_headers,
                        &prepared,
                        &auth,
                        &runtime_config.client_version,
                    );
                    let rpm_reservation = match rpm_limiter.try_reserve(
                        &format!("codex:{}", route.rpm_identity),
                        route.account_request_rpm_limit,
                        Instant::now(),
                    ) {
                        Ok(reservation) => reservation,
                        Err(rejection) => {
                            capture_codex_local_rpm_rejection(&mut usage_meta, rejection);
                            shortest_local_rpm_rejection = Some(shorter_rpm_rejection(
                                shortest_local_rpm_rejection,
                                rejection,
                            ));
                            usage_meta.mark_failover();
                            exclude_codex_rpm_identity(
                                &routes,
                                &mut failed_accounts,
                                &route.rpm_identity,
                            );
                            if attempt_count >= account_attempt_limit
                                || !has_unfailed_codex_route(&routes, &failed_accounts)
                            {
                                return last_upstream_rate_limit.as_ref().map_or_else(
                                    || {
                                        codex_rpm_limit_response(
                                            &gateway_path,
                                            shortest_local_rpm_rejection.unwrap_or(rejection),
                                        )
                                    },
                                    |error| {
                                        codex_saved_upstream_failure_response(&gateway_path, error)
                                    },
                                );
                            }
                            continue 'account_loop;
                        },
                    };
                    let retry_request = || {
                        add_codex_upstream_headers(
                            client.request(method.clone(), upstream_url.clone()),
                            &request_headers,
                            &prepared,
                            &auth,
                            &runtime_config.client_version,
                        )
                    };
                    response = match send_codex_request_with_http_retries(
                        &client,
                        retry,
                        retry_request,
                        rpm_reservation,
                        CodexHttpRetryContext {
                            meta: &mut usage_meta,
                            rpm_limiter: &rpm_limiter,
                            rpm_scope: &format!("codex:{}", route.rpm_identity),
                            rpm_limit: route.account_request_rpm_limit,
                        },
                    )
                    .await
                    {
                        Ok(response) => {
                            usage_meta.mark_upstream_headers();
                            response
                        },
                        Err(CodexRequestSendError::Rpm(rejection)) => {
                            capture_codex_local_rpm_rejection(&mut usage_meta, rejection);
                            shortest_local_rpm_rejection = Some(shorter_rpm_rejection(
                                shortest_local_rpm_rejection,
                                rejection,
                            ));
                            usage_meta.mark_failover();
                            exclude_codex_rpm_identity(
                                &routes,
                                &mut failed_accounts,
                                &route.rpm_identity,
                            );
                            if attempt_count >= account_attempt_limit
                                || !has_unfailed_codex_route(&routes, &failed_accounts)
                            {
                                return last_upstream_rate_limit.as_ref().map_or_else(
                                    || {
                                        codex_rpm_limit_response(
                                            &gateway_path,
                                            shortest_local_rpm_rejection.unwrap_or(rejection),
                                        )
                                    },
                                    |error| {
                                        codex_saved_upstream_failure_response(&gateway_path, error)
                                    },
                                );
                            }
                            continue 'account_loop;
                        },
                        Err(CodexRequestSendError::Transport) => {
                            usage_meta.mark_failover();
                            exclude_codex_rpm_identity(
                                &routes,
                                &mut failed_accounts,
                                &route.rpm_identity,
                            );
                            if attempt_count >= account_attempt_limit {
                                return (
                                    StatusCode::BAD_GATEWAY,
                                    "all eligible codex accounts failed for this request",
                                )
                                    .into_response();
                            }
                            continue;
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
                    usage_meta.mark_failover();
                    exclude_codex_rpm_identity(&routes, &mut failed_accounts, &route.rpm_identity);
                    if attempt_count >= account_attempt_limit {
                        return (
                            StatusCode::BAD_GATEWAY,
                            "all eligible codex accounts failed for this request",
                        )
                            .into_response();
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
                    return (StatusCode::BAD_GATEWAY, "codex upstream response read failed")
                        .into_response();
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
        if response.status().is_success() {
            remember_codex_affinity(
                codex_session_affinity.as_ref(),
                codex_affinity_id.as_ref(),
                &route.account_name,
                &runtime_config.affinity,
            );
            let permits = vec![
                key_permit
                    .take()
                    .expect("codex key permit should be held until response is returned"),
                account_permit,
            ];
            match classify_codex_upstream_outcome(
                adapt_codex_upstream_response(response, CodexUpstreamResponseContext {
                    // Clone the loop-invariant state so it survives a failover
                    // `continue` (the `Retry` arm re-enters the loop and reuses
                    // these for the next account).
                    prepared: prepared.clone(),
                    key: key.clone(),
                    route,
                    control_store: Arc::clone(&control_store),
                    codex_session_rejection: Arc::clone(&codex_session_rejection),
                    moderation_gate: Arc::clone(&moderation_gate),
                    codex_account_cooldowns: Arc::clone(&codex_account_cooldowns),
                    affinity_config: runtime_config.affinity.clone(),
                    upstream_error_cooldown: runtime_config.upstream_error_cooldown,
                    codex_affinity_id: codex_affinity_id.clone(),
                    permits,
                    usage_meta,
                })
                .await,
                &routes,
                &mut failed_accounts,
                account_attempt_limit,
                attempt_count,
                runtime_config.upstream_error_cooldown,
            ) {
                CodexLoopStep::Respond(response) => return response,
                CodexLoopStep::Surface {
                    error,
                    ctx,
                } => return record_codex_stream_preflight_failure(error, *ctx).await,
                CodexLoopStep::Retry {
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
                return (StatusCode::BAD_GATEWAY, "codex upstream response read failed")
                    .into_response();
            },
        };
        if is_codex_invalid_encrypted_content_response(status, &bytes) {
            if let Some(retry_prepared) = retry_codex_without_encrypted_reasoning(&prepared) {
                let retry = add_codex_upstream_headers(
                    client.request(method.clone(), upstream_url.clone()),
                    &request_headers,
                    &retry_prepared,
                    &auth,
                    &runtime_config.client_version,
                );
                let rpm_reservation = match rpm_limiter.try_reserve(
                    &format!("codex:{}", route.rpm_identity),
                    route.account_request_rpm_limit,
                    Instant::now(),
                ) {
                    Ok(reservation) => reservation,
                    Err(rejection) => {
                        capture_codex_local_rpm_rejection(&mut usage_meta, rejection);
                        shortest_local_rpm_rejection =
                            Some(shorter_rpm_rejection(shortest_local_rpm_rejection, rejection));
                        usage_meta.mark_failover();
                        exclude_codex_rpm_identity(
                            &routes,
                            &mut failed_accounts,
                            &route.rpm_identity,
                        );
                        if attempt_count >= account_attempt_limit
                            || !has_unfailed_codex_route(&routes, &failed_accounts)
                        {
                            return last_upstream_rate_limit.as_ref().map_or_else(
                                || {
                                    codex_rpm_limit_response(
                                        &gateway_path,
                                        shortest_local_rpm_rejection.unwrap_or(rejection),
                                    )
                                },
                                |error| codex_saved_upstream_failure_response(&gateway_path, error),
                            );
                        }
                        continue 'account_loop;
                    },
                };
                let retry_request = || {
                    add_codex_upstream_headers(
                        client.request(method.clone(), upstream_url.clone()),
                        &request_headers,
                        &retry_prepared,
                        &auth,
                        &runtime_config.client_version,
                    )
                };
                response = match send_codex_request_with_http_retries(
                    &client,
                    retry,
                    retry_request,
                    rpm_reservation,
                    CodexHttpRetryContext {
                        meta: &mut usage_meta,
                        rpm_limiter: &rpm_limiter,
                        rpm_scope: &format!("codex:{}", route.rpm_identity),
                        rpm_limit: route.account_request_rpm_limit,
                    },
                )
                .await
                {
                    Ok(response) => {
                        usage_meta.mark_upstream_headers();
                        response
                    },
                    Err(CodexRequestSendError::Rpm(rejection)) => {
                        capture_codex_local_rpm_rejection(&mut usage_meta, rejection);
                        shortest_local_rpm_rejection =
                            Some(shorter_rpm_rejection(shortest_local_rpm_rejection, rejection));
                        usage_meta.mark_failover();
                        exclude_codex_rpm_identity(
                            &routes,
                            &mut failed_accounts,
                            &route.rpm_identity,
                        );
                        if attempt_count >= account_attempt_limit
                            || !has_unfailed_codex_route(&routes, &failed_accounts)
                        {
                            return last_upstream_rate_limit.as_ref().map_or_else(
                                || {
                                    codex_rpm_limit_response(
                                        &gateway_path,
                                        shortest_local_rpm_rejection.unwrap_or(rejection),
                                    )
                                },
                                |error| codex_saved_upstream_failure_response(&gateway_path, error),
                            );
                        }
                        continue 'account_loop;
                    },
                    Err(CodexRequestSendError::Transport) => {
                        usage_meta.mark_failover();
                        exclude_codex_rpm_identity(
                            &routes,
                            &mut failed_accounts,
                            &route.rpm_identity,
                        );
                        if attempt_count >= account_attempt_limit {
                            return (
                                StatusCode::BAD_GATEWAY,
                                "all eligible codex accounts failed for this request",
                            )
                                .into_response();
                        }
                        continue;
                    },
                };
                if response.status().is_success() {
                    remember_codex_affinity(
                        codex_session_affinity.as_ref(),
                        codex_affinity_id.as_ref(),
                        &route.account_name,
                        &runtime_config.affinity,
                    );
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
                            affinity_config: runtime_config.affinity.clone(),
                            upstream_error_cooldown: runtime_config.upstream_error_cooldown,
                            codex_affinity_id: codex_affinity_id.clone(),
                            permits,
                            usage_meta,
                        })
                        .await,
                        &routes,
                        &mut failed_accounts,
                        account_attempt_limit,
                        attempt_count,
                        runtime_config.upstream_error_cooldown,
                    ) {
                        CodexLoopStep::Respond(response) => return response,
                        CodexLoopStep::Surface {
                            error,
                            ctx,
                        } => return record_codex_stream_preflight_failure(error, *ctx).await,
                        CodexLoopStep::Retry {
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
                        return (StatusCode::BAD_GATEWAY, "codex upstream response read failed")
                            .into_response();
                    },
                };
            }
        }
        let classified_error =
            classify_codex_upstream_failure(status, &upstream_headers, bytes.clone());
        if is_codex_upstream_quota(&classified_error) {
            capture_codex_route_rejection(&mut usage_meta, "upstream_quota");
        }
        let disposition = codex_error_disposition(&classified_error);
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
                let scope = mark_codex_disposition_cooldown(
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
                    cooldown,
                    scope,
                );
            },
            CodexErrorDisposition::Failover => {},
        }
        if !matches!(disposition, CodexErrorDisposition::ReturnToClient { .. })
            && attempt_count < account_attempt_limit
            && has_codex_failover_candidate(&routes, &failed_accounts, &route.account_name)
        {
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

const CODEX_HTTP_MAX_RETRIES: u64 = 4;

#[derive(Debug)]
pub(super) enum CodexRequestSendError {
    Transport,
    Rpm(RpmLimitRejection),
}

pub(super) struct CodexHttpRetryContext<'a> {
    pub(super) meta: &'a mut ProviderUsageMetadata,
    pub(super) rpm_limiter: &'a RpmLimiter,
    pub(super) rpm_scope: &'a str,
    pub(super) rpm_limit: u64,
}

/// Match codex-rs's transport policy for the HTTP 503 overload response: retry
/// the same request up to four times with 200 ms exponential backoff and ±10%
/// jitter.
/// Account failover and cooldown are applied only after this per-account
/// retry budget is exhausted.
pub(super) async fn send_codex_request_with_http_retries<F>(
    client: &reqwest::Client,
    initial_request: reqwest::RequestBuilder,
    mut retry_request: F,
    initial_reservation: RpmReservation,
    context: CodexHttpRetryContext<'_>,
) -> Result<reqwest::Response, CodexRequestSendError>
where
    F: FnMut() -> reqwest::RequestBuilder,
{
    let mut response =
        send_upstream_request(client, initial_request, context.meta, Some(initial_reservation))
            .await
            .map_err(|_| CodexRequestSendError::Transport)?;
    for attempt in 1..=CODEX_HTTP_MAX_RETRIES {
        if response.status() != StatusCode::SERVICE_UNAVAILABLE {
            return Ok(response);
        }
        // Drain the previous body before opening the next attempt so the
        // reqwest connection can be reused. The Codex overload response is a
        // 503, which is the provider signal we retry at this layer.
        let _ = response.bytes().await;
        let delay = codex_http_retry_delay(attempt);
        context
            .meta
            .record_same_account_retry(SameAccountRetryReason::CodexServerOverloaded, delay);
        append_routing_diagnostic_event(
            context.meta,
            "codex_retry_events",
            json!({
                "reason": "server_overloaded",
                "status": StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                "attempt": attempt,
                "delay_ms": delay.as_millis().min(u128::from(u64::MAX)) as u64,
                "policy": "codex_http_5xx",
            }),
        );
        tokio::time::sleep(delay).await;
        let reservation = context
            .rpm_limiter
            .try_reserve(context.rpm_scope, context.rpm_limit, Instant::now())
            .map_err(CodexRequestSendError::Rpm)?;
        response = send_upstream_request(client, retry_request(), context.meta, Some(reservation))
            .await
            .map_err(|_| CodexRequestSendError::Transport)?;
    }
    Ok(response)
}

fn structured_review_routing_diagnostics(context: &super::StructuredReviewContext) -> Value {
    json!({
        "special_request_type": context.kind.special_request_type(),
        "review_id": context.review_id,
        "source_key_id": context.source_key_id,
        "review_session_id": context.source_session_id,
        "review_parent_thread_id": context.source_parent_thread_id,
        "review_thread_id": context.reviewer_thread_id,
        "review_prompt_cache_key": context.prompt_cache_key,
        "matched_keywords": context.matched_keywords,
        "matched_categories": context.matched_categories,
        "matched_context": context.matched_context,
    })
}

fn remember_codex_affinity(
    affinity: &CodexSessionAffinity,
    affinity_id: Option<&CodexAffinityId>,
    account_name: &str,
    config: &CodexAffinityRuntimeConfig,
) {
    if let Some(affinity_id) = affinity_id {
        tracing::debug!(
            account = %account_name,
            affinity_key = %session_preview(&affinity_id.key),
            "codex session affinity recorded"
        );
        affinity.remember(affinity_id, account_name, config);
    }
}

fn session_preview(session_id: &str) -> String {
    session_id.chars().take(32).collect()
}

fn strict_session_rejection_message(rejection: &CodexSessionRejectionEntry) -> String {
    let blocked_age_secs = rejection.blocked_at.elapsed().as_secs();
    format!(
        "This Codex session is blocked for this key after a previous {} error on account {} {}s \
         ago. start a new session to continue. Upstream message: {}",
        rejection.error_class.as_str(),
        rejection.account_name,
        blocked_age_secs,
        rejection.message
    )
}

pub(super) fn codex_status_for_error_class(
    default_status: StatusCode,
    class: CodexUpstreamErrorClass,
) -> StatusCode {
    match class {
        CodexUpstreamErrorClass::ContextWindowExceeded
        | CodexUpstreamErrorClass::CyberPolicy
        | CodexUpstreamErrorClass::MisalignmentPolicyViolation
        | CodexUpstreamErrorClass::PolicyViolation
        | CodexUpstreamErrorClass::InvalidRequest
        | CodexUpstreamErrorClass::RemoteContentTimeout => StatusCode::BAD_REQUEST,
        CodexUpstreamErrorClass::UsageNotIncluded => StatusCode::PAYMENT_REQUIRED,
        CodexUpstreamErrorClass::QuotaExceeded | CodexUpstreamErrorClass::Retryable => {
            StatusCode::TOO_MANY_REQUESTS
        },
        CodexUpstreamErrorClass::ServerOverloaded => StatusCode::SERVICE_UNAVAILABLE,
        CodexUpstreamErrorClass::Stream | CodexUpstreamErrorClass::UnexpectedStatus => {
            if default_status.is_success() {
                StatusCode::BAD_GATEWAY
            } else {
                default_status
            }
        },
    }
}

/// Record the upstream error class on the usage event, and flag it as a
/// permanently session-blocking failure when its disposition is a strict
/// session block, so the usage log can surface both without re-deriving the
/// classification at read time.
fn capture_codex_error_classification(
    meta: &mut ProviderUsageMetadata,
    error: &CodexClassifiedUpstreamError,
) {
    meta.capture_error_class(error.class.as_str());
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut upstream_error = serde_json::Map::new();
    upstream_error.insert("class".to_string(), json!(error.class.as_str()));
    if let Some(limit_id) = error.limit_id.as_deref() {
        upstream_error.insert("limit_id".to_string(), json!(limit_id));
    }
    if let Some(limit_name) = error.limit_name.as_deref() {
        upstream_error.insert("limit_name".to_string(), json!(limit_name));
    }
    if let Some(used_percent) = error.primary_used_percent {
        upstream_error.insert("primary_used_percent".to_string(), json!(used_percent));
    }
    if let Some(reset_at) = error.primary_reset_at {
        upstream_error.insert("primary_reset_at".to_string(), json!(reset_at));
    }
    if let Some(used_percent) = error.secondary_used_percent {
        upstream_error.insert("secondary_used_percent".to_string(), json!(used_percent));
    }
    if let Some(reset_at) = error.secondary_reset_at {
        upstream_error.insert("secondary_reset_at".to_string(), json!(reset_at));
    }
    if let Some(retry_after) = error.retry_after {
        upstream_error.insert(
            "retry_after_ms".to_string(),
            json!(retry_after.as_millis().min(u128::from(u64::MAX)) as u64),
        );
    }
    diagnostics.insert("codex_upstream_error".to_string(), Value::Object(upstream_error));
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
    if matches!(codex_error_disposition(error), CodexErrorDisposition::ReturnToClient {
        strict_session_block: true,
    }) {
        meta.mark_session_blocked();
    }
}

pub(super) fn maybe_record_codex_upstream_policy_ban(
    gate: &Arc<ModerationGate>,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    meta: &ProviderUsageMetadata,
    error: &CodexClassifiedUpstreamError,
) -> Option<String> {
    if !matches!(codex_error_disposition(error), CodexErrorDisposition::ReturnToClient {
        strict_session_block: true,
    }) {
        return None;
    }
    if !gate.recording_enabled() {
        return None;
    }

    let request_body = captured_policy_request_body(prepared, meta);
    let session_id = prepared
        .resolved_session_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let session_key = match session_id {
        Some(session_id) => {
            moderation_session_key(MODERATION_PROVIDER_CODEX, &key.key_id, session_id)
        },
        None => {
            derived_moderation_session_key(MODERATION_PROVIDER_CODEX, &key.key_id, request_body)
        },
    };
    if let crate::moderation::ModerationPrecheck::Blocked {
        review_id,
    } = gate.precheck(Some(&session_key))
    {
        return Some(review_id);
    }
    let matched_keyword = normalize_moderation_text(&format!("upstream {}", error.class.as_str()));
    let request_text = moderation_text_for_json_body(request_body)
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| normalize_moderation_text(&moderation_body_text(request_body)));
    let (normalized_text, match_start) = if request_text.is_empty() {
        (matched_keyword.clone(), 0)
    } else {
        let match_start = request_text.len() + 1;
        (format!("{request_text} {matched_keyword}"), match_start)
    };
    let match_end = match_start + matched_keyword.len();
    let hit_key = moderation_hit_key_parts(
        &session_key,
        &normalized_text,
        &matched_keyword,
        match_start,
        match_end,
    );
    let matched_context = format!(
        "upstream rejected request with {}: {}",
        error.class.as_str(),
        error.message.trim()
    );

    gate.note_blocked_request();
    gate.ban_session(NewModerationBannedSession {
        hit_key: hit_key.clone(),
        session_key,
        provider: MODERATION_PROVIDER_CODEX.to_string(),
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        session_id: session_id.unwrap_or_default().to_string(),
        matched_keyword,
        matched_categories: codex_upstream_policy_categories(error.class),
        matched_context,
        match_start: match_start.min(i64::MAX as usize) as i64,
        match_end: match_end.min(i64::MAX as usize) as i64,
        match_prefix_sha256: moderation_match_prefix_sha256(&normalized_text, match_start),
        keyword_set_hash: format!(
            "{MODERATION_UPSTREAM_POLICY_HASH_PREFIX}{}",
            error.class.as_str()
        ),
        endpoint: prepared.original_path.clone(),
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone())
            .unwrap_or_default(),
        client_ip: meta.client_ip.clone(),
        request_headers_json: meta.request_headers_json.clone(),
        request_body_json: moderation_body_text(request_body),
        banned_at_ms: now_millis(),
    });
    Some(hit_key)
}

fn codex_policy_message(message: &str, review_id: Option<&str>) -> String {
    match review_id {
        Some(review_id) => format!("{} Moderation review id: {review_id}.", message.trim()),
        None => message.to_string(),
    }
}

fn captured_policy_request_body<'a>(
    prepared: &'a llm_access_codex::types::PreparedGatewayRequest,
    meta: &'a ProviderUsageMetadata,
) -> &'a [u8] {
    meta.client_request_body_json
        .as_deref()
        .filter(|body| !body.is_empty())
        .or_else(|| {
            meta.upstream_request_body_json
                .as_deref()
                .filter(|body| !body.is_empty())
        })
        .unwrap_or_else(|| prepared.client_request_body_or_upstream().as_ref())
}

fn codex_upstream_policy_categories(class: CodexUpstreamErrorClass) -> Vec<String> {
    match class {
        CodexUpstreamErrorClass::CyberPolicy => vec!["cyber".to_string()],
        CodexUpstreamErrorClass::MisalignmentPolicyViolation => {
            vec!["misalignment_policy".to_string()]
        },
        CodexUpstreamErrorClass::PolicyViolation => vec!["policy".to_string()],
        _ => vec!["upstream_policy".to_string()],
    }
}

fn maybe_remember_codex_session_rejection(
    rejection: &super::codex_session_rejection::CodexSessionRejection,
    enabled: bool,
    affinity_id: Option<&CodexAffinityId>,
    error: &CodexClassifiedUpstreamError,
    account_name: &str,
    config: &CodexAffinityRuntimeConfig,
) {
    if !enabled {
        return;
    }
    let CodexErrorDisposition::ReturnToClient {
        strict_session_block: true,
    } = codex_error_disposition(error)
    else {
        return;
    };
    let Some(affinity_id) = affinity_id else {
        return;
    };
    tracing::warn!(
        account = %account_name,
        error_class = %error.class.as_str(),
        session = %session_preview(&affinity_id.key),
        "codex strict session rejection recorded"
    );
    rejection.remember(affinity_id, error.class, &error.message, account_name, config);
}

fn has_codex_failover_candidate(
    routes: &[ProviderCodexRoute],
    failed_accounts: &HashSet<String>,
    current_account: &str,
) -> bool {
    routes.iter().any(|candidate| {
        candidate.account_name != current_account
            && !failed_accounts.contains(&candidate.account_name)
    })
}

fn normalize_codex_rpm_limits(routes: &mut [ProviderCodexRoute]) {
    let mut minimum_by_identity = HashMap::<String, u64>::new();
    for route in routes.iter() {
        minimum_by_identity
            .entry(route.rpm_identity.clone())
            .and_modify(|limit| *limit = (*limit).min(route.account_request_rpm_limit.max(1)))
            .or_insert_with(|| route.account_request_rpm_limit.max(1));
    }
    for route in routes {
        if let Some(limit) = minimum_by_identity.get(&route.rpm_identity) {
            route.account_request_rpm_limit = *limit;
        }
    }
}

fn exclude_codex_rpm_identity(
    routes: &[ProviderCodexRoute],
    failed_accounts: &mut HashSet<String>,
    rpm_identity: &str,
) {
    failed_accounts.extend(
        routes
            .iter()
            .filter(|route| route.rpm_identity == rpm_identity)
            .map(|route| route.account_name.clone()),
    );
}

fn has_unfailed_codex_route(
    routes: &[ProviderCodexRoute],
    failed_accounts: &HashSet<String>,
) -> bool {
    routes
        .iter()
        .any(|route| !failed_accounts.contains(&route.account_name))
}

fn codex_rpm_limit_response(endpoint: &str, rejection: RpmLimitRejection) -> Response {
    let retry_after_seconds = duration_ceil_seconds(rejection.retry_after);
    let message = format!(
        "account_rpm_limit_exceeded: observed {}/{} request starts in the rolling 60s window; \
         retry after {retry_after_seconds} seconds.",
        rejection.observed, rejection.limit
    );
    let mut response = codex_surface_error_response_with_code(
        endpoint,
        StatusCode::TOO_MANY_REQUESTS,
        &message,
        Some("account_rpm_limit_exceeded"),
    );
    if let Ok(value) = header::HeaderValue::from_str(&retry_after_seconds.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

fn shorter_rpm_rejection(
    current: Option<RpmLimitRejection>,
    candidate: RpmLimitRejection,
) -> RpmLimitRejection {
    current
        .filter(|current| current.retry_after <= candidate.retry_after)
        .unwrap_or(candidate)
}

fn codex_saved_upstream_failure_response(
    endpoint: &str,
    error: &CodexClassifiedUpstreamError,
) -> Response {
    let mut response = codex_surface_error_response_with_code(
        endpoint,
        error.status,
        &error.message,
        error.surface_error_code(),
    );
    if let Some(retry_after) = error.retry_after {
        if let Ok(value) =
            header::HeaderValue::from_str(&duration_ceil_seconds(retry_after).to_string())
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
    }
    response
}

fn duration_ceil_seconds(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
        .max(1)
}

fn resolved_codex_limit_ids_by_account(
    cooldowns: &CodexAccountCooldowns,
    routes: &[ProviderCodexRoute],
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
) -> HashMap<String, String> {
    routes
        .iter()
        .filter_map(|route| {
            let prepared =
                apply_gpt53_codex_spark_mapping(prepared, route.map_gpt53_codex_to_spark).ok()?;
            let model = prepared.model.as_deref()?;
            cooldowns
                .resolve_limit(&route.account_name, model)
                .map(|limit_id| (route.account_name.clone(), limit_id))
        })
        .collect()
}

#[derive(Clone, Copy)]
enum CodexLocalRejectionKind<'a> {
    KeyConcurrency { message: &'a str },
    AllRoutesCoolingDown,
}

impl<'a> CodexLocalRejectionKind<'a> {
    fn fields(self) -> (&'a str, &'static str, &'static str) {
        match self {
            Self::KeyConcurrency {
                message,
            } => (message, "key_concurrency", "codex_key_concurrency_limit"),
            Self::AllRoutesCoolingDown => (
                "All compatible Codex routes are cooling down",
                "codex_all_routes_cooling_down",
                "codex_all_routes_cooling_down",
            ),
        }
    }
}

async fn record_codex_local_rejection_usage(
    control_store: &dyn llm_access_core::store::ControlStore,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    endpoint: &str,
    body: &Bytes,
    meta: &mut ProviderUsageMetadata,
    kind: CodexLocalRejectionKind<'_>,
) {
    let (message, class, code) = kind.fields();
    capture_client_request_body_json(meta, body);
    capture_error_message(meta, message);
    meta.capture_error_class(class);
    let error_body = match kind {
        CodexLocalRejectionKind::KeyConcurrency {
            ..
        } => codex_surface_error_body_with_code(
            endpoint,
            StatusCode::TOO_MANY_REQUESTS,
            message,
            Some(code),
        ),
        CodexLocalRejectionKind::AllRoutesCoolingDown => {
            codex_all_routes_cooling_down_body(endpoint)
        },
    };
    capture_error_body(meta, &error_body);
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint,
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        status: StatusCode::TOO_MANY_REQUESTS,
        meta,
    })
    .await;
}

struct CodexReviewFailureRejection<'a> {
    review_id: &'a str,
    kind: &'a str,
    message: &'a str,
    diagnostics: Value,
}

async fn reject_codex_content_review_failure(
    control_store: &dyn ControlStore,
    key: &AuthenticatedKey,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    endpoint: &str,
    body: &Bytes,
    meta: &mut ProviderUsageMetadata,
    failure: CodexReviewFailureRejection<'_>,
) -> Response {
    tracing::warn!(
        review_id = failure.review_id,
        failure_kind = failure.kind,
        error = failure.message,
        diagnostics = %failure.diagnostics,
        "Codex content review failed closed"
    );
    let public_message =
        format!("Content review is temporarily unavailable. Review id: {}.", failure.review_id);
    meta.routing_diagnostics_json = Some(failure.diagnostics.to_string());
    capture_client_request_body_json(meta, body);
    capture_error_message(meta, failure.message);
    meta.capture_error_class(failure.kind);
    capture_error_body(
        meta,
        &codex_surface_error_body(endpoint, StatusCode::SERVICE_UNAVAILABLE, &public_message),
    );
    record_codex_preflight_failure(CodexPreflightFailureRecord {
        control_store,
        key,
        endpoint,
        model: prepared
            .client_visible_model
            .clone()
            .or_else(|| prepared.model.clone()),
        status: StatusCode::SERVICE_UNAVAILABLE,
        meta,
    })
    .await;
    codex_surface_error_response(endpoint, StatusCode::SERVICE_UNAVAILABLE, &public_message)
}

fn capture_codex_selection_diagnostics(
    meta: &mut ProviderUsageMetadata,
    diagnostics: &CodexRouteSelectionDiagnostics,
) {
    for reason in &diagnostics.reasons {
        capture_codex_route_rejection(meta, reason);
    }
    if diagnostics.account_cooldown_count > 0 || diagnostics.model_limit_cooldown_count > 0 {
        let mut selection = meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|value| value.get("codex_cooldown_selection").cloned())
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        for (field, value) in [
            ("account_cooldown_count", diagnostics.account_cooldown_count),
            ("model_limit_cooldown_count", diagnostics.model_limit_cooldown_count),
        ] {
            let previous = selection
                .get(field)
                .and_then(Value::as_u64)
                .unwrap_or_default();
            selection.insert(field.to_string(), json!(previous.saturating_add(value)));
        }
        let previous_shortest = selection
            .get("shortest_remaining_ms")
            .and_then(Value::as_u64);
        let shortest = match (previous_shortest, diagnostics.shortest_cooldown_ms) {
            (Some(previous), Some(current)) => Some(previous.min(current)),
            (Some(previous), None) => Some(previous),
            (None, current) => current,
        };
        selection
            .insert("shortest_remaining_ms".to_string(), shortest.map_or(Value::Null, Value::from));
        merge_routing_diagnostics_json(
            meta,
            &json!({"codex_cooldown_selection": selection}).to_string(),
        );
    }
}

fn capture_codex_route_rejection(meta: &mut ProviderUsageMetadata, reason: &str) {
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut reasons = diagnostics
        .remove("codex_route_rejections")
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|value| value.as_str().map(ToString::to_string))
        .collect::<std::collections::BTreeSet<_>>();
    reasons.insert(reason.to_string());
    diagnostics.insert(
        "codex_route_rejections".to_string(),
        Value::Array(reasons.into_iter().map(Value::String).collect()),
    );
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
}

fn capture_codex_local_rpm_rejection(
    meta: &mut ProviderUsageMetadata,
    rejection: RpmLimitRejection,
) {
    capture_codex_route_rejection(meta, "account_rpm_limit");
    merge_routing_diagnostics_json(
        meta,
        &json!({
            "codex_local_rpm": {
                "limit": rejection.limit,
                "observed": rejection.observed,
                "retry_after_ms": rejection.retry_after.as_millis().min(u128::from(u64::MAX)) as u64,
                "scope": "account_rpm_identity",
            }
        })
        .to_string(),
    );
}

fn is_codex_upstream_quota(error: &CodexClassifiedUpstreamError) -> bool {
    error.class == CodexUpstreamErrorClass::QuotaExceeded || error.limit_id.is_some()
}

fn single_resolved_limit_id(
    routes: &[ProviderCodexRoute],
    limit_ids_by_account: &HashMap<String, String>,
) -> Option<String> {
    let first = limit_ids_by_account.get(&routes.first()?.account_name)?;
    routes
        .iter()
        .all(|route| limit_ids_by_account.get(&route.account_name) == Some(first))
        .then(|| first.clone())
}

#[derive(Debug, Clone, Copy)]
enum CodexCooldownScope {
    Account,
    ModelLimit,
}

impl CodexCooldownScope {
    fn as_str(self) -> &'static str {
        match self {
            Self::Account => "account",
            Self::ModelLimit => "model_limit",
        }
    }
}

fn capture_codex_cooldown_event(
    meta: &mut ProviderUsageMetadata,
    account_name: &str,
    model: Option<&str>,
    error: &CodexClassifiedUpstreamError,
    cooldown: Duration,
    scope: CodexCooldownScope,
) {
    let mut event = json!({
        "source": "upstream",
        "status": error.status.as_u16(),
        "reason": error.class.as_str(),
        "scope": scope.as_str(),
        "account_name": account_name,
        "model": model,
        "cooldown_ms": cooldown.as_millis().min(u128::from(u64::MAX)) as u64,
        "disposition": "failover_with_cooldown",
    });
    if let Some(object) = event.as_object_mut() {
        if let Some(limit_id) = error.limit_id.as_deref() {
            object.insert("limit_id".to_string(), json!(limit_id));
        }
        if let Some(limit_name) = error.limit_name.as_deref() {
            object.insert("limit_name".to_string(), json!(limit_name));
        }
        if let Some(retry_after) = error.retry_after {
            object.insert(
                "retry_after_ms".to_string(),
                json!(retry_after.as_millis().min(u128::from(u64::MAX)) as u64),
            );
        }
    }
    append_routing_diagnostic_event(meta, "codex_cooldown_events", event);
}

fn mark_codex_disposition_cooldown(
    cooldowns: &CodexAccountCooldowns,
    account_name: &str,
    upstream_model: Option<&str>,
    error: &CodexClassifiedUpstreamError,
    fallback: Duration,
) -> CodexCooldownScope {
    if error.class == CodexUpstreamErrorClass::QuotaExceeded || error.limit_id.is_some() {
        let cooldown = codex_quota_cooldown(error, fallback);
        if let (Some(upstream_model), Some(limit_id)) = (upstream_model, error.limit_id.as_deref())
        {
            cooldowns.learn_limit(account_name, upstream_model, limit_id);
            cooldowns.mark_limit_cooldown(account_name, limit_id, cooldown);
            return CodexCooldownScope::ModelLimit;
        } else {
            cooldowns.mark_account_cooldown(account_name, cooldown);
        }
        return CodexCooldownScope::Account;
    }
    cooldowns.mark_account_cooldown(account_name, fallback);
    CodexCooldownScope::Account
}

fn effective_codex_disposition_cooldown(
    error: &CodexClassifiedUpstreamError,
    disposition_cooldown: Duration,
    configured_upstream_error_cooldown: Duration,
) -> Duration {
    if error.class == CodexUpstreamErrorClass::ServerOverloaded {
        configured_upstream_error_cooldown
    } else {
        disposition_cooldown
    }
}

fn maybe_mark_codex_disposition_cooldown(
    cooldowns: &CodexAccountCooldowns,
    account_name: &str,
    upstream_model: Option<&str>,
    error: &CodexClassifiedUpstreamError,
    configured_upstream_error_cooldown: Duration,
    meta: &mut ProviderUsageMetadata,
) {
    if let CodexErrorDisposition::FailoverWithCooldown {
        cooldown,
    } = codex_error_disposition(error)
    {
        let cooldown = effective_codex_disposition_cooldown(
            error,
            cooldown,
            configured_upstream_error_cooldown,
        );
        let scope = mark_codex_disposition_cooldown(
            cooldowns,
            account_name,
            upstream_model,
            error,
            cooldown,
        );
        capture_codex_cooldown_event(meta, account_name, upstream_model, error, cooldown, scope);
    }
}

fn codex_quota_cooldown(error: &CodexClassifiedUpstreamError, fallback: Duration) -> Duration {
    let now_seconds = now_millis().max(0) as u64 / 1_000;
    let exhausted_reset = [
        (error.primary_used_percent, error.primary_reset_at),
        (error.secondary_used_percent, error.secondary_reset_at),
    ]
    .into_iter()
    .filter(|(used_percent, _)| used_percent.is_some_and(|value| value >= 100.0))
    .filter_map(|(_, reset_at)| reset_at)
    .filter_map(|reset_at| u64::try_from(reset_at).ok())
    .filter(|reset_at| *reset_at > now_seconds)
    .max();
    exhausted_reset
        .map(|reset_at| Duration::from_secs(reset_at - now_seconds))
        .or(error.retry_after)
        .unwrap_or(fallback)
}

/// Result of adapting a 2xx upstream response. A success (or a non-recoverable
/// error that belongs on the client) is `Responded`; a recoverable failure that
/// was detected *before any byte reached the client* (an SSE preflight failure)
/// is `Failover`, handing the context back so the dispatch loop can try another
/// account exactly like the non-2xx error path does.
enum CodexUpstreamOutcome {
    Responded(Response),
    Failover { error: CodexClassifiedUpstreamError, ctx: Box<CodexStreamContext> },
}

struct CodexPreflightEvent {
    event: SseEvent,
    chunks: Vec<Bytes>,
}

fn codex_usage_pre_subtraction_tokens(meta: &ProviderUsageMetadata) -> u64 {
    meta.routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get("codex_usage_pre_subtraction").cloned())
        .and_then(|value| value.get("configured_tokens").and_then(Value::as_u64))
        .filter(|tokens| *tokens > 0)
        .unwrap_or(0)
}

/// What the dispatch loop should do with an adapted upstream outcome.
enum CodexLoopStep {
    Respond(Response),
    Surface {
        error: CodexClassifiedUpstreamError,
        ctx: Box<CodexStreamContext>,
    },
    Retry {
        usage_meta: Box<ProviderUsageMetadata>,
        key_permit: LimitPermit,
        upstream_rate_limit: Option<CodexClassifiedUpstreamError>,
    },
}

/// Applies the same disposition-driven cooldown + failover policy used by the
/// non-2xx path to an in-stream failure surfaced via [`CodexUpstreamOutcome`].
/// Returns `Retry` (caller restores `usage_meta`/`key_permit` and continues the
/// loop) when another account can be tried, otherwise the response to return.
fn classify_codex_upstream_outcome(
    outcome: CodexUpstreamOutcome,
    routes: &[ProviderCodexRoute],
    failed_accounts: &mut HashSet<String>,
    account_attempt_limit: usize,
    attempt_count: usize,
    configured_upstream_error_cooldown: Duration,
) -> CodexLoopStep {
    let (error, mut ctx) = match outcome {
        CodexUpstreamOutcome::Responded(response) => return CodexLoopStep::Respond(response),
        CodexUpstreamOutcome::Failover {
            error,
            ctx,
        } => (error, ctx),
    };
    if is_codex_upstream_quota(&error) {
        capture_codex_route_rejection(&mut ctx.usage_meta, "upstream_quota");
    }
    let disposition = codex_error_disposition(&error);
    let account_name = ctx.route.account_name.clone();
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
            let scope = mark_codex_disposition_cooldown(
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
                cooldown,
                scope,
            );
        },
        CodexErrorDisposition::Failover => {},
    }
    if !matches!(disposition, CodexErrorDisposition::ReturnToClient { .. })
        && attempt_count < account_attempt_limit
        && has_codex_failover_candidate(routes, failed_accounts, &account_name)
    {
        exclude_codex_rpm_identity(routes, failed_accounts, &ctx.route.rpm_identity);
        let upstream_rate_limit =
            (error.status == StatusCode::TOO_MANY_REQUESTS).then(|| error.clone());
        let CodexStreamContext {
            permits,
            mut usage_meta,
            ..
        } = *ctx;
        usage_meta.mark_failover();
        let mut permits = permits.into_iter();
        let key_permit = permits
            .next()
            .expect("codex key permit should be first in the stream context permits");
        // The account permit (next item) is dropped here, releasing the slot
        // before the loop selects another account.
        return CodexLoopStep::Retry {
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

async fn adapt_codex_upstream_response(
    response: reqwest::Response,
    ctx: CodexUpstreamResponseContext,
) -> CodexUpstreamOutcome {
    let CodexUpstreamResponseContext {
        prepared,
        key,
        route,
        control_store,
        codex_session_rejection,
        moderation_gate,
        codex_account_cooldowns,
        affinity_config,
        upstream_error_cooldown,
        codex_affinity_id,
        permits,
        mut usage_meta,
    } = ctx;
    let status = response.status();
    let upstream_headers = response.headers().clone();
    let content_type = upstream_headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let has_event_stream_content_type =
        status.is_success() && content_type.contains("text/event-stream");
    let expects_stream_response =
        status.is_success() && (has_event_stream_content_type || prepared.wants_stream);

    if status.is_success()
        && !prepared.wants_stream
        && (has_event_stream_content_type || prepared.force_upstream_stream)
    {
        let bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(_) => {
                return CodexUpstreamOutcome::Responded(
                    (StatusCode::BAD_GATEWAY, "codex upstream response read failed")
                        .into_response(),
                );
            },
        };
        if !has_event_stream_content_type && serde_json::from_slice::<Value>(&bytes).is_ok() {
            return adapt_codex_upstream_response_from_parts(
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
                    codex_session_rejection,
                    moderation_gate,
                    codex_account_cooldowns,
                    affinity_config,
                    upstream_error_cooldown,
                    codex_affinity_id,
                    permits,
                    usage_meta,
                },
            )
            .await;
        }
        let completed = match completed_response_from_sse_bytes(&bytes) {
            Ok(value) => value,
            Err(err) => {
                let classified_error = err
                    .body
                    .as_deref()
                    .map(|body| {
                        classify_codex_upstream_failure(
                            err.status,
                            &upstream_headers,
                            Bytes::copy_from_slice(body.as_bytes()),
                        )
                    })
                    .unwrap_or_else(|| CodexClassifiedUpstreamError {
                        class: CodexUpstreamErrorClass::Stream,
                        status: err.status,
                        message: err.message.clone(),
                        body: Bytes::new(),
                        machine_code: None,
                        limit_id: None,
                        limit_name: None,
                        primary_used_percent: None,
                        primary_reset_at: None,
                        secondary_used_percent: None,
                        secondary_reset_at: None,
                        retry_after: None,
                    });
                tracing::error!(
                    endpoint = %prepared.original_path,
                    status = %codex_status_for_error_class(err.status, classified_error.class),
                    error_class = %classified_error.class.as_str(),
                    message = %classified_error.message,
                    "codex forced-SSE upstream request failed before response.completed"
                );
                return CodexUpstreamOutcome::Failover {
                    error: classified_error,
                    ctx: Box::new(CodexStreamContext {
                        prepared,
                        key,
                        route,
                        control_store,
                        codex_session_rejection,
                        moderation_gate,
                        codex_account_cooldowns,
                        affinity_config,
                        upstream_error_cooldown,
                        codex_affinity_id,
                        permits,
                        usage_meta,
                    }),
                };
            },
        };
        usage_meta.mark_post_headers_body();
        usage_meta.mark_stream_finish();
        let mut completed_response = rewrite_json_value_model_alias(
            completed.response,
            prepared.model.as_deref(),
            prepared.client_visible_model.as_deref(),
        );
        let pre_subtraction_tokens = codex_usage_pre_subtraction_tokens(&usage_meta);
        let pre_subtracted_tokens =
            subtract_openai_usage_in_value(&mut completed_response, pre_subtraction_tokens);
        if pre_subtracted_tokens > 0 {
            merge_routing_diagnostics_json(
                &mut usage_meta,
                &json!({
                    "codex_usage_pre_subtraction": {
                        "applied_tokens": pre_subtracted_tokens,
                    }
                })
                .to_string(),
            );
        }
        let adapted = adapt_completed_response_json(
            completed_response,
            prepared.response_adapter,
            Some(&prepared.tool_name_restore_map),
        );
        super::structured_review::capture_review_usage_decision(&mut usage_meta, &adapted);
        let body = match serde_json::to_vec(&adapted) {
            Ok(body) => body,
            Err(_) => {
                return CodexUpstreamOutcome::Responded(
                    (StatusCode::BAD_GATEWAY, "codex upstream response adaptation failed")
                        .into_response(),
                )
            },
        };
        if let Err(err) = record_codex_usage(
            control_store.as_ref(),
            &key,
            &prepared,
            status,
            &route,
            completed.usage.unwrap_or_else(missing_codex_usage),
            &usage_meta,
        )
        .await
        {
            return CodexUpstreamOutcome::Responded(
                (StatusCode::INTERNAL_SERVER_ERROR, format!("failed to record codex usage: {err}"))
                    .into_response(),
            );
        }
        let builder = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CACHE_CONTROL, "no-store");
        return CodexUpstreamOutcome::Responded(
            apply_upstream_response_headers(builder, &upstream_headers)
                .body(Body::from(body))
                .unwrap_or_else(|_| {
                    (StatusCode::BAD_GATEWAY, "codex upstream response build failed")
                        .into_response()
                }),
        );
    }

    if expects_stream_response {
        capture_codex_prepared_request_json(&mut usage_meta, &prepared);
        let prepared = strip_codex_stream_request_bodies(prepared);
        return stream_codex_upstream_response(
            response,
            status,
            upstream_headers,
            content_type,
            CodexStreamContext {
                prepared,
                key,
                route,
                control_store,
                codex_session_rejection,
                moderation_gate,
                codex_account_cooldowns,
                affinity_config,
                upstream_error_cooldown,
                codex_affinity_id,
                permits,
                usage_meta,
            },
        )
        .await;
    }

    let bytes = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(_) => {
            return CodexUpstreamOutcome::Responded(
                (StatusCode::BAD_GATEWAY, "codex upstream response read failed").into_response(),
            );
        },
    };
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
            codex_session_rejection,
            moderation_gate,
            codex_account_cooldowns,
            affinity_config,
            upstream_error_cooldown,
            codex_affinity_id,
            permits,
            usage_meta,
        },
    )
    .await
}
async fn adapt_codex_upstream_response_from_parts(
    parts: CodexUpstreamResponseParts,
    ctx: CodexCompletedResponseContext,
) -> CodexUpstreamOutcome {
    let CodexUpstreamResponseParts {
        status,
        upstream_headers,
        content_type,
        bytes,
    } = parts;
    let CodexCompletedResponseContext {
        prepared,
        key,
        route,
        control_store,
        codex_session_rejection,
        moderation_gate,
        codex_account_cooldowns,
        affinity_config,
        upstream_error_cooldown,
        codex_affinity_id,
        permits: _permits,
        mut usage_meta,
    } = ctx;
    usage_meta.mark_post_headers_body();
    usage_meta.mark_stream_finish();
    let effective_success_bytes = &bytes;
    let success_error = status
        .is_success()
        .then(|| classify_codex_success_error_body(status, &upstream_headers, &bytes))
        .flatten();
    let non_success_error = (!status.is_success())
        .then(|| classify_codex_upstream_failure(status, &upstream_headers, bytes.clone()));
    if let Some(error) = success_error.as_ref() {
        if !matches!(codex_error_disposition(error), CodexErrorDisposition::ReturnToClient { .. }) {
            return CodexUpstreamOutcome::Failover {
                error: error.clone(),
                ctx: Box::new(CodexStreamContext {
                    prepared,
                    key,
                    route,
                    control_store,
                    codex_session_rejection,
                    moderation_gate,
                    codex_account_cooldowns,
                    affinity_config,
                    upstream_error_cooldown,
                    codex_affinity_id,
                    permits: _permits,
                    usage_meta,
                }),
            };
        }
    }
    let policy_review_id = success_error
        .as_ref()
        .or(non_success_error.as_ref())
        .and_then(|error| {
            maybe_record_codex_upstream_policy_ban(
                &moderation_gate,
                &key,
                &prepared,
                &usage_meta,
                error,
            )
        });
    let effective_status = success_error
        .as_ref()
        .map(|error| codex_status_for_error_class(error.status, error.class))
        .unwrap_or(status);
    let usage = if status.is_success() && success_error.is_none() {
        extract_usage_from_bytes(effective_success_bytes).unwrap_or_else(missing_codex_usage)
    } else {
        capture_error_bytes(&mut usage_meta, &bytes);
        missing_codex_usage()
    };
    if let Some(error) = success_error.as_ref() {
        maybe_mark_codex_disposition_cooldown(
            codex_account_cooldowns.as_ref(),
            &route.account_name,
            prepared.model.as_deref(),
            error,
            upstream_error_cooldown,
            &mut usage_meta,
        );
        maybe_remember_codex_session_rejection(
            codex_session_rejection.as_ref(),
            route.codex_strict_session_rejection_enabled,
            codex_affinity_id.as_ref(),
            error,
            &route.account_name,
            &affinity_config,
        );
        capture_error_message(&mut usage_meta, &error.message);
        capture_codex_error_classification(&mut usage_meta, error);
    } else if let Some(error) = non_success_error.as_ref() {
        capture_error_message(&mut usage_meta, &error.message);
        capture_codex_error_classification(&mut usage_meta, error);
    }
    if status.is_success() {
        if let Ok(response) = serde_json::from_slice::<Value>(effective_success_bytes) {
            super::structured_review::capture_review_usage_decision(&mut usage_meta, &response);
        }
    }
    let client_success_bytes = if status.is_success() {
        let pre_subtraction_tokens = codex_usage_pre_subtraction_tokens(&usage_meta);
        match serde_json::from_slice::<Value>(effective_success_bytes) {
            Ok(mut response) => {
                let applied = subtract_openai_usage_in_value(&mut response, pre_subtraction_tokens);
                if applied > 0 {
                    merge_routing_diagnostics_json(
                        &mut usage_meta,
                        &json!({
                            "codex_usage_pre_subtraction": {
                                "applied_tokens": applied,
                            }
                        })
                        .to_string(),
                    );
                }
                serde_json::to_vec(&response).unwrap_or_else(|_| effective_success_bytes.to_vec())
            },
            Err(_) => effective_success_bytes.to_vec(),
        }
    } else {
        bytes.to_vec()
    };
    if let Err(err) = record_codex_usage(
        control_store.as_ref(),
        &key,
        &prepared,
        effective_status,
        &route,
        usage,
        &usage_meta,
    )
    .await
    {
        return CodexUpstreamOutcome::Responded(
            (StatusCode::INTERNAL_SERVER_ERROR, format!("failed to record codex usage: {err}"))
                .into_response(),
        );
    }
    if let Some(error) = success_error.as_ref() {
        let message = codex_policy_message(&error.message, policy_review_id.as_deref());
        return CodexUpstreamOutcome::Responded(codex_surface_error_response_with_code(
            &prepared.original_path,
            effective_status,
            &message,
            error.surface_error_code(),
        ));
    }
    if let (Some(error), Some(review_id)) =
        (non_success_error.as_ref(), policy_review_id.as_deref())
    {
        let message = codex_policy_message(&error.message, Some(review_id));
        return CodexUpstreamOutcome::Responded(codex_surface_error_response_with_code(
            &prepared.original_path,
            effective_status,
            &message,
            error.surface_error_code(),
        ));
    }
    if !status.is_success()
        && prepared.response_adapter == GatewayResponseAdapter::AnthropicMessages
    {
        let message = summarize_error_bytes(&bytes);
        let body = json!({
            "error": {
                "type": codex_error_type_for_status(status),
                "message": message,
            }
        });
        let builder = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CACHE_CONTROL, "no-store");
        return CodexUpstreamOutcome::Responded(
            apply_upstream_response_headers(builder, &upstream_headers)
                .body(Body::from(body.to_string()))
                .unwrap_or_else(|_| {
                    (StatusCode::BAD_GATEWAY, "codex upstream response build failed")
                        .into_response()
                }),
        );
    }
    let response_content_type =
        if status.is_success() && prepared.response_adapter != GatewayResponseAdapter::Responses {
            "application/json"
        } else {
            &content_type
        };
    let response_body = if status.is_success() {
        match prepared.response_adapter {
            GatewayResponseAdapter::Responses => {
                if let Some(body) = rewrite_json_response_model_alias(
                    &client_success_bytes,
                    prepared.model.as_deref(),
                    prepared.client_visible_model.as_deref(),
                ) {
                    Body::from(body)
                } else {
                    Body::from(bytes)
                }
            },
            GatewayResponseAdapter::ChatCompletions => {
                match convert_json_response_to_chat_completion(
                    &client_success_bytes,
                    Some(&prepared.tool_name_restore_map),
                    prepared.model.as_deref(),
                    prepared.client_visible_model.as_deref(),
                ) {
                    Ok(body) => Body::from(body),
                    Err(err) => {
                        return CodexUpstreamOutcome::Responded(
                            (StatusCode::BAD_GATEWAY, err).into_response(),
                        )
                    },
                }
            },
            GatewayResponseAdapter::AnthropicMessages => {
                match convert_json_response_to_anthropic_message(
                    &client_success_bytes,
                    Some(&prepared.tool_name_restore_map),
                    prepared.model.as_deref(),
                    prepared.client_visible_model.as_deref(),
                ) {
                    Ok(body) => Body::from(body),
                    Err(err) => {
                        return CodexUpstreamOutcome::Responded(
                            (StatusCode::BAD_GATEWAY, err).into_response(),
                        )
                    },
                }
            },
        }
    } else if let Some(body) = rewrite_json_response_model_alias(
        &bytes,
        prepared.model.as_deref(),
        prepared.client_visible_model.as_deref(),
    ) {
        Body::from(body)
    } else {
        Body::from(bytes)
    };
    let builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, response_content_type)
        .header(header::CACHE_CONTROL, "no-store");
    CodexUpstreamOutcome::Responded(
        apply_upstream_response_headers(builder, &upstream_headers)
            .body(response_body)
            .unwrap_or_else(|_| {
                (StatusCode::BAD_GATEWAY, "codex upstream response build failed").into_response()
            }),
    )
}
fn codex_message_indicates_usage_limit(message: &str) -> bool {
    let normalized = message.to_ascii_lowercase();
    normalized.contains("usage limit")
        || normalized.contains("insufficient_quota")
        || normalized.contains("quota_exceeded")
        || normalized.contains("quota exceeded")
}
pub fn codex_status_from_error_json_value(value: &Value) -> Option<StatusCode> {
    for pointer in ["/error/status", "/status", "/response/error/status"] {
        if let Some(status) = value.pointer(pointer).and_then(Value::as_u64) {
            if let Ok(status) = u16::try_from(status) {
                if let Ok(status) = StatusCode::from_u16(status) {
                    return Some(status);
                }
            }
        }
    }

    for pointer in ["/error/code", "/code", "/response/error/code"] {
        match value.pointer(pointer).and_then(Value::as_str) {
            Some("invalid_api_key") => return Some(StatusCode::UNAUTHORIZED),
            Some("insufficient_quota" | "quota_exceeded" | "rate_limit_exceeded") => {
                return Some(StatusCode::TOO_MANY_REQUESTS)
            },
            Some("bad_gateway") => return Some(StatusCode::BAD_GATEWAY),
            _ => {},
        }
    }

    for pointer in ["/error/type", "/type", "/response/error/type"] {
        match value.pointer(pointer).and_then(Value::as_str) {
            Some("invalid_request_error") => return Some(StatusCode::BAD_REQUEST),
            Some("authentication_error") => return Some(StatusCode::UNAUTHORIZED),
            Some("permission_error") => return Some(StatusCode::FORBIDDEN),
            Some("not_found_error") => return Some(StatusCode::NOT_FOUND),
            Some("rate_limit_error") => return Some(StatusCode::TOO_MANY_REQUESTS),
            Some("api_error") => return Some(StatusCode::BAD_GATEWAY),
            _ => {},
        }
    }

    if extract_error_message_from_json_value(value)
        .as_deref()
        .is_some_and(codex_message_indicates_usage_limit)
    {
        return Some(StatusCode::TOO_MANY_REQUESTS);
    }

    None
}

/// Upper bound on how many leading SSE events the dispatcher buffers while
/// waiting for the first client-visible chunk. Codex normally emits only a
/// couple of lifecycle events (`response.created`, `response.in_progress`)
/// before content, so 16 leaves ample headroom while bounding the buffer — and
/// the time-to-first-byte — if an upstream only ever emits lifecycle events.
const CODEX_STREAM_PREFLIGHT_MAX_EVENTS: usize = 16;
/// Committing lifecycle events immediately prevents failover when the upstream
/// follows its normal `response.created`/`response.in_progress` prefix with an
/// error. Keep the canonical two-event prefix buffered and decide on the first
/// substantive event instead.
const CODEX_STREAM_PREFLIGHT_LIFECYCLE_EVENTS: usize = 2;
/// Companion byte cap for [`CODEX_STREAM_PREFLIGHT_MAX_EVENTS`]: stop buffering
/// preflight events once their combined wire + encoded size reaches this, so a
/// burst of large lifecycle payloads cannot grow the preflight buffer
/// unbounded.
const CODEX_STREAM_PREFLIGHT_MAX_BYTES: usize = 64 * 1024;

fn is_codex_responses_lifecycle_event(event: &SseEvent) -> bool {
    if matches!(event.event.trim(), "response.created" | "response.in_progress") {
        return true;
    }
    serde_json::from_str::<Value>(&event.data)
        .ok()
        .is_some_and(|value| {
            matches!(
                value.get("type").and_then(Value::as_str),
                Some("response.created" | "response.in_progress")
            )
        })
}

fn codex_stream_protocol_error(
    status: StatusCode,
    message: impl Into<String>,
) -> CodexClassifiedUpstreamError {
    CodexClassifiedUpstreamError {
        class: CodexUpstreamErrorClass::Stream,
        status,
        message: message.into(),
        body: Bytes::new(),
        machine_code: None,
        limit_id: None,
        limit_name: None,
        primary_used_percent: None,
        primary_reset_at: None,
        secondary_used_percent: None,
        secondary_reset_at: None,
        retry_after: None,
    }
}

/// Adapt one upstream Codex SSE event into the client-visible byte chunks for
/// the active response protocol.
///
/// Shared by the preflight buffering loop and the main streaming loop so the
/// two paths cannot diverge in how an event is encoded. Returns an empty vec
/// for events that produce no downstream bytes (e.g. lifecycle events under the
/// chat/Anthropic adapters); `chat_metadata`/`anthropic_metadata` are threaded
/// through so streaming state stays continuous across the preflight -> stream
/// boundary.
fn adapt_codex_event_to_client_chunks(
    response_adapter: GatewayResponseAdapter,
    event: &SseEvent,
    prepared: &llm_access_codex::types::PreparedGatewayRequest,
    chat_metadata: &mut ChatStreamMetadata,
    anthropic_metadata: &mut AnthropicStreamMetadata,
    pre_subtraction_tokens: u64,
) -> Vec<Bytes> {
    let adjusted_event = if pre_subtraction_tokens > 0 && is_terminal_usage_event(event) {
        match serde_json::from_str::<Value>(&event.data) {
            Ok(mut value) => {
                if subtract_openai_usage_in_value(&mut value, pre_subtraction_tokens) > 0 {
                    SseEvent {
                        event: event.event.clone(),
                        data: serde_json::to_string(&value).unwrap_or_else(|_| event.data.clone()),
                        id: event.id.clone(),
                        retry: event.retry,
                    }
                } else {
                    event.clone()
                }
            },
            Err(_) => event.clone(),
        }
    } else {
        event.clone()
    };
    let event = &adjusted_event;
    match response_adapter {
        GatewayResponseAdapter::Responses => vec![encode_sse_event_with_model_alias(
            event,
            prepared.model.as_deref(),
            prepared.client_visible_model.as_deref(),
        )],
        GatewayResponseAdapter::ChatCompletions => convert_response_event_to_chat_chunk(
            event,
            Some(&prepared.tool_name_restore_map),
            chat_metadata,
            prepared.model.as_deref(),
            prepared.client_visible_model.as_deref(),
        )
        .map(|chunk| vec![encode_json_sse_chunk(&chunk)])
        .unwrap_or_default(),
        GatewayResponseAdapter::AnthropicMessages => {
            convert_response_event_to_anthropic_sse_chunks(
                event,
                Some(&prepared.tool_name_restore_map),
                anthropic_metadata,
                prepared.model.as_deref(),
                prepared.client_visible_model.as_deref(),
            )
        },
    }
}

async fn stream_codex_upstream_response(
    response: reqwest::Response,
    status: StatusCode,
    upstream_headers: reqwest::header::HeaderMap,
    content_type: String,
    ctx: CodexStreamContext,
) -> CodexUpstreamOutcome {
    let response_adapter = ctx.prepared.response_adapter;
    let mut events = response
        .bytes_stream()
        .map_err(std::io::Error::other)
        .eventsource();
    let mut preflight_events = Vec::new();
    let mut preflight_bytes = 0usize;
    let mut chat_metadata = ChatStreamMetadata::default();
    let mut anthropic_metadata = AnthropicStreamMetadata::default();
    let pre_subtraction_tokens = codex_usage_pre_subtraction_tokens(&ctx.usage_meta);
    loop {
        let event = match events.next().await {
            Some(Ok(event)) => event,
            Some(Err(err)) => {
                let error = codex_stream_protocol_error(
                    StatusCode::BAD_GATEWAY,
                    format!("failed to parse codex upstream SSE event: {err}"),
                );
                return CodexUpstreamOutcome::Failover {
                    error,
                    ctx: Box::new(ctx),
                };
            },
            None => break,
        };
        if let Some(error) = classify_codex_sse_event_failure(
            status,
            &upstream_headers,
            Some(event.event.as_str()),
            &event.data,
        ) {
            return CodexUpstreamOutcome::Failover {
                error,
                ctx: Box::new(ctx),
            };
        }
        let chunks = adapt_codex_event_to_client_chunks(
            response_adapter,
            &event,
            &ctx.prepared,
            &mut chat_metadata,
            &mut anthropic_metadata,
            pre_subtraction_tokens,
        );
        let has_client_chunk = !chunks.is_empty();
        preflight_bytes = preflight_bytes
            .saturating_add(event.event.len())
            .saturating_add(event.data.len())
            .saturating_add(chunks.iter().map(|chunk| chunk.len()).sum::<usize>());
        preflight_events.push(CodexPreflightEvent {
            event,
            chunks,
        });
        let buffer_initial_lifecycle = preflight_events.len()
            <= CODEX_STREAM_PREFLIGHT_LIFECYCLE_EVENTS
            && preflight_events
                .last()
                .is_some_and(|preflight| is_codex_responses_lifecycle_event(&preflight.event));
        if !buffer_initial_lifecycle
            && (has_client_chunk
                || preflight_events.len() >= CODEX_STREAM_PREFLIGHT_MAX_EVENTS
                || preflight_bytes >= CODEX_STREAM_PREFLIGHT_MAX_BYTES)
        {
            break;
        }
    }
    let failure_headers = upstream_headers.clone();
    let body_stream = stream! {
        let CodexStreamContext {
            prepared,
            key,
            route,
            control_store,
            codex_session_rejection,
            moderation_gate,
        codex_account_cooldowns,
        affinity_config,
        upstream_error_cooldown,
        codex_affinity_id,
            permits,
            usage_meta,
        } = ctx;
        let _permits = permits;
        let mut chat_metadata = chat_metadata;
        let mut anthropic_metadata = anthropic_metadata;
        let mut guard = CodexStreamRecordGuard {
            prepared,
            key,
            route,
            control_store,
            affinity_config,
            status,
            usage_meta,
            usage_collector: SseUsageCollector::default(),
            state: StreamRecordState::Pending,
            record_committed: false,
        };
        for preflight in preflight_events {
            guard.usage_collector.observe_event(&preflight.event);
            for bytes in preflight.chunks {
                guard.observe_chunk(&bytes, Some(preflight.event.event.as_str()));
                yield Ok::<Bytes, std::io::Error>(bytes);
            }
        }
        loop {
            let event = events.next().await;
            let Some(event) = event else {
                break;
            };
            match event {
                Ok(event) => {
                    if let Some(error) = classify_codex_sse_event_failure(
                        status,
                        &failure_headers,
                        Some(event.event.as_str()),
                        &event.data,
                    ) {
                        maybe_mark_codex_disposition_cooldown(
                            codex_account_cooldowns.as_ref(),
                            &guard.route.account_name,
                            guard.prepared.model.as_deref(),
                            &error,
                            upstream_error_cooldown,
                            &mut guard.usage_meta,
                        );
                        let effective_status =
                            codex_status_for_error_class(error.status, error.class);
                        guard.mark_upstream_failure(
                            effective_status,
                            &error.message,
                            &error.body,
                        );
                        capture_codex_error_classification(&mut guard.usage_meta, &error);
                        maybe_remember_codex_session_rejection(
                            codex_session_rejection.as_ref(),
                            guard.route.codex_strict_session_rejection_enabled,
                            codex_affinity_id.as_ref(),
                            &error,
                            &guard.route.account_name,
                            &guard.affinity_config,
                        );
                        let policy_review_id = maybe_record_codex_upstream_policy_ban(
                            &moderation_gate,
                            &guard.key,
                            &guard.prepared,
                            &guard.usage_meta,
                            &error,
                        );
                        tracing::warn!(
                            key_id = %guard.key.key_id,
                            account = %guard.route.account_name,
                            status = %effective_status.as_u16(),
                            error_class = %error.class.as_str(),
                            "codex stream upstream failure detected after downstream write started"
                        );
                        let mut surfaced_error = error.clone();
                        surfaced_error.message = codex_policy_message(
                            &surfaced_error.message,
                            policy_review_id.as_deref(),
                        );
                        let failure_chunks = codex_stream_failure_chunks(
                            response_adapter,
                            &guard.prepared.original_path,
                            effective_status,
                            &surfaced_error,
                        );
                        for bytes in failure_chunks {
                            guard.observe_chunk(&bytes, Some("error"));
                            yield Ok::<Bytes, std::io::Error>(bytes);
                        }
                        return;
                    }
                    guard.usage_collector.observe_event(&event);
                    let chunks = adapt_codex_event_to_client_chunks(
                        response_adapter,
                        &event,
                        &guard.prepared,
                        &mut chat_metadata,
                        &mut anthropic_metadata,
                        pre_subtraction_tokens,
                    );
                    for bytes in chunks {
                        guard.observe_chunk(&bytes, Some(event.event.as_str()));
                        yield Ok::<Bytes, std::io::Error>(bytes);
                    }
                },
                Err(err) => {
                    let error = codex_stream_protocol_error(
                        StatusCode::BAD_GATEWAY,
                        format!("failed to parse codex upstream SSE event: {err}"),
                    );
                    let effective_status =
                        codex_status_for_error_class(error.status, error.class);
                    guard.mark_upstream_failure(
                        effective_status,
                        &error.message,
                        &error.body,
                    );
                    capture_codex_error_classification(&mut guard.usage_meta, &error);
                    tracing::warn!(
                        key_id = %guard.key.key_id,
                        account = %guard.route.account_name,
                        status = %effective_status.as_u16(),
                        error_class = %error.class.as_str(),
                        error_message = %error.message,
                        "codex stream parse failure detected after downstream write started"
                    );
                    for bytes in codex_stream_failure_chunks(
                        response_adapter,
                        &guard.prepared.original_path,
                        effective_status,
                        &error,
                    ) {
                        guard.observe_chunk(&bytes, Some("error"));
                        yield Ok::<Bytes, std::io::Error>(bytes);
                    }
                    return;
                },
            }
        }
        if !guard.usage_collector.completed_cleanly() {
            let error = codex_stream_protocol_error(
                status,
                "codex upstream stream closed before response.completed",
            );
            let effective_status = codex_status_for_error_class(error.status, error.class);
            guard.mark_upstream_failure(effective_status, &error.message, &error.body);
            capture_codex_error_classification(&mut guard.usage_meta, &error);
            tracing::warn!(
                key_id = %guard.key.key_id,
                account = %guard.route.account_name,
                status = %effective_status.as_u16(),
                error_class = %error.class.as_str(),
                error_message = %error.message,
                "codex stream closed before terminal response event"
            );
            for bytes in codex_stream_failure_chunks(
                response_adapter,
                &guard.prepared.original_path,
                effective_status,
                &error,
            ) {
                guard.observe_chunk(&bytes, Some("error"));
                yield Ok::<Bytes, std::io::Error>(bytes);
            }
            return;
        }
        if response_adapter == GatewayResponseAdapter::ChatCompletions {
            let bytes = Bytes::from_static(b"data: [DONE]\n\n");
            guard.observe_chunk(&bytes, Some("done"));
            yield Ok::<Bytes, std::io::Error>(bytes);
        }
        guard.finish_success().await;
    };
    let response_content_type = if response_adapter != GatewayResponseAdapter::Responses {
        "text/event-stream"
    } else {
        content_type.as_str()
    };
    let builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, response_content_type)
        .header(header::CACHE_CONTROL, "no-store");
    CodexUpstreamOutcome::Responded(
        apply_upstream_response_headers(builder, &upstream_headers)
            .body(Body::from_stream(body_stream))
            .unwrap_or_else(|_| {
                (StatusCode::BAD_GATEWAY, "codex upstream stream response build failed")
                    .into_response()
            }),
    )
}

async fn record_codex_stream_preflight_failure(
    error: CodexClassifiedUpstreamError,
    ctx: CodexStreamContext,
) -> Response {
    let CodexStreamContext {
        prepared,
        key,
        route,
        control_store,
        codex_session_rejection,
        moderation_gate,
        codex_account_cooldowns: _codex_account_cooldowns,
        affinity_config,
        upstream_error_cooldown: _upstream_error_cooldown,
        codex_affinity_id,
        permits,
        mut usage_meta,
    } = ctx;
    let _permits = permits;
    let effective_status = codex_status_for_error_class(error.status, error.class);
    usage_meta.mark_post_headers_body();
    usage_meta.mark_stream_finish();
    capture_codex_prepared_request_json(&mut usage_meta, &prepared);
    if error.body.is_empty() {
        capture_error_message(&mut usage_meta, &error.message);
        capture_error_body(
            &mut usage_meta,
            &codex_surface_error_body_with_code(
                &prepared.original_path,
                effective_status,
                &error.message,
                error.surface_error_code(),
            ),
        );
    } else {
        capture_error_bytes(&mut usage_meta, &error.body);
        capture_error_message(&mut usage_meta, &error.message);
    }
    capture_codex_error_classification(&mut usage_meta, &error);
    maybe_remember_codex_session_rejection(
        codex_session_rejection.as_ref(),
        route.codex_strict_session_rejection_enabled,
        codex_affinity_id.as_ref(),
        &error,
        &route.account_name,
        &affinity_config,
    );
    let policy_review_id = maybe_record_codex_upstream_policy_ban(
        &moderation_gate,
        &key,
        &prepared,
        &usage_meta,
        &error,
    );
    tracing::warn!(
        key_id = %key.key_id,
        account = %route.account_name,
        status = %effective_status.as_u16(),
        error_class = %error.class.as_str(),
        "codex stream preflight failure returned before downstream write"
    );
    if let Err(err) = record_codex_usage(
        control_store.as_ref(),
        &key,
        &prepared,
        effective_status,
        &route,
        missing_codex_usage(),
        &usage_meta,
    )
    .await
    {
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("failed to record codex usage: {err}"))
            .into_response();
    }
    let message = codex_policy_message(&error.message, policy_review_id.as_deref());
    codex_surface_error_response_with_code(
        &prepared.original_path,
        effective_status,
        &message,
        error.surface_error_code(),
    )
}

#[cfg(test)]
mod quota_cooldown_tests {
    use axum::{
        body::Bytes,
        http::{HeaderMap, HeaderValue, StatusCode},
    };

    use super::*;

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
