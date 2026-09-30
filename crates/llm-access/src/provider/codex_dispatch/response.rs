//! Codex JSON response adaptation and status normalization.

use axum::{
    body::{Body, Bytes},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_codex::{
    anthropic_messages::convert_json_response_to_anthropic_message,
    response::{
        adapt_completed_response_json, apply_upstream_response_headers,
        convert_json_response_to_chat_completion, extract_usage_from_bytes,
        rewrite_json_response_model_alias, rewrite_json_value_model_alias,
        subtract_openai_usage_in_value,
    },
    types::GatewayResponseAdapter,
};
use serde_json::{json, Value};

use super::{
    super::{
        codex_error_disposition::{codex_error_disposition, CodexErrorDisposition},
        codex_sse::{completed_response_from_sse_bytes, missing_codex_usage, record_codex_usage},
        codex_upstream_error::{
            classify_codex_success_error_body, classify_codex_upstream_failure,
            CodexClassifiedUpstreamError, CodexUpstreamErrorClass,
        },
        errors::{
            codex_error_type_for_status, codex_surface_error_response_with_code,
            extract_error_message_from_json_value, summarize_error_bytes,
        },
        structured_review,
        usage_meta::{
            capture_codex_prepared_request_json, capture_error_bytes, capture_error_message,
            merge_routing_diagnostics_json, strip_codex_stream_request_bodies,
        },
        CodexCompletedResponseContext, CodexStreamContext, CodexUpstreamResponseContext,
        CodexUpstreamResponseParts,
    },
    *,
};

pub(super) async fn adapt_codex_upstream_response(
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
        codex_session_affinity,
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
                if let Some(metrics) = &usage_meta.codex_turn_state_metrics {
                    metrics.failure();
                }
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
                    codex_session_affinity,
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
                        limit_window_minutes: None,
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
                        codex_session_affinity,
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
        if let Some(feedback) = &usage_meta.codex_turn_state_feedback {
            feedback.mark_completed();
        }
        if let Some(metrics) = &usage_meta.codex_turn_state_metrics {
            metrics.mark_completed();
        }
        let mut completed_response = rewrite_json_value_model_alias(
            completed.response,
            prepared.model.as_deref(),
            prepared.client_visible_model.as_deref(),
        );
        if let Some(lease) = &usage_meta.session_lease {
            lease.remember_response(&completed_response);
        }
        llm_access_codex::request::restore_account_session_identity(
            &mut completed_response,
            &prepared.account_identity_restore_map,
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
        structured_review::capture_review_usage_decision(&mut usage_meta, &adapted);
        let body = match serde_json::to_vec(&adapted) {
            Ok(body) => body,
            Err(_) => {
                return CodexUpstreamOutcome::Responded(
                    (StatusCode::BAD_GATEWAY, "codex upstream response adaptation failed")
                        .into_response(),
                );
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
        remember_codex_affinity(
            codex_session_affinity.as_ref(),
            codex_affinity_id.as_ref(),
            &route.account_name,
            &affinity_config,
        );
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
            CodexStreamContext {
                prepared,
                key,
                route,
                control_store,
                codex_session_rejection,
                moderation_gate,
                codex_account_cooldowns,
                codex_session_affinity,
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
            if let Some(metrics) = &usage_meta.codex_turn_state_metrics {
                metrics.failure();
            }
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
            codex_session_affinity,
            affinity_config,
            upstream_error_cooldown,
            codex_affinity_id,
            permits,
            usage_meta,
        },
    )
    .await
}
pub(super) async fn adapt_codex_upstream_response_from_parts(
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
        codex_session_affinity,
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
                    codex_session_affinity,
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
        super::super::codex_turn_state::observe_completion(
            &usage_meta,
            &String::from_utf8_lossy(effective_success_bytes),
        );
        if let Ok(response) = serde_json::from_slice::<Value>(effective_success_bytes) {
            structured_review::capture_review_usage_decision(&mut usage_meta, &response);
        }
    }
    let client_success_bytes = if status.is_success() {
        let pre_subtraction_tokens = codex_usage_pre_subtraction_tokens(&usage_meta);
        match serde_json::from_slice::<Value>(effective_success_bytes) {
            Ok(mut response) => {
                if let Some(lease) = &usage_meta.session_lease {
                    lease.remember_response(&response);
                }
                llm_access_codex::request::restore_account_session_identity(
                    &mut response,
                    &prepared.account_identity_restore_map,
                );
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
    if status.is_success() && success_error.is_none() {
        remember_codex_affinity(
            codex_session_affinity.as_ref(),
            codex_affinity_id.as_ref(),
            &route.account_name,
            &affinity_config,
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
                    // Identity restoration and usage adjustment already ran,
                    // even when the model name does not need alias rewriting.
                    Body::from(client_success_bytes)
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
                        );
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
                        );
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
            Some(
                "insufficient_quota"
                | "quota_exceeded"
                | "rate_limit_exceeded"
                | "credit_balance_exhausted"
                | "organization_spend_limit_exceeded"
                | "project_spend_limit_exceeded"
                | "organization_usage_limit_exceeded",
            ) => {
                return Some(StatusCode::TOO_MANY_REQUESTS);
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
            Some("rate_limit_error" | "insufficient_quota") => {
                return Some(StatusCode::TOO_MANY_REQUESTS)
            },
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
