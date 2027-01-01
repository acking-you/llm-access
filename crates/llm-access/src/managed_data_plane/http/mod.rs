//! Authenticated HTTP boundary around a provider-owned protocol router.

use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{Request, State},
    http::{HeaderMap, Method},
    middleware::{from_fn_with_state, Next},
    response::{IntoResponse, Response},
    Router,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use llm_access_core::{
    client_instructions::{client_hint, HarnessReport},
    headers::{
        extract_client_ip_from_headers, resolve_request_url_from_headers, serialize_headers_json,
    },
    provider::{ProtocolFamily, ProviderType},
    store::{AdminConfigStore, AuthenticatedKey},
    usage::{
        ModerationFallbackTrace, MODERATION_FALLBACK_CURSOR_USAGE_HEADER,
        MODERATION_FALLBACK_HOP_HEADER, MODERATION_FALLBACK_INVOCATION_HEADER,
        MODERATION_FALLBACK_REVIEW_HEADER, MODERATION_FALLBACK_SOURCE_KEY_HEADER,
        MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER, MODERATION_FALLBACK_SOURCE_USAGE_HEADER,
    },
};
use llm_access_managed_protocol::{
    provider::{
        ManagedModelCatalog, ManagedRequestContext, ManagedRequestLease, ManagedRequestMetadata,
        ManagedRouteMetadata, PreparedJsonRequest,
    },
    registry::ProviderRegistry,
    server::{responses_session_id_from_body, session_id_from_headers},
};
use llm_access_support::provider_auth::{
    presented_secret, ProviderAccessRequirement, ProviderAuthError,
};
use sha2::{Digest, Sha256};

use crate::{
    managed_data_plane::{
        account_pool::SharedManagedAccountPool,
        error::{duration_secs_ceil, ManagedGatewayError},
        AppState,
    },
    moderation::{
        moderation_blocked_message, screen_key_moderation, ModerationRequest, ModerationScreening,
    },
    provider::LimitRejection,
};

const REQUEST_BODY_LIMIT: usize = 64 * 1024 * 1024;

/// Wrap a provider-owned protocol router in shared policy and usage handling.
pub fn router(state: AppState, admin: Router, registry: Arc<dyn ProviderRegistry>) -> Router {
    let protocol = llm_access_managed_protocol::server::app_with_monitor(
        registry.clone(),
        Some(state.monitor.clone()),
    );
    router_with_protocol(state, admin, registry, protocol)
}

/// Apply shared key, account, admission and usage policy to a custom protocol.
pub fn router_with_protocol(
    state: AppState,
    admin: Router,
    registry: Arc<dyn ProviderRegistry>,
    protocol: Router,
) -> Router {
    let admin = admin.layer(from_fn_with_state(state.clone(), refresh_after_admin_mutation));
    protocol
        .layer(from_fn_with_state((state, registry, crate::harness_gate::enabled()), shared_policy_gate))
        .merge(admin)
}

async fn shared_policy_gate(
    State((state, registry, block_unknown)): State<(AppState, Arc<dyn ProviderRegistry>, bool)>,
    request: Request,
    next: Next,
) -> Response {
    if request.uri().path() == "/healthz" {
        return next.run(request).await;
    }

    let request_started_at = Instant::now();
    let mut phase_ms = BTreeMap::new();
    let auth_started_at = Instant::now();
    let Some(secret) = presented_secret(request.headers(), true) else {
        return auth_error(ProviderAuthError::MissingSecret).into_response();
    };
    let key = match state
        .dispatch
        .authenticate(secret, managed_access_requirement(state.admin.scope().provider_type()))
    {
        Ok(key) => key,
        Err(error) => return auth_error(error).into_response(),
    };
    phase_ms.insert("authenticate".to_string(), elapsed_ms(auth_started_at));
    if request.uri().path() == "/v1/models" {
        let mut request = request;
        request.extensions_mut().insert(ManagedModelCatalog {
            models: state.dispatch.advertised_models(),
        });
        return next.run(request).await;
    }

    let route_started_at = Instant::now();
    let pool = match SharedManagedAccountPool::load(
        key.clone(),
        Arc::clone(&state.dispatch),
        Arc::clone(&state.credential_refresher),
        Arc::clone(&state.request_limiter),
        Arc::clone(&state.rpm_limiter),
    ) {
        Ok(pool) => Arc::new(pool),
        Err(error) => {
            tracing::error!(key_id = %key.key_id, %error, "managed route resolution failed");
            return ManagedGatewayError::unavailable("managed account routing unavailable")
                .into_response();
        },
    };
    let route_resolve_ms = elapsed_ms(route_started_at);
    phase_ms.insert("route_snapshot".to_string(), route_resolve_ms);
    let Some(policy) = pool.policy().cloned() else {
        return ManagedGatewayError::unavailable(
            "no eligible managed account is configured for this key",
        )
        .into_response();
    };
    let moderation_fallback = match trusted_moderation_fallback_trace(
        state.admin.admin_config_store.as_ref(),
        state.admin.scope().provider_type(),
        secret,
        request.headers(),
    )
    .await
    {
        Ok(trace) => trace,
        Err(error) => {
            tracing::error!(%error, "load trusted moderation fallback configuration");
            return ManagedGatewayError::unavailable(
                "fallback correlation configuration unavailable",
            )
            .into_response();
        },
    };
    let shared_chain = moderation_fallback
        .as_ref()
        .is_some_and(|trace| trace.request_chain.is_some());
    let review_global_admitted = trusted_opencode_review_admission(
        &state,
        &key,
        policy.moderation_enabled,
        request.headers(),
    )
    .await;
    // Only the authenticated gateway can mark a provider or review hop.
    // A reviewer need not have a parent request ID (e.g. a standalone check).
    let internal = review_global_admitted
        || moderation_fallback.is_some()
        || request.uri().path() == "/v1/decisions";
    let usage_admit_started_at = Instant::now();
    let reservation_result = state
        .usage
        .accounting
        .reserve_request_wait(crate::usage_admission::request_body_bytes(&request))
        .await;
    let usage_admit_ms = elapsed_ms(usage_admit_started_at);
    phase_ms.insert("usage_admission_wait".to_string(), usage_admit_ms);
    let usage_reservation = match reservation_result {
        Ok(lease) => lease,
        Err(error) => {
            let id = moderation_fallback
                .as_ref()
                .map(|trace| trace.cursor_usage_event_id.clone())
                .unwrap_or_else(|| format!("llm-usage-{}", uuid::Uuid::new_v4()));
            tracing::warn!(usage_id = %id, %error, "managed request rejected while usage admission is unavailable");
            // A compact rejection must not start a second admission wait or
            // become an unbounded queue of journal tasks under sustained load.
            if let Ok(lease) = state.usage.accounting.reserve_request(0) {
                let event = llm_access_core::usage::UsageEvent {
                    event_id: id.clone(),
                    created_at_ms: chrono::Utc::now().timestamp_millis(),
                    provider_type: state.admin.scope().provider_type(),
                    protocol_family: if request.uri().path().ends_with("/messages") {
                        llm_access_core::provider::ProtocolFamily::Anthropic
                    } else {
                        llm_access_core::provider::ProtocolFamily::OpenAi
                    },
                    key_id: key.key_id.clone(),
                    key_name: key.key_name.clone(),
                    request_method: request.method().to_string(),
                    request_url: request.uri().to_string(),
                    endpoint: request.uri().path().to_string(),
                    status_code: 503,
                    timing: llm_access_core::usage::UsageTiming {
                        latency_ms: Some(elapsed_ms(request_started_at)),
                        ..Default::default()
                    },
                    routing_diagnostics_json: Some(
                        serde_json::json!({
                            "harness": if internal {
                                llm_access_core::client_instructions::HarnessReport::internal()
                            } else {
                                HarnessReport { client: client_hint(request.headers()), ..Default::default() }
                            },
                            "timing_phases_ms": phase_ms,
                        })
                        .to_string(),
                    ),
                    error_class: Some("usage_admission_unavailable".into()),
                    error_message: Some(error.to_string()),
                    ..Default::default()
                };
                let accounting = state.usage.accounting.clone();
                tokio::spawn(async move {
                    let usage_id = event.event_id.clone();
                    if let Err(write_error) =
                        accounting.enqueue_reserved(vec![event], Some(lease)).await
                    {
                        tracing::error!(%usage_id, %write_error, "failed to record usage admission rejection");
                    }
                });
            }
            return crate::provider::request_usage::attach(
                ManagedGatewayError::unavailable(error.to_string()).into_response(),
                id,
            )
            .await;
        },
    };
    if request.method() == Method::POST && !shared_chain && !review_global_admitted {
        if let Err(rejection) = state.global_request_limiter.admit().await {
            return rejection.into_response();
        }
    }
    let key_admit_started_at = Instant::now();
    let key_permit = match state.request_limiter.try_acquire(
        format!("key:{}", key.key_id),
        if shared_chain { None } else { policy.request_max_concurrency },
        if shared_chain { None } else { policy.request_min_start_interval_ms },
    ) {
        Ok(permit) => permit,
        Err(rejection) => return limit_error("key", rejection).into_response(),
    };
    let key_admit_ms = elapsed_ms(key_admit_started_at);
    phase_ms.insert("key_limit_admit".to_string(), key_admit_ms);
    let key_lease: Arc<dyn ManagedRequestLease> = Arc::new(key_permit);
    let reasoning_effort = if moderation_fallback.is_some() {
        match request.headers().get("x-llm-access-reasoning-effort") {
            Some(value) => match value
                .to_str()
                .ok()
                .and_then(llm_access_core::store::KeyReasoningEffort::parse)
            {
                Some(effort) => effort,
                None => {
                    return ManagedGatewayError::invalid_request(
                        "invalid internal reasoning effort",
                    )
                    .into_response();
                },
            },
            None => key.reasoning_effort,
        }
    } else {
        key.reasoning_effort
    };
    let reasoning_mode = if moderation_fallback.is_some() {
        match request.headers().get("x-llm-access-reasoning-mode") {
            Some(value) => match value
                .to_str()
                .ok()
                .and_then(llm_access_core::store::KeyReasoningMode::parse)
            {
                Some(mode) => mode,
                None => {
                    return ManagedGatewayError::invalid_request("invalid internal reasoning mode")
                        .into_response();
                },
            },
            None => key.reasoning_mode,
        }
    } else {
        key.reasoning_mode
    };
    let cursor_cache_hit_rate_bps = if moderation_fallback.is_some() {
        // Only the authenticated internal credential can carry source-key policy.
        match request.headers().get("x-llm-access-cursor-cache-rate-bps") {
            Some(value) => match value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u16>().ok())
            {
                Some(rate) if rate <= 10_000 => rate,
                _ => {
                    return (axum::http::StatusCode::BAD_REQUEST, "invalid Cursor cache rate")
                        .into_response();
                },
            },
            None => key.cursor_cache_hit_rate_bps,
        }
    } else {
        key.cursor_cache_hit_rate_bps
    };
    let request_metadata = ManagedRequestMetadata {
        usage_reservation: Some(usage_reservation),
        upstream_headers_timeout: if moderation_fallback.is_some() {
            match request
                .headers()
                .get("x-llm-access-upstream-headers-timeout-ms")
            {
                Some(raw) => match raw
                    .to_str()
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .filter(|ms| (1..=300_000).contains(ms))
                {
                    Some(ms) => Some(std::time::Duration::from_millis(ms)),
                    None => {
                        return ManagedGatewayError::invalid_request(
                            "invalid upstream headers timeout",
                        )
                        .into_response();
                    },
                },
                None => None,
            }
        } else {
            None
        },
        key_reasoning_effort: Some(reasoning_effort),
        key_reasoning_mode: reasoning_mode,
        cursor_cache_hit_rate_bps,
        usage_event_id: moderation_fallback
            .as_ref()
            .map(|trace| trace.cursor_usage_event_id.clone()),
        moderation_fallback: moderation_fallback.clone(),
        review_request_owner: review_global_admitted.then(|| bounded_trace_header(request.headers(),"x-llm-review-request-id")).flatten(),
        request_url: resolve_request_url_from_headers(request.headers(), request.uri()),
        client_ip: extract_client_ip_from_headers(request.headers()),
        request_headers_json: serialize_headers_json(request.headers()),
        request_body_bytes: None,
        started_at: Some(request_started_at),
        timing: llm_access_core::usage::UsageTiming {
            routing_wait_ms: Some(key_admit_ms),
            route_resolve_ms: Some(route_resolve_ms),
            route_snapshot_ms: Some(route_resolve_ms),
            route_account_views_ms: Some(0),
            rpm_normalize_ms: Some(0),
            ..llm_access_core::usage::UsageTiming::default()
        },
        phase_ms,
        // A trusted request chain retains its payload at the source usage ID.
        // Ordinary managed requests keep their own key logging policy.
        full_request_logging_enabled: state.admin.scope() != crate::AccountScope::Opencode
            && key.full_request_logging_enabled
            && !moderation_fallback
                .as_ref()
                .is_some_and(|trace| trace.request_chain.is_some()),
        ..ManagedRequestMetadata::default()
    };
    let context = ManagedRequestContext::new(
        ManagedRouteMetadata {
            key_id: key.key_id.clone(),
            key_name: key.key_name.clone(),
            account_group_id_at_event: policy.account_group_id_at_event.clone(),
            route_strategy_at_event: policy.route_strategy_at_event.as_storage_str().to_string(),
            // The source gateway owns moderation for authenticated internal
            // hops. Re-scanning here would ban the reviewer's policy prompt
            // or reject content already assigned to the fallback chain.
            // Trust requires this provider's configured internal credential;
            // a public caller cannot opt out by copying correlation headers.
            moderation_enabled: policy.moderation_enabled && moderation_fallback.is_none(),
        },
        request_metadata,
        pool,
        key_lease,
    );

    let (mut request, context) =
        match prepare_request(&state, registry.as_ref(), key, context, request, internal, block_unknown).await {
            Ok(prepared) => prepared,
            Err(error) => return error,
        };
    request.extensions_mut().insert(context.clone());
    attach_context(next.run(request).await, context)
}

async fn trusted_opencode_review_admission(
    state: &AppState,
    key: &AuthenticatedKey,
    moderation_enabled: bool,
    headers: &HeaderMap,
) -> bool {
    if state.admin.scope() != crate::AccountScope::Opencode
        || header_text(headers, "x-llm-review-global-admitted") != Some("1")
        || moderation_enabled
        || key.full_request_logging_enabled
    {
        return false;
    }
    let Some(review_key_id) = bounded_trace_header(headers, "x-llm-review-key-id") else {
        return false;
    };
    let Ok(config) = state
        .admin
        .admin_config_store
        .get_admin_runtime_config()
        .await
    else {
        return false;
    };
    state
        .admin
        .admin_key_store
        .matches_review_link(config.kiro_review_key_id.as_deref(), &review_key_id, &key.key_id)
        .await
        .unwrap_or(false)
}

// Read the shared current config only for a complete internal trace, after key
// authentication. This includes additional provider keys and follows rotations
// without keeping a stale startup-only trust list in an independent service.
async fn trusted_moderation_fallback_trace(
    config_store: &dyn AdminConfigStore,
    provider: ProviderType,
    secret: &str,
    headers: &HeaderMap,
) -> anyhow::Result<Option<ModerationFallbackTrace>> {
    let Some(trace) = moderation_fallback_trace(headers) else {
        return Ok(None);
    };
    let config = config_store.get_admin_runtime_config().await?;
    let digest = secret_digest(secret);
    let matches_key = |key: &str| {
        let key = key.trim();
        !key.is_empty() && secret_digest(key) == digest
    };
    let trusted = (provider == ProviderType::Cursor
        && matches_key(&config.moderation_fallback_api_key))
        || config
            .moderation_fallback_additional_targets
            .iter()
            .any(|target| {
                target.provider_type == provider.as_storage_str() && matches_key(&target.api_key)
            });
    Ok(trusted.then_some(trace))
}

fn secret_digest(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

fn moderation_fallback_trace(headers: &HeaderMap) -> Option<ModerationFallbackTrace> {
    if header_text(headers, MODERATION_FALLBACK_HOP_HEADER)? != "1" {
        return None;
    }
    let invocation_id = bounded_trace_header(headers, MODERATION_FALLBACK_INVOCATION_HEADER)?;
    let source_usage_event_id =
        bounded_trace_header(headers, MODERATION_FALLBACK_SOURCE_USAGE_HEADER)?;
    let cursor_usage_event_id =
        bounded_trace_header(headers, MODERATION_FALLBACK_CURSOR_USAGE_HEADER)?;
    let trigger =
        match header_text(headers, llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER) {
            None | Some("moderation") => "moderation",
            Some("key_route") => "key_route",
            Some("key_route_review") => "key_route_review",
            Some("kiro_primary_error") => "kiro_primary_error",
            _ => return None,
        };
    let review_id =
        if !matches!(trigger, "key_route" | "kiro_primary_error") {
            bounded_trace_header(headers, MODERATION_FALLBACK_REVIEW_HEADER)?
        } else {
            bounded_trace_header(headers, MODERATION_FALLBACK_REVIEW_HEADER).unwrap_or_default()
        };
    let source_key_id = bounded_trace_header(headers, MODERATION_FALLBACK_SOURCE_KEY_HEADER)?;
    let source_provider =
        bounded_trace_header(headers, MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER)?;
    if source_provider != "kiro" {
        return None;
    }
    let request_chain = match header_text(headers, llm_access_core::usage::REQUEST_CHAIN_HEADER) {
        None => None,
        Some(raw) if raw.len() <= 8192 => {
            let chain: llm_access_core::usage::UsageRequestChain =
                serde_json::from_str(raw).ok()?;
            let local_attempt = chain.attempt.checked_sub(chain.attempt_offset)?;
            if chain.attempt_usage_event_ids.is_empty()
                || chain.attempt_usage_event_ids.len() > 9
                || chain.attempt_usage_event_ids.get(local_attempt) != Some(&source_usage_event_id)
                || (chain.attempt_offset == 0
                    && chain.attempt_usage_event_ids.first() != Some(&chain.request_usage_event_id))
                || (chain.attempt_offset > 0 && local_attempt == 0)
                || chain.previous_usage_event_id.as_ref()
                    != local_attempt
                        .checked_sub(1)
                        .and_then(|index| chain.attempt_usage_event_ids.get(index))
            {
                return None;
            }
            Some(chain)
        },
        Some(_) => return None,
    };
    Some(ModerationFallbackTrace {
        request_chain,
        trigger: trigger.into(),
        invocation_id,
        source_usage_event_id,
        cursor_usage_event_id,
        review_id,
        source_key_id,
        source_provider,
    })
}

fn bounded_trace_header(headers: &HeaderMap, name: &'static str) -> Option<String> {
    let value = header_text(headers, name)?;
    (value.len() <= 256 && value.chars().all(|character| character.is_ascii_graphic()))
        .then(|| value.to_string())
}

fn header_text<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    headers
        .get(name)?
        .to_str()
        .ok()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

async fn refresh_after_admin_mutation(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    // These grants live only in the OAuth manager's memory. Opening a
    // sign-in window must not invalidate dispatch or hit the database.
    let should_refresh = request.method() != Method::GET
        && request.method() != Method::HEAD
        && !matches!(
            request.uri().path(),
            "/admin/cursor-gateway/oauth/browser-session"
                | "/admin/cursor-gateway/oauth/browser-session/consume"
        );
    let response = next.run(request).await;
    if let Some(changed) = response
        .extensions()
        .get::<crate::oauth::OAuthAccountChanged>()
    {
        if let Err(error) = state.dispatch.refresh_after_oauth_change(&changed.0).await {
            tracing::error!(%error, account_name = %changed.0, "OAuth committed; account dispatch suspended until reload");
            return (axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(serde_json::json!({"error": "OAuth change saved; account dispatch suspended because reload failed"}))).into_response();
        }
    } else if should_refresh && response.status().is_success() {
        if let Err(error) = state
            .usage
            .refresh_config(state.admin.admin_config_store.as_ref())
            .await
        {
            tracing::warn!(%error, "usage settings saved; local refresh will retry");
        }
        if let Err(error) = state.dispatch.refresh_after_admin_change().await {
            tracing::warn!(
                %error,
                "managed admin mutation saved; dispatch suspended because refresh failed"
            );
            return (axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(serde_json::json!({"error": "Change saved; dispatch suspended because reload failed"}))).into_response();
        }
    }
    response
}

async fn prepare_request(
    state: &AppState,
    registry: &dyn ProviderRegistry,
    key: AuthenticatedKey,
    context: ManagedRequestContext,
    request: Request,
    internal: bool,
    block_unknown: bool,
) -> Result<(Request, ManagedRequestContext), Response> {
    let mut context = context;
    let client = if internal { None } else { client_hint(request.headers()) };
    let path = request.uri().path().to_string();
    if !matches!(
        path.as_str(),
        "/v1/messages"
            | "/v1/messages/count_tokens"
            | "/v1/responses"
            | "/v1/responses/compact"
            | "/v1/decisions"
    ) {
        context.request_metadata.client_instruction_normalization.harness = if internal {
            HarnessReport::internal()
        } else {
            HarnessReport { client, ..Default::default() }
        };
        return Ok((request, context));
    }
    let headers = request.headers().clone();
    let (parts, body) = request.into_parts();
    let body_read_started_at = Instant::now();
    let bytes = to_bytes(body, REQUEST_BODY_LIMIT)
        .await
        .map_err(|_| ManagedGatewayError::invalid_request("request body exceeds 64 MiB").into_response())?;
    let body_read_ms = elapsed_ms(body_read_started_at);
    context.request_metadata.timing.request_body_read_ms = Some(body_read_ms);
    context
        .request_metadata
        .phase_ms
        .insert("request_body_read".to_string(), body_read_ms);
    context.request_metadata.request_body_bytes =
        Some(i64::try_from(bytes.len()).unwrap_or(i64::MAX));
    let json_parse_started_at = Instant::now();
    let mut value = serde_json::from_slice::<serde_json::Value>(&bytes)
        .map_err(|_| ManagedGatewayError::invalid_request("invalid JSON request body").into_response())?;
    if path == "/v1/decisions" {
        context
            .request_metadata
            .client_instruction_normalization
            .harness = llm_access_core::client_instructions::HarnessReport::internal();
    } else {
        context.request_metadata.client_instruction_normalization = if internal {
            llm_access_core::client_instructions::normalize_internal(&mut value)
        } else {
            llm_access_core::client_instructions::normalize(&mut value)
        };
    }
    context
        .request_metadata
        .client_instruction_normalization
        .harness
        .client = client;
    let harness_blocked = context
        .request_metadata
        .client_instruction_normalization
        .harness
        .block_unknown_with_system(block_unknown);
    // Match the protocol's explicit identity before its key-scoped registry hash.
    let session_id = session_id_from_headers(&headers).or_else(|| {
        (path.starts_with("/v1/responses"))
            .then(|| responses_session_id_from_body(&value))
            .flatten()
    });
    let json_parse_ms = elapsed_ms(json_parse_started_at);
    context.request_metadata.timing.request_json_parse_ms = Some(json_parse_ms);
    context
        .request_metadata
        .phase_ms
        .insert("request_json_parse".to_string(), json_parse_ms);
    if !harness_blocked && path != "/v1/decisions" {
        context.request_metadata.last_message_content = last_user_message_content(&value);
    }
    if !harness_blocked && context.request_metadata.full_request_logging_enabled {
        let body_json = llm_access_core::usage::UsageBody::from_bytes(bytes.clone());
        context.request_metadata.client_request_body_json = Some(body_json.clone());
        context.request_metadata.full_request_json = Some(body_json);
    }
    // Preserve original bytes only in the audit fields above. Moderation and
    // every later conversion operate on the normalized instructions.
    let bytes = if context
        .request_metadata
        .client_instruction_normalization
        .changed()
    {
        Bytes::from(serde_json::to_vec(&value).expect("JSON value"))
    } else {
        bytes
    };
    let model = value
        .get("model")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let moderation_started_at = Instant::now();
    if context.request_metadata.moderation_fallback.is_none() {
        let (mut audit, denial) = if harness_blocked {
            (serde_json::json!({}), Some(ManagedGatewayError::permission(crate::harness_gate::MESSAGE)))
        } else {
            let screening = screen_key_moderation(
                context.route.moderation_enabled,
                &state.moderation,
                ModerationRequest {
                    provider: if state.admin.scope() == crate::AccountScope::Opencode {
                        "opencode"
                    } else {
                        "cursor"
                    },
                    key: &key,
                    session_id: session_id.as_deref(),
                    endpoint: &path,
                    model,
                    headers: &headers,
                    body: &bytes,
                    client_ip: &context.request_metadata.client_ip,
                },
                || llm_access_core::moderation::recent::request(&value),
            );
            let mut audit = screening.audit(context.route.moderation_enabled, &state.moderation);
            let denial = match screening {
                ModerationScreening::Allow | ModerationScreening::Clear(_) => None,
                ModerationScreening::ExistingBlock {
                    review_id,
                } => Some(ManagedGatewayError::permission(moderation_blocked_message(&review_id))),
                ModerationScreening::Review(hit) => {
                    use crate::provider::managed_review::{check, Verdict};
                    let review_id = hit.review_id.clone();
                    let owner = context
                        .request_metadata
                        .usage_event_id
                        .get_or_insert_with(|| format!("llm-usage-{}", uuid::Uuid::new_v4()));
                    match check(
                        &state.review_directory,
                        &state.moderation,
                        &key.key_id,
                        owner,
                        *hit,
                        &bytes,
                        &mut audit,
                    )
                    .await
                    {
                        Verdict::Allow => None,
                        Verdict::Block => Some(ManagedGatewayError::permission(
                            moderation_blocked_message(&review_id),
                        )),
                        Verdict::RequestOnly => Some(ManagedGatewayError::permission(
                            crate::moderation::moderation_request_denied_message(&review_id),
                        )),
                        Verdict::Unavailable => {
                            Some(ManagedGatewayError::unavailable("Content review unavailable"))
                        },
                    }
                },
            };
            context.request_metadata.phase_ms.insert("moderation".into(), elapsed_ms(moderation_started_at));
            (audit, denial)
        };
        if let Some(error) = denial {
            let meta = &mut context.request_metadata;
            let id = meta
                .usage_event_id
                .take()
                .unwrap_or_else(|| format!("llm-usage-{}", uuid::Uuid::new_v4()));
            let blocked = !harness_blocked && error.status == axum::http::StatusCode::FORBIDDEN;
            super::journal_bridge::annotate_client(
                &mut audit,
                &meta.client_instruction_normalization,
            );
            audit["timing_phases_ms"] = serde_json::json!(meta.phase_ms);
            let mut timing = meta.timing.clone();
            timing.latency_ms = meta.started_at.map(elapsed_ms);
            let event = llm_access_core::usage::UsageEvent {
                event_id: id.clone(),
                created_at_ms: chrono::Utc::now().timestamp_millis(),
                provider_type: state.admin.scope().provider_type(),
                protocol_family: if path.starts_with("/v1/messages") {
                    ProtocolFamily::Anthropic
                } else {
                    ProtocolFamily::OpenAi
                },
                key_id: key.key_id.clone(),
                key_name: key.key_name.clone(),
                model: if harness_blocked {
                    meta.client_instruction_normalization.harness.unknown_policy.as_ref()
                        .and_then(|p| p.model.clone())
                } else { Some(model.to_owned()) },
                request_method: parts.method.to_string(),
                request_url: meta.request_url.clone(),
                endpoint: path.clone(),
                client_ip: meta.client_ip.clone(),
                request_headers_json: meta.request_headers_json.clone(),
                request_body_bytes: meta.request_body_bytes,
                full_request_json: meta.full_request_json.take(),
                timing,
                routing_diagnostics_json: Some(audit.to_string()),
                status_code: i64::from(error.status.as_u16()),
                error_class: Some(
                    if harness_blocked { crate::harness_gate::CODE } else if blocked { "moderation_blocked" } else { "review_unavailable" }.into(),
                ),
                error_message: Some(error.message.clone()),
                session_blocked: blocked && audit["content_review"]["review_block_scope"] != "request",
                usage_missing: true,
                credit_usage_missing: true,
                ..Default::default()
            };
            if let Err(failure) = state
                .usage
                .accounting
                .enqueue_reserved(vec![event], meta.usage_reservation.take())
                .await
            {
                tracing::error!(%failure,usage_id=%id,"failed to persist managed ingress rejection");
            }
            let response = if harness_blocked {
                crate::harness_gate::denial(path.starts_with("/v1/responses"))
            } else { error.into_response() };
            return Err(crate::provider::request_usage::attach(response, id).await);
        }
        context.request_metadata.content_review = Some(audit);
    }
    if path != "/v1/decisions" {
        apply_reasoning_policy(
            registry,
            context.request_metadata.key_reasoning_mode,
            context
                .request_metadata
                .key_reasoning_effort
                .unwrap_or(key.reasoning_effort),
            &mut value,
            path.starts_with("/v1/messages"),
        );
    }
    let bytes = Bytes::from(
        serde_json::to_vec(&value)
            .map_err(|_| ManagedGatewayError::invalid_request("invalid inference body").into_response())?,
    );
    let mut request = Request::from_parts(parts, Body::from(bytes.clone()));
    request.extensions_mut().insert(PreparedJsonRequest {
        bytes,
        value,
    });
    let pre_handler_ms = elapsed_ms(
        context
            .request_metadata
            .started_at
            .unwrap_or_else(Instant::now),
    );
    context.request_metadata.timing.pre_handler_ms = Some(pre_handler_ms);
    context
        .request_metadata
        .phase_ms
        .insert("pre_handler_total".to_string(), pre_handler_ms);
    Ok((request, context))
}

fn apply_reasoning_policy(
    registry: &dyn ProviderRegistry,
    mode: llm_access_core::store::KeyReasoningMode,
    effort: llm_access_core::store::KeyReasoningEffort,
    body: &mut serde_json::Value,
    messages: bool,
) {
    // Optional defaults only apply to capabilities the provider can honor.
    // Preserve explicit client controls and forced policy for normal provider
    // validation; never silently discard an unsupported explicit selection.
    if mode == llm_access_core::store::KeyReasoningMode::Default {
        let model = body
            .get("model")
            .and_then(serde_json::Value::as_str)
            .or_else(|| registry.default_model())
            .unwrap_or_default();
        if registry.provider_for_model(model).is_some_and(|provider| {
            registry.catalog_model(model, provider.name())["supports_reasoning_effort"] == false
        }) {
            return;
        }
    }
    mode.apply(effort, body, messages);
}

fn managed_access_requirement(provider: ProviderType) -> ProviderAccessRequirement {
    ProviderAccessRequirement {
        provider_type: Some(provider),
        protocol_family: Some(if provider == ProviderType::Opencode {
            ProtocolFamily::OpenAi
        } else {
            ProtocolFamily::Anthropic
        }),
        allow_x_api_key: provider != ProviderType::Opencode,
    }
}

fn auth_error(error: ProviderAuthError) -> ManagedGatewayError {
    match error {
        ProviderAuthError::MissingSecret => {
            ManagedGatewayError::authentication("missing bearer token")
        },
        ProviderAuthError::InvalidSecret => {
            ManagedGatewayError::authentication("invalid bearer token")
        },
        ProviderAuthError::InactiveKey => ManagedGatewayError::permission("llm key is not active"),
        ProviderAuthError::RouteMismatch => {
            ManagedGatewayError::permission("llm key does not match the managed Anthropic route")
        },
        ProviderAuthError::QuotaExhausted {
            ..
        } => ManagedGatewayError::rate_limited("key quota exhausted", 60),
        ProviderAuthError::Backend(error) => {
            tracing::error!(%error, "managed key authentication failed");
            ManagedGatewayError::unavailable("authentication backend unavailable")
        },
    }
}

fn limit_error(scope: &str, rejection: LimitRejection) -> ManagedGatewayError {
    let retry_after = rejection.wait.map(duration_secs_ceil).unwrap_or(1);
    ManagedGatewayError::rate_limited(
        format!(
            "managed {scope} request limit reached: {} in_flight={}",
            rejection.reason, rejection.in_flight
        ),
        retry_after,
    )
}

fn elapsed_ms(started_at: Instant) -> i64 {
    started_at.elapsed().as_millis().min(i64::MAX as u128) as i64
}

fn last_user_message_content(value: &serde_json::Value) -> Option<String> {
    if let Some(input) = value.get("input").and_then(serde_json::Value::as_str) {
        return non_empty_truncated(input);
    }
    ["messages", "input"].into_iter().find_map(|field| {
        value
            .get(field)
            .and_then(serde_json::Value::as_array)
            .and_then(|items| {
                items.iter().rev().find_map(|item| {
                    (item.get("role").and_then(serde_json::Value::as_str) == Some("user"))
                        .then(|| content_text(item.get("content")?))
                        .flatten()
                })
            })
    })
}

fn content_text(value: &serde_json::Value) -> Option<String> {
    if let Some(text) = value.as_str() {
        return non_empty_truncated(text);
    }
    let joined = value
        .as_array()?
        .iter()
        .filter_map(|part| {
            part.get("text")
                .and_then(serde_json::Value::as_str)
                .or_else(|| part.get("content").and_then(serde_json::Value::as_str))
        })
        .collect::<Vec<_>>()
        .join("\n");
    non_empty_truncated(&joined)
}

fn non_empty_truncated(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.chars().take(2_048).collect())
}

fn attach_context(response: Response, context: ManagedRequestContext) -> Response {
    response.map(|body| {
        Body::new(ContextBody {
            inner: body,
            _context: context,
        })
    })
}

struct ContextBody {
    inner: Body,
    _context: ManagedRequestContext,
}

impl HttpBody for ContextBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use axum::http::{HeaderMap, HeaderValue};
    use llm_access_core::{
        store::{AdminConfigStore, AdminRuntimeConfig, AuthenticatedKey, ModerationFallbackTarget},
        usage::{
            MODERATION_FALLBACK_CURSOR_USAGE_HEADER, MODERATION_FALLBACK_HOP_HEADER,
            MODERATION_FALLBACK_INVOCATION_HEADER, MODERATION_FALLBACK_REVIEW_HEADER,
            MODERATION_FALLBACK_SOURCE_KEY_HEADER, MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER,
            MODERATION_FALLBACK_SOURCE_USAGE_HEADER,
        },
    };
    use llm_access_support::provider_auth::validate_provider_key;

    use super::{
        last_user_message_content, managed_access_requirement, moderation_fallback_trace,
        trusted_moderation_fallback_trace, ProviderType,
    };

    #[cfg(feature = "cursor-providers")]
    #[test]
    fn key_defaults_respect_provider_reasoning_capability() {
        use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode};
        use serde_json::json;
        let registry = llm_access_cursor_protocol::Registry::new();
        for messages in [false, true] {
            let model = "grok-pool:auto";
            let original = json!({"model":model,"input":"hello"});
            let mut body = original.clone();
            super::apply_reasoning_policy(
                &registry,
                KeyReasoningMode::Default,
                KeyReasoningEffort::High,
                &mut body,
                messages,
            );
            assert_eq!(body, original);
            let field = if messages { "output_config" } else { "reasoning" };
            body[field] = json!({"effort":"low"});
            let explicit = body.clone();
            super::apply_reasoning_policy(
                &registry,
                KeyReasoningMode::Default,
                KeyReasoningEffort::High,
                &mut body,
                messages,
            );
            assert_eq!(body, explicit);
            super::apply_reasoning_policy(
                &registry,
                KeyReasoningMode::Force,
                KeyReasoningEffort::High,
                &mut body,
                messages,
            );
            assert_eq!(body[field]["effort"], "high");
            let mut supported = json!({"model":"grok:grok-4.7","input":"hello"});
            super::apply_reasoning_policy(
                &registry,
                KeyReasoningMode::Default,
                KeyReasoningEffort::High,
                &mut supported,
                messages,
            );
            assert_eq!(supported[field]["effort"], "high");
        }
    }

    #[test]
    fn rejects_non_cursor_keys() {
        let key = AuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: "key-a".into(),
            key_name: "A".into(),
            provider_type: "kiro".into(),
            protocol_family: "openai".into(),
            status: "active".into(),
            quota_billable_limit: 100,
            billable_tokens_used: 0,
            moderation_fallback_enabled: false,
            fallback: Default::default(),
            cursor_cache_hit_rate_bps: 0,
            reasoning_effort: Default::default(),
            reasoning_mode: Default::default(),
            full_request_logging_enabled: false,
            kiro_thinking_guard_enabled: false,
            kiro_context_compaction_enabled: false,
            kiro_claude_auto_approve_enabled: false,
            kiro_image_pruning_enabled: false,
            kiro_low_load_routing_enabled: true,
        };
        assert!(
            validate_provider_key(&key, managed_access_requirement(ProviderType::Cursor)).is_err()
        );
    }

    #[test]
    fn last_user_content_supports_messages_and_responses_shapes() {
        let messages = serde_json::json!({
            "messages": [
                {"role": "user", "content": "old"},
                {"role": "assistant", "content": "reply"},
                {"role": "user", "content": [{"type": "text", "text": "latest"}]}
            ]
        });
        assert_eq!(last_user_message_content(&messages).as_deref(), Some("latest"));

        let responses = serde_json::json!({
            "input": [{"role": "user", "content": [{"type": "input_text", "text": "search"}]}]
        });
        assert_eq!(last_user_message_content(&responses).as_deref(), Some("search"));
    }

    fn fallback_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            (MODERATION_FALLBACK_HOP_HEADER, "1"),
            (MODERATION_FALLBACK_INVOCATION_HEADER, "invocation-1"),
            (MODERATION_FALLBACK_SOURCE_USAGE_HEADER, "llm-usage-source"),
            (MODERATION_FALLBACK_CURSOR_USAGE_HEADER, "llm-usage-cursor"),
            (MODERATION_FALLBACK_REVIEW_HEADER, "review-1"),
            (MODERATION_FALLBACK_SOURCE_KEY_HEADER, "source-key"),
            (MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER, "kiro"),
        ] {
            headers.insert(name, HeaderValue::from_static(value));
        }

        headers
    }

    #[test]
    fn fallback_trace_requires_every_internal_header() {
        let mut headers = fallback_headers();
        let trace = moderation_fallback_trace(&headers).expect("complete trace");
        assert_eq!(trace.cursor_usage_event_id, "llm-usage-cursor");
        headers.remove(MODERATION_FALLBACK_REVIEW_HEADER);
        assert!(moderation_fallback_trace(&headers).is_none());
    }

    #[test]
    fn key_route_trace_does_not_invent_a_review_and_rejects_unknown_triggers() {
        let mut headers = fallback_headers();
        headers.remove(MODERATION_FALLBACK_REVIEW_HEADER);
        headers.insert(
            llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER,
            HeaderValue::from_static("key_route"),
        );
        let trace = moderation_fallback_trace(&headers).expect("complete key route trace");
        assert_eq!(trace.trigger, "key_route");
        assert!(trace.review_id.is_empty());
        headers.insert(
            llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER,
            HeaderValue::from_static("bypass"),
        );
        assert!(moderation_fallback_trace(&headers).is_none());
    }

    #[derive(Default)]
    struct ConfigStore(std::sync::Mutex<Option<AdminRuntimeConfig>>);

    impl llm_access_core::store::native::AdminConfigStore for ConfigStore {
        async fn get_admin_runtime_config(&self) -> anyhow::Result<AdminRuntimeConfig> {
            self.0
                .lock()
                .expect("config lock")
                .clone()
                .ok_or_else(|| anyhow::anyhow!("offline"))
        }

        async fn update_admin_runtime_config(
            &self,
            config: AdminRuntimeConfig,
        ) -> anyhow::Result<AdminRuntimeConfig> {
            *self.0.lock().expect("config lock") = Some(config.clone());
            Ok(config)
        }
    }

    #[tokio::test]
    async fn long_primary_pool_keeps_bounded_trusted_fallback_headers() {
        let store = ConfigStore::default();
        store
            .update_admin_runtime_config(AdminRuntimeConfig {
                moderation_fallback_api_key: "grok-secret".into(),
                ..Default::default()
            })
            .await
            .expect("config");
        let mut ids: Vec<_> = (0..73).map(|n| format!("usage-{n}")).collect();
        ids[64] = "llm-usage-source".into();
        let chain = llm_access_core::usage::UsageRequestChain {
            chain_id: "large-chain".into(),
            request_usage_event_id: ids[0].clone(),
            previous_usage_event_id: Some(ids[63].clone()),
            attempt: 64,
            attempt_offset: 0,
            attempt_usage_event_ids: ids,
        };
        // One previous event plus the eight maximum configured model steps.
        let mut chain = chain;
        chain.attempt_usage_event_ids.pop();
        let view = chain.header_view();
        assert_eq!(view.attempt_offset, 63);
        assert_eq!(view.attempt_usage_event_ids.len(), 9);
        assert_eq!(chain.attempt_usage_event_ids.len(), 72);
        let mut headers = fallback_headers();
        headers.insert(
            llm_access_core::usage::REQUEST_CHAIN_HEADER,
            serde_json::to_string(&view)
                .expect("json")
                .parse()
                .expect("header"),
        );
        let trace = trusted_moderation_fallback_trace(
            &store,
            ProviderType::Cursor,
            "grok-secret",
            &headers,
        )
        .await
        .expect("load trust")
        .expect("trusted trace");
        let restored = trace.request_chain.expect("chain");
        assert_eq!(restored.attempt, 64);
        assert_eq!(restored.request_usage_event_id, "usage-0");
        assert_eq!(restored.previous_usage_event_id.as_deref(), Some("usage-63"));
    }

    #[tokio::test]
    async fn fallback_trust_is_provider_scoped_and_tracks_key_rotation() {
        let store = ConfigStore::default();
        let mut config = AdminRuntimeConfig {
            moderation_fallback_api_key: "grok-secret".into(),
            moderation_fallback_additional_targets: vec![ModerationFallbackTarget {
                provider_type: "opencode".into(),
                base_url: "http://127.0.0.1:19100".into(),
                api_key: "opencode-secret".into(),
                model: "review-model".into(),
            }],
            ..Default::default()
        };
        store
            .update_admin_runtime_config(config.clone())
            .await
            .expect("save config");
        let mut headers = fallback_headers();
        headers.insert(
            llm_access_core::usage::REQUEST_CHAIN_HEADER,
            serde_json::json!({
                "chain_id":"chain-1","request_usage_event_id":"primary-source",
                "attempt_usage_event_ids":["primary-source","llm-usage-source"],
                "attempt":1,"previous_usage_event_id":"primary-source"
            })
            .to_string()
            .parse()
            .expect("chain header"),
        );
        for trigger in [
            "moderation",
            "key_route",
            "key_route_review",
            "kiro_primary_error",
            "kiro_primary_error",
        ] {
            headers.insert(
                llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER,
                HeaderValue::from_static(trigger),
            );
            for (provider, key, expected) in [
                (ProviderType::Cursor, "grok-secret", true),
                (ProviderType::Opencode, "opencode-secret", true),
                (ProviderType::Opencode, "grok-secret", false),
                (ProviderType::Cursor, "opencode-secret", false),
                (ProviderType::Opencode, "ordinary-user-key", false),
                (ProviderType::Opencode, "", false),
            ] {
                let trace = trusted_moderation_fallback_trace(&store, provider, key, &headers)
                    .await
                    .expect("load trust config");
                assert_eq!(trace.is_some(), expected, "{provider:?}: {trigger}");
                if let Some(trace) = trace {
                    assert_eq!(trace.cursor_usage_event_id, "llm-usage-cursor");
                    assert_eq!(trace.trigger, trigger);
                    assert_eq!(
                        trace.request_chain.expect("chain").request_usage_event_id,
                        "primary-source"
                    );
                }
            }
        }
        config.moderation_fallback_additional_targets[0].api_key = "rotated-opencode-secret".into();
        store
            .update_admin_runtime_config(config)
            .await
            .expect("rotate key");
        for (key, expected) in [("opencode-secret", false), ("rotated-opencode-secret", true)] {
            let trace =
                trusted_moderation_fallback_trace(&store, ProviderType::Opencode, key, &headers)
                    .await
                    .expect("load rotated config");
            assert_eq!(trace.is_some(), expected);
        }
    }

    #[tokio::test]
    async fn fallback_trust_does_not_read_config_for_ordinary_requests_and_fails_closed() {
        let store = ConfigStore::default();
        assert!(trusted_moderation_fallback_trace(
            &store,
            ProviderType::Opencode,
            "secret",
            &HeaderMap::new(),
        )
        .await
        .expect("ordinary request bypasses config")
        .is_none());
        assert!(trusted_moderation_fallback_trace(
            &store,
            ProviderType::Opencode,
            "secret",
            &fallback_headers(),
        )
        .await
        .is_err());
    }
}
