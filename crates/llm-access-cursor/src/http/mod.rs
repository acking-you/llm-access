//! Authenticated HTTP boundary around the Cursor/Grok protocol router.

use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::{Request, State},
    http::{HeaderMap, Method},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use llm_access::{
    moderation::{
        ModerationDecision, ModerationRequest, enforce_key_moderation, moderation_blocked_message,
    },
    provider::LimitRejection,
};
use llm_access_codex::request::{
    extract_client_ip_from_headers, resolve_request_url_from_headers, serialize_headers_json,
};
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::AuthenticatedKey,
    usage::{
        MODERATION_FALLBACK_CURSOR_USAGE_HEADER, MODERATION_FALLBACK_HOP_HEADER,
        MODERATION_FALLBACK_INVOCATION_HEADER, MODERATION_FALLBACK_REVIEW_HEADER,
        MODERATION_FALLBACK_SOURCE_KEY_HEADER, MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER,
        MODERATION_FALLBACK_SOURCE_USAGE_HEADER, ModerationFallbackTrace,
    },
};
use llm_access_cursor_protocol::{
    provider::{
        CursorRequestLease, ManagedCursorContext, ManagedModelCatalog, ManagedRequestMetadata,
        ManagedRouteMetadata, PreparedJsonRequest,
    },
    registry::Registry,
    server::{responses_session_id_from_body, session_id_from_headers},
};
use llm_access_support::provider_auth::{
    ProviderAccessRequirement, ProviderAuthError, presented_secret,
};
use sha2::{Digest, Sha256};

use crate::{
    AppState,
    account_pool::SharedCursorAccountPool,
    error::{CursorGatewayError, duration_secs_ceil},
};

const REQUEST_BODY_LIMIT: usize = 64 * 1024 * 1024;

/// Build the Cursor-owned data-plane and administration router.
pub fn router(state: AppState) -> Router {
    router_with_admin(state, Router::new())
}

/// Mount additional shared administration routes with synchronous dispatch
/// refresh.
pub fn router_with_admin(state: AppState, additional_admin: Router) -> Router {
    router_with_registry(state, additional_admin, Arc::new(Registry::new()), true, true)
}

/// Build a data-plane router with an explicit provider registry and admin
/// surface. Standalone binaries use this to avoid mounting unrelated
/// providers and account-management routes.
pub fn router_with_registry(
    state: AppState,
    additional_admin: Router,
    registry: Arc<Registry>,
    include_cursor_admin: bool,
    include_antigravity_admin: bool,
) -> Router {
    let mut admin = Router::new();
    if include_cursor_admin {
        admin = admin.merge(llm_access::cursor_admin_router(state.admin.clone()));
    }
    if include_antigravity_admin {
        admin = admin.merge(llm_access::antigravity_admin_router(state.admin.clone()));
    }
    let admin = admin
        .merge(additional_admin)
        .layer(from_fn_with_state(state.clone(), refresh_after_admin_mutation));
    let protocol =
        llm_access_cursor_protocol::server::app_with_monitor(registry, Some(state.monitor.clone()));
    protocol
        .layer(from_fn_with_state(state, shared_policy_gate))
        .merge(admin)
}

async fn shared_policy_gate(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if request.uri().path() == "/healthz" {
        return next.run(request).await;
    }

    if request.method() == Method::POST {
        if let Err(rejection) = state.global_request_limiter.admit().await {
            return rejection.into_response();
        }
    }

    let request_started_at = Instant::now();
    let mut phase_ms = BTreeMap::new();
    let auth_started_at = Instant::now();
    let Some(secret) = presented_secret(request.headers(), true) else {
        return auth_error(ProviderAuthError::MissingSecret).into_response();
    };
    let trusted_fallback = state
        .moderation_fallback_key_digest
        .is_some_and(|expected| expected == secret_digest(secret));
    let key = match state
        .dispatch
        .authenticate(secret, cursor_access_requirement())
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
    let pool = match SharedCursorAccountPool::load(
        key.clone(),
        Arc::clone(&state.dispatch),
        Arc::clone(&state.credential_refresher),
        Arc::clone(&state.request_limiter),
        Arc::clone(&state.rpm_limiter),
    ) {
        Ok(pool) => Arc::new(pool),
        Err(error) => {
            tracing::error!(key_id = %key.key_id, %error, "Cursor route resolution failed");
            return CursorGatewayError::unavailable("Cursor account routing unavailable")
                .into_response();
        },
    };
    let route_resolve_ms = elapsed_ms(route_started_at);
    phase_ms.insert("route_snapshot".to_string(), route_resolve_ms);
    let Some(policy) = pool.policy().cloned() else {
        return CursorGatewayError::unavailable(
            "no eligible Cursor account is configured for this key",
        )
        .into_response();
    };
    let key_admit_started_at = Instant::now();
    let key_permit = match state.request_limiter.try_acquire(
        format!("key:{}", key.key_id),
        policy.request_max_concurrency,
        policy.request_min_start_interval_ms,
    ) {
        Ok(permit) => permit,
        Err(rejection) => return limit_error("key", rejection).into_response(),
    };
    let key_admit_ms = elapsed_ms(key_admit_started_at);
    phase_ms.insert("key_limit_admit".to_string(), key_admit_ms);
    let key_lease: Arc<dyn CursorRequestLease> = Arc::new(key_permit);
    let moderation_fallback = trusted_fallback
        .then(|| moderation_fallback_trace(request.headers()))
        .flatten();
    let request_metadata = ManagedRequestMetadata {
        usage_event_id: moderation_fallback
            .as_ref()
            .map(|trace| trace.cursor_usage_event_id.clone()),
        moderation_fallback: moderation_fallback.clone(),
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
        full_request_logging_enabled: key.codex_full_request_logging_enabled
            || moderation_fallback.is_some(),
        ..ManagedRequestMetadata::default()
    };
    let context = ManagedCursorContext::new(
        ManagedRouteMetadata {
            key_id: key.key_id.clone(),
            key_name: key.key_name.clone(),
            account_group_id_at_event: policy.account_group_id_at_event.clone(),
            route_strategy_at_event: policy.route_strategy_at_event.as_storage_str().to_string(),
            moderation_enabled: policy.moderation_enabled,
        },
        request_metadata,
        pool,
        key_lease,
    );

    let (mut request, context) = match prepare_request(&state, key, context, request).await {
        Ok(prepared) => prepared,
        Err(error) => return error.into_response(),
    };
    request.extensions_mut().insert(context.clone());
    attach_context(next.run(request).await, context)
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
    let review_id = bounded_trace_header(headers, MODERATION_FALLBACK_REVIEW_HEADER)?;
    let source_key_id = bounded_trace_header(headers, MODERATION_FALLBACK_SOURCE_KEY_HEADER)?;
    let source_provider =
        bounded_trace_header(headers, MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER)?;
    if !matches!(source_provider.as_str(), "codex" | "kiro") {
        return None;
    }
    Some(ModerationFallbackTrace {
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
    let should_refresh = request.method() != Method::GET && request.method() != Method::HEAD;
    let response = next.run(request).await;
    if let Some(changed) = response
        .extensions()
        .get::<llm_access::oauth::OAuthAccountChanged>()
    {
        if let Err(error) = state.dispatch.refresh_after_oauth_change(&changed.0).await {
            tracing::error!(%error, account_name = %changed.0, "OAuth committed; account dispatch suspended until reload");
            return (axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(serde_json::json!({"error": "OAuth change saved; account dispatch suspended because reload failed"}))).into_response();
        }
    } else if should_refresh && response.status().is_success() {
        if let Err(error) = state.dispatch.refresh_now().await {
            tracing::warn!(
                %error,
                "Cursor admin mutation succeeded but local dispatch refresh failed; retaining last-good view"
            );
        }
    }
    response
}

async fn prepare_request(
    state: &AppState,
    key: AuthenticatedKey,
    context: ManagedCursorContext,
    request: Request,
) -> Result<(Request, ManagedCursorContext), CursorGatewayError> {
    let path = request.uri().path().to_string();
    if !matches!(path.as_str(), "/v1/messages" | "/v1/messages/count_tokens" | "/v1/responses") {
        return Ok((request, context));
    }
    let headers = request.headers().clone();
    let (parts, body) = request.into_parts();
    let body_read_started_at = Instant::now();
    let bytes = to_bytes(body, REQUEST_BODY_LIMIT)
        .await
        .map_err(|_| CursorGatewayError::invalid_request("request body exceeds 64 MiB"))?;
    let mut context = context;
    let body_read_ms = elapsed_ms(body_read_started_at);
    context.request_metadata.timing.request_body_read_ms = Some(body_read_ms);
    context
        .request_metadata
        .phase_ms
        .insert("request_body_read".to_string(), body_read_ms);
    context.request_metadata.request_body_bytes =
        Some(i64::try_from(bytes.len()).unwrap_or(i64::MAX));
    let json_parse_started_at = Instant::now();
    let value = serde_json::from_slice::<serde_json::Value>(&bytes)
        .map_err(|_| CursorGatewayError::invalid_request("invalid JSON request body"))?;
    // Match the protocol's explicit identity before its key-scoped registry hash.
    let session_id = session_id_from_headers(&headers).or_else(|| {
        (path == "/v1/responses")
            .then(|| responses_session_id_from_body(&value))
            .flatten()
    });
    let json_parse_ms = elapsed_ms(json_parse_started_at);
    context.request_metadata.timing.request_json_parse_ms = Some(json_parse_ms);
    context
        .request_metadata
        .phase_ms
        .insert("request_json_parse".to_string(), json_parse_ms);
    context.request_metadata.last_message_content = last_user_message_content(&value);
    if context.request_metadata.full_request_logging_enabled {
        let body_json = String::from_utf8(bytes.to_vec())
            .map_err(|_| CursorGatewayError::invalid_request("request body is not UTF-8 JSON"))?;
        context.request_metadata.client_request_body_json = Some(body_json.clone());
        context.request_metadata.full_request_json = Some(body_json);
    }
    let model = value
        .get("model")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let moderation_started_at = Instant::now();
    let moderation_decision = enforce_key_moderation(
        context.route.moderation_enabled,
        &state.moderation,
        ModerationRequest {
            provider: "cursor",
            key: &key,
            session_id: session_id.as_deref(),
            endpoint: &path,
            model,
            headers: &headers,
            body: &bytes,
            client_ip: &context.request_metadata.client_ip,
        },
        || llm_access_core::moderation::extract_moderation_text(&value),
    );
    let moderation_ms = elapsed_ms(moderation_started_at);
    context
        .request_metadata
        .phase_ms
        .insert("moderation".to_string(), moderation_ms);
    match moderation_decision {
        ModerationDecision::Allow => {},
        ModerationDecision::Block {
            review_id,
        } => {
            return Err(CursorGatewayError::permission(moderation_blocked_message(&review_id)));
        },
    }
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

fn cursor_access_requirement() -> ProviderAccessRequirement {
    ProviderAccessRequirement {
        provider_type: Some(ProviderType::Cursor),
        protocol_family: Some(ProtocolFamily::Anthropic),
        allow_x_api_key: true,
    }
}

fn auth_error(error: ProviderAuthError) -> CursorGatewayError {
    match error {
        ProviderAuthError::MissingSecret => {
            CursorGatewayError::authentication("missing bearer token")
        },
        ProviderAuthError::InvalidSecret => {
            CursorGatewayError::authentication("invalid bearer token")
        },
        ProviderAuthError::InactiveKey => CursorGatewayError::permission("llm key is not active"),
        ProviderAuthError::RouteMismatch => {
            CursorGatewayError::permission("llm key does not match the Cursor Anthropic route")
        },
        ProviderAuthError::QuotaExhausted {
            ..
        } => CursorGatewayError::rate_limited("key quota exhausted", 60),
        ProviderAuthError::Backend(error) => {
            tracing::error!(%error, "Cursor key authentication failed");
            CursorGatewayError::unavailable("authentication backend unavailable")
        },
    }
}

fn limit_error(scope: &str, rejection: LimitRejection) -> CursorGatewayError {
    let retry_after = rejection.wait.map(duration_secs_ceil).unwrap_or(1);
    CursorGatewayError::rate_limited(
        format!(
            "Cursor {scope} request limit reached: {} in_flight={}",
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

fn attach_context(response: Response, context: ManagedCursorContext) -> Response {
    response.map(|body| {
        Body::new(ContextBody {
            inner: body,
            _context: context,
        })
    })
}

struct ContextBody {
    inner: Body,
    _context: ManagedCursorContext,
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
        store::AuthenticatedKey,
        usage::{
            MODERATION_FALLBACK_CURSOR_USAGE_HEADER, MODERATION_FALLBACK_HOP_HEADER,
            MODERATION_FALLBACK_INVOCATION_HEADER, MODERATION_FALLBACK_REVIEW_HEADER,
            MODERATION_FALLBACK_SOURCE_KEY_HEADER, MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER,
            MODERATION_FALLBACK_SOURCE_USAGE_HEADER,
        },
    };
    use llm_access_support::provider_auth::validate_provider_key;

    use super::{cursor_access_requirement, last_user_message_content, moderation_fallback_trace};

    #[test]
    fn rejects_non_cursor_keys() {
        let key = AuthenticatedKey {
            key_id: "key-a".into(),
            key_name: "A".into(),
            provider_type: "codex".into(),
            protocol_family: "openai".into(),
            status: "active".into(),
            quota_billable_limit: 100,
            billable_tokens_used: 0,
            moderation_fallback_enabled: false,
            codex_responses_lite_enabled: false,
            codex_full_request_logging_enabled: false,
            codex_account_rpm_exempt: false,
            kiro_thinking_guard_enabled: false,
        };
        assert!(validate_provider_key(&key, cursor_access_requirement()).is_err());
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

    #[test]
    fn fallback_trace_requires_every_internal_header() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            (MODERATION_FALLBACK_HOP_HEADER, "1"),
            (MODERATION_FALLBACK_INVOCATION_HEADER, "invocation-1"),
            (MODERATION_FALLBACK_SOURCE_USAGE_HEADER, "llm-usage-source"),
            (MODERATION_FALLBACK_CURSOR_USAGE_HEADER, "llm-usage-cursor"),
            (MODERATION_FALLBACK_REVIEW_HEADER, "review-1"),
            (MODERATION_FALLBACK_SOURCE_KEY_HEADER, "source-key"),
            (MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER, "codex"),
        ] {
            headers.insert(name, HeaderValue::from_static(value));
        }

        let trace = moderation_fallback_trace(&headers).expect("complete trace");
        assert_eq!(trace.cursor_usage_event_id, "llm-usage-cursor");
        headers.remove(MODERATION_FALLBACK_REVIEW_HEADER);
        assert!(moderation_fallback_trace(&headers).is_none());
    }
}
