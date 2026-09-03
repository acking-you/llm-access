//! Authenticated HTTP boundary around the Cursor/Grok protocol router.

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{Request, State},
    http::HeaderMap,
    middleware::{from_fn_with_state, Next},
    response::{IntoResponse, Response},
    Router,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use llm_access::{
    moderation::{
        enforce_key_moderation, moderation_blocked_message, ModerationDecision, ModerationRequest,
    },
    provider::LimitRejection,
};
use llm_access_codex::request::{
    extract_client_ip_from_headers, resolve_request_url_from_headers, serialize_headers_json,
};
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::AuthenticatedKey,
};
use llm_access_cursor_protocol::{
    provider::{
        CursorRequestLease, ManagedCursorContext, ManagedRequestMetadata, ManagedRouteMetadata,
        PreparedJsonRequest,
    },
    registry::Registry,
};
use llm_access_support::provider_auth::{
    authenticate_provider_request, ProviderAccessRequirement, ProviderAuthError,
};

use crate::{account_pool::SharedCursorAccountPool, error::CursorGatewayError, AppState};

const REQUEST_BODY_LIMIT: usize = 64 * 1024 * 1024;

/// Build the Cursor-owned data-plane and administration router.
pub fn router(state: AppState) -> Router {
    let admin = llm_access::cursor_admin_router(state.admin.clone());
    let protocol = llm_access_cursor_protocol::server::app_with_monitor(
        Arc::new(Registry::new()),
        Some(state.monitor.clone()),
    );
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

    let key = match authenticate_provider_request(
        state.control_store.as_ref(),
        request.headers(),
        cursor_access_requirement(),
    )
    .await
    {
        Ok(authenticated) => authenticated.key,
        Err(error) => return auth_error(error).into_response(),
    };
    if request.uri().path() == "/v1/models" {
        return next.run(request).await;
    }

    let pool = match SharedCursorAccountPool::load(
        key.clone(),
        Arc::clone(&state.route_store),
        Arc::clone(&state.account_store),
        Arc::clone(&state.request_limiter),
        Arc::clone(&state.rpm_limiter),
    )
    .await
    {
        Ok(pool) => Arc::new(pool),
        Err(error) => {
            tracing::error!(key_id = %key.key_id, %error, "Cursor route resolution failed");
            return CursorGatewayError::unavailable("Cursor account routing unavailable")
                .into_response();
        },
    };
    let Some(policy) = pool.policy().cloned() else {
        return CursorGatewayError::unavailable(
            "no eligible Cursor account is configured for this key",
        )
        .into_response();
    };
    let key_permit = match state.request_limiter.try_acquire(
        format!("key:{}", key.key_id),
        policy.request_max_concurrency,
        policy.request_min_start_interval_ms,
    ) {
        Ok(permit) => permit,
        Err(rejection) => return limit_error("key", rejection).into_response(),
    };
    let key_lease: Arc<dyn CursorRequestLease> = Arc::new(key_permit);
    let request_metadata = ManagedRequestMetadata {
        request_url: resolve_request_url_from_headers(request.headers(), request.uri()),
        client_ip: extract_client_ip_from_headers(request.headers()),
        request_headers_json: serialize_headers_json(request.headers()),
        request_body_bytes: None,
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
    let session_id = session_id_from_headers(&headers);
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, REQUEST_BODY_LIMIT)
        .await
        .map_err(|_| CursorGatewayError::invalid_request("request body exceeds 64 MiB"))?;
    let mut context = context;
    context.request_metadata.request_body_bytes =
        Some(i64::try_from(bytes.len()).unwrap_or(i64::MAX));
    let value = serde_json::from_slice::<serde_json::Value>(&bytes)
        .map_err(|_| CursorGatewayError::invalid_request("invalid JSON request body"))?;
    let model = value
        .get("model")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    match enforce_key_moderation(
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
    ) {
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

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn session_id_from_headers(headers: &HeaderMap) -> Option<String> {
    [
        "x-claude-code-session-id",
        "x-session-id",
        "anthropic-session-id",
        "x-grok-session-id",
        "x-grok-conv-id",
    ]
    .into_iter()
    .find_map(|name| header_value(headers, name).map(str::to_string))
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

fn duration_secs_ceil(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
        .max(1)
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
    use llm_access_core::store::AuthenticatedKey;
    use llm_access_support::provider_auth::validate_provider_key;

    use super::cursor_access_requirement;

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
            codex_responses_lite_enabled: false,
            codex_full_request_logging_enabled: false,
            kiro_thinking_guard_enabled: false,
        };
        assert!(validate_provider_key(&key, cursor_access_requirement()).is_err());
    }
}
