//! Provider entry handler + auth/route/quota gate helpers.


use axum::{
    body::Body,
    extract::State,
    http::{HeaderMap, Request, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_core::{
    provider::ProviderType, routes::provider_route_requirement, store::AuthenticatedKey,
};
use llm_access_support::provider_auth::{
    authenticate_provider_request, key_matches_requirement, ProviderAccessRequirement,
    ProviderAuthError,
};

use super::{
    errors::dispatch_cache_not_ready_response, kiro_error::kiro_json_error, ProviderState,
};

/// Axum entrypoint for provider requests.
pub async fn provider_entry_handler(
    State(state): State<ProviderState>,
    request: Request<Body>,
) -> Response {
    provider_entry(state, request).await
}
/// Authenticate a provider request before handing it to provider dispatch.
pub async fn provider_entry(state: ProviderState, request: Request<Body>) -> Response {
    let responses = llm_access_core::routes::is_responses_path(request.uri().path());
    let response = scoped_entry(state, request).await;
    if responses {
        llm_access_kiro_responses::normalize_error(response).await
    } else {
        response
    }
}

async fn scoped_entry(state: ProviderState, request: Request<Body>) -> Response {
    if let Ok(context) = super::request_usage::CURRENT.try_with(std::sync::Arc::clone) {
        return provider_entry_inner(state, request, context).await;
    }
    let context =
        super::request_usage::RequestUsage::new(request.method().clone(), request.uri().clone());
    let response = super::request_usage::CURRENT
        .scope(context.clone(), provider_entry_inner(state, request, context.clone()))
        .await;
    context.attach_response(response).await
}
async fn provider_entry_inner(
    state: ProviderState,
    request: Request<Body>,
    context: std::sync::Arc<super::request_usage::RequestUsage>,
) -> Response {
    let authenticated = match authenticate_request(
        state.control_store.as_ref(),
        request.headers(),
        request.uri().path(),
    )
    .await
    {
        Ok(authenticated) => authenticated,
        Err(error) => {
            let response = auth_error_response(error, request.uri().path());
            context
                .record_unhandled(state.control_store.clone(), None, response.status())
                .await;
            return response;
        },
    };
    let key = authenticated.key;
    drop(authenticated.secret);
    if request.method() == axum::http::Method::POST {
        if let Err(error) = context
            .reserve(
                state.control_store.as_ref(),
                crate::usage_admission::request_body_bytes(&request),
            )
            .await
        {
            tracing::warn!(usage_id = %context.id, %error,
                "request rejected while usage admission is unavailable");
            context
                .record_unhandled(
                    state.control_store.clone(),
                    Some(&key),
                    StatusCode::SERVICE_UNAVAILABLE,
                )
                .await;
            return super::request_usage::attach(
                (StatusCode::SERVICE_UNAVAILABLE, error.to_string()).into_response(),
                context.id.clone(),
            )
            .await;
        }
    }


    let mut request = request;
    if request.method() == axum::http::Method::POST {
        if let Err(rejection) = state.global_request_limiter.admit().await {
            let response = rejection.into_response();
            context
                .record_unhandled(state.control_store.clone(), Some(&key), response.status())
                .await;
            return response;
        }
    }
    let _activity_guard = state.request_activity.start(&key.key_id);
    let responses = llm_access_core::routes::is_responses_path(request.uri().path());
    let mut reply = None;
    if responses || super::instructions::supports(&request) {
        let config = match state.admin_config_store.get_admin_runtime_config().await {
            Ok(config) => config,
            Err(_) => {
                let response =
                    (StatusCode::SERVICE_UNAVAILABLE, "Runtime configuration is unavailable")
                        .into_response();
                context
                    .record_unhandled(state.control_store.clone(), Some(&key), response.status())
                    .await;
                return response;
            },
        };
        let normalization_started = std::time::Instant::now();
        let limit = super::resolve_max_request_body_bytes(config.max_request_body_bytes);
        if responses {
            match llm_access_kiro_responses::prepare(request, limit).await {
                Ok((messages, adapter)) => {
                    request = messages;
                    reply = Some(adapter);
                },
                Err(response) => {
                    context
                        .record_unhandled(
                            state.control_store.clone(),
                            Some(&key),
                            response.status(),
                        )
                        .await;
                    return response;
                },
            }
        }
        let (prepared, audit) = super::instructions::prepare(
            request,
            limit,
            (key.provider_type == "kiro" && key.kiro_image_pruning_enabled).then(|| {
                super::resolve_max_request_body_bytes(config.max_request_body_bytes)
                    .min(super::MAX_PROVIDER_PROXY_BODY_BYTES)
            }),
        )
        .await;
        let image_pruning = prepared
            .extensions()
            .get::<llm_access_kiro::anthropic::image_pruning::ImagePruningReport>()
            .cloned();
        let (original, normalization) = audit.unwrap_or_default();
        context.set_instruction_normalization(
            original,
            normalization,
            image_pruning,
            normalization_started
                .elapsed()
                .as_millis()
                .min(i64::MAX as u128) as i64,
        );
        request = prepared;
    }
    let mut deps = state.dispatch_deps();
    deps.control_store = std::sync::Arc::new(super::request_usage::RequestUsageStore {
        inner: deps.control_store,
        context: context.clone(),
        key_id: key.key_id.clone(),
    });
    let response = state.dispatcher.dispatch(key.clone(), request, deps).await;
    let response = match reply {
        Some(adapter) => adapter.finish(response, context.id.clone()).await,
        None => response,
    };
    if !response.status().is_success() {
        context
            .record_unhandled(state.control_store.clone(), Some(&key), response.status())
            .await;
    }
    response
}
pub(super) async fn authenticate_request(
    store: &dyn llm_access_core::store::ControlStore,
    headers: &HeaderMap,
    path: &str,
) -> Result<llm_access_support::provider_auth::AuthenticatedProviderRequest, ProviderAuthError> {
    authenticate_provider_request(store, headers, access_requirement(path)).await
}

pub(super) fn auth_error_response(error: ProviderAuthError, path: &str) -> Response {
    match error {
        ProviderAuthError::MissingSecret => {
            (StatusCode::UNAUTHORIZED, "missing bearer token").into_response()
        },
        ProviderAuthError::InvalidSecret => {
            (StatusCode::UNAUTHORIZED, "invalid bearer token").into_response()
        },
        ProviderAuthError::InactiveKey => {
            (StatusCode::FORBIDDEN, "llm key is not active").into_response()
        },
        ProviderAuthError::RouteMismatch => {
            (StatusCode::FORBIDDEN, "llm key does not match provider route").into_response()
        },
        ProviderAuthError::QuotaExhausted {
            provider_type,
        } => {
            if provider_type == Some(ProviderType::Kiro) {
                kiro_json_error(
                    StatusCode::PAYMENT_REQUIRED,
                    "rate_limit_error",
                    "key quota exhausted",
                )
            } else {
                (StatusCode::TOO_MANY_REQUESTS, "quota_exceeded").into_response()
            }
        },
        ProviderAuthError::Backend(err)
            if llm_access_store::postgres::is_dispatch_cache_not_ready(&err) =>
        {
            dispatch_cache_not_ready_response(path)
        },
        ProviderAuthError::Backend(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "authentication backend error").into_response()
        },
    }
}

fn access_requirement(path: &str) -> ProviderAccessRequirement {
    let route = provider_route_requirement(path);
    ProviderAccessRequirement {
        provider_type: route.map(|route| route.provider_type),
        // Kiro credentials retain their stored Anthropic family for both client formats.
        protocol_family: route.map(|_| llm_access_core::provider::ProtocolFamily::Anthropic),
        allow_x_api_key: accepts_anthropic_api_key_header(path),
    }
}
fn accepts_anthropic_api_key_header(path: &str) -> bool {
    path == "/v1/models"
        || is_kiro_data_plane_route(path)
}
fn is_kiro_data_plane_route(path: &str) -> bool {
    provider_route_requirement(path)
        .map(|requirement| requirement.provider_type == ProviderType::Kiro)
        .unwrap_or(false)
}
pub fn is_active_key(key: &AuthenticatedKey) -> bool {
    key.status == "active"
}
pub fn key_matches_route(key: &AuthenticatedKey, path: &str) -> bool {
    key_matches_requirement(key, access_requirement(path))
}
pub fn is_quota_exhausted(key: &AuthenticatedKey) -> bool {
    key.remaining_billable() <= 0
}
pub fn quota_exhausted_response(key: &AuthenticatedKey) -> Response {
    if ProviderType::from_storage_str(&key.provider_type) == Some(ProviderType::Kiro) {
        kiro_json_error(StatusCode::PAYMENT_REQUIRED, "rate_limit_error", "key quota exhausted")
    } else {
        (StatusCode::TOO_MANY_REQUESTS, "quota_exceeded").into_response()
    }
}
