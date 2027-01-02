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
pub async fn provider_entry(state: ProviderState, mut request: Request<Body>) -> Response {
    // Service metadata is minted only after the protected handoff is approved.
    // Discard spoofed copies before recording the request or selecting a peer.
    strip_local_handoff(request.headers_mut());
    let responses = llm_access_core::routes::is_responses_path(request.uri().path());
    let mut response = scoped_entry(state, request).await;
    strip_local_handoff(response.headers_mut());
    if responses {
        llm_access_kiro_responses::normalize_error(response).await
    } else {
        response
    }
}

fn strip_local_handoff(headers: &mut HeaderMap) {
    let names: Vec<_> = headers
        .keys()
        .filter(|name| name.as_str().starts_with("x-lg-"))
        .cloned()
        .collect();
    for name in names {
        headers.remove(name);
    }
}

#[test]
fn liftgate_metadata_is_private_in_both_directions() {
    let mut headers = HeaderMap::new();
    for name in ["x-lg-handoff", "x-lg-recovery", "x-lg-usage-id"] {
        headers.append(name, "forged".parse().expect("header"));
        headers.append(name, "forged-again".parse().expect("header"));
    }
    headers.insert("x-llm-usage-id", "keep".parse().expect("header"));
    assert!(!llm_access_core::headers::serialize_headers_json(&headers).contains("forged"));
    strip_local_handoff(&mut headers);
    assert_eq!(headers.len(), 1);
    assert_eq!(headers["x-llm-usage-id"], "keep");
}

async fn scoped_entry(state: ProviderState, request: Request<Body>) -> Response {
    if let Ok(context) = super::request_usage::CURRENT.try_with(std::sync::Arc::clone) {
        return provider_entry_inner(state, request, context).await;
    }
    let context = super::request_usage::RequestUsage::from_request(&request);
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
    let _ = context.recent_usage.set(state.recent_usage.clone());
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
    if request
        .extensions()
        .get::<super::ConsoleKey>()
        .is_some_and(|expected| expected.0 != key.key_id)
    {
        return (StatusCode::FORBIDDEN, "Chat key changed").into_response();
    }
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
    let mut probe = None;
    let mut verified = None;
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
        let mut responses_body = None;
        if responses {
            match llm_access_kiro_responses::prepare_with_original(request, limit).await {
                Ok((messages, adapter, original)) => {
                    responses_body = Some(original);
                    request = messages;
                    reply = Some(adapter);
                },
                Err(mut response) => {
                    if let Some(harness) = response
                        .extensions_mut()
                        .remove::<llm_access_core::client_instructions::HarnessReport>()
                    {
                        context.set_rejected_harness(harness);
                    }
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
        let mut check = (key.provider_type == "kiro" && state.kiro_native_tools)
            .then(|| super::instructions::ToolCheck {
                context: &context,
                enforce: state.block_unknown_with_system,
                names: reply.as_ref().map(|reply| reply.function_names()),
                verified: None,
            });
        let (prepared, audit) = super::instructions::prepare(
            request,
            limit,
            (key.provider_type == "kiro" && key.kiro_image_pruning_enabled).then(|| {
                super::resolve_max_request_body_bytes(config.max_request_body_bytes)
                    .min(super::MAX_PROVIDER_PROXY_BODY_BYTES)
            }),
            check.as_mut(),
        )
        .await;
        verified = check.and_then(|result| result.verified);
        let image_pruning = prepared
            .extensions()
            .get::<llm_access_kiro::anthropic::image_pruning::ImagePruningReport>()
            .cloned();
        let (original, mut normalization) = audit.unwrap_or_default();
        // Resolve once from the client catalog, before local probes, review,
        // scheduling or any fallback can change the request or send it.
        if normalization.harness.block_unknown_with_system(
            state.block_unknown_with_system && verified.is_none()
        ) {
            context.set_rejected_harness(normalization.harness);
            context.record_unhandled(
                state.control_store.clone(), Some(&key), StatusCode::FORBIDDEN,
            ).await;
            return crate::harness_gate::denial(responses);
        }
        if key.provider_type == "kiro" && super::instructions::supports(&prepared) {
            probe = super::local_probe::Probe::parse(responses_body.as_ref(), &original, limit);
        }
        context.set_instruction_normalization(
            responses_body.unwrap_or(original),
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
    if state.kiro_native_tools {
        deps.native_tools = context.enable_native_tools(reply.as_ref(), verified);
    }
    context.mark_running(
        &key,
        request
            .extensions_mut()
            .remove::<super::instructions::RequestedModel>(),
    );
    deps.control_store = std::sync::Arc::new(super::request_usage::RequestUsageStore {
        inner: deps.control_store,
        context: context.clone(),
        key_id: key.key_id.clone(),
    });
    let synthetic = match probe {
        Some(probe) => {
            probe
                .answer(&key, request.method(), request.uri(), request.headers(), &deps)
                .await
        },
        None => None,
    };
    let local = synthetic.as_ref().is_some_and(|r| r.status().is_success());
    let response = match synthetic {
        Some(response) => response,
        None => state.dispatcher.dispatch(key.clone(), request, deps).await,
    };
    let mut response = match reply {
        Some(adapter) => adapter.finish(response, context.id.clone()).await,
        None => response,
    };
    if local && response.status().is_success() {
        response
            .headers_mut()
            .insert("x-llm-access-local", axum::http::HeaderValue::from_static("ping"));
    }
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
        allow_x_api_key: route.is_some_and(|r| r.provider_type == ProviderType::Kiro),
    }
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
