//! Strict Codex WebSocket authentication, account routing, and frame relay.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use anyhow::{anyhow, Context};
use axum::{
    body::Bytes,
    extract::ws::{Message as DownstreamMessage, WebSocket, WebSocketUpgrade},
    http::{header, HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use llm_access_codex::{
    request::{
        align_responses_lite_prefix_ids, apply_cpa_execution_request_identity,
        extract_last_message_content, force_account_installation_id,
        is_codex_usage_pre_subtraction_candidate, is_responses_inference_path,
        prepare_responses_websocket_request_for_role, resolve_codex_request_identity,
        validate_codex_identity_headers, CodexGuardianRole, CodexRequestPolicy,
        CODEX_GUARDIAN_HEADER,
    },
    response::{extract_usage_from_bytes, subtract_openai_usage_in_value},
    types::{CodexResolvedSessionSource, GatewayResponseAdapter, PreparedGatewayRequest},
};
use llm_access_core::store::{
    AuthenticatedKey, ControlStore, ProviderCodexRoute, ProviderProxyConfig, ProviderRouteStore,
};
use rustls::{pki_types::ServerName, ClientConfig, RootCertStore};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::{
    client_async_tls_with_config, proxy::connect_via_proxy, Connector, MaybeTlsStream,
    WebSocketStream,
};
use tungstenite::{
    client::IntoClientRequest,
    extensions::{compression::deflate::DeflateConfig, ExtensionsConfig},
    protocol::{Message as UpstreamMessage, WebSocketConfig},
    proxy::ProxyConfig,
    Error as WebSocketError,
};

use super::{
    build_codex_affinity_id,
    codex_auth::{
        codex_upstream_base_url, codex_websocket_upstream_headers, compute_codex_upstream_url,
        load_codex_dispatch_runtime_config,
    },
    codex_content_review::{
        apply_codex_content_reviews, CodexContentGate, CodexContentReviewInput,
    },
    codex_dispatch::{codex_status_for_error_class, maybe_record_codex_upstream_policy_ban},
    codex_environment::apply_route_default_environment,
    codex_fast_policy::apply_route_fast_policy,
    codex_sse::{missing_codex_usage, record_codex_usage},
    codex_upstream_error::classify_codex_sse_event_failure,
    entry::{auth_error_response, authenticate_request},
    limiter::{codex_key_limit_message, codex_key_limit_response, try_acquire_key_permit},
    route_selection::{
        codex_model_overload_for_route, hydrate_codex_route_for_dispatch,
        select_codex_route_with_account_permit, CodexRouteSelectionContext,
        CodexRouteSelectionDiagnostics,
    },
    usage_meta::{capture_codex_account_installation_id, merge_routing_diagnostics_json},
    CodexAccountCooldowns, CodexAffinityRuntimeConfig, CodexAuthSnapshot, CodexSessionAffinity,
    LimitPermit, ProviderDispatchDeps, ProviderState, ProviderUsageMetadata, RequestLimiter,
    RpmLimiter,
};
use crate::{
    codex_refresh,
    geoip::GeoIpResolver,
    moderation::{
        enforce_existing_moderation_ban, moderation_blocked_message,
        moderation_text_for_codex_dynamic_body, moderation_text_for_json_body,
        screen_key_codex_dynamic_cyber_moderation, screen_key_moderation, ModerationDecision,
        ModerationGate, ModerationRequest, MODERATION_PROVIDER_CODEX,
    },
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const UPSTREAM_TRANSPORT_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_WEBSOCKET_MESSAGE_BYTES: usize = 32 * 1024 * 1024;

trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T> AsyncIo for T where T: AsyncRead + AsyncWrite + Unpin + Send {}
type BoxIo = Box<dyn AsyncIo>;
type UpstreamSocket = WebSocketStream<MaybeTlsStream<BoxIo>>;

struct ConnectedUpstream {
    socket: UpstreamSocket,
    response_headers: HeaderMap,
}

#[derive(Debug)]
struct UpstreamConnectFailure {
    status: Option<StatusCode>,
    headers: HeaderMap,
    body: Option<Vec<u8>>,
    message: String,
}

impl UpstreamConnectFailure {
    fn transport(message: impl Into<String>) -> Self {
        Self {
            status: None,
            headers: HeaderMap::new(),
            body: None,
            message: message.into(),
        }
    }

    fn is_auth_failure(&self) -> bool {
        matches!(self.status, Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN))
    }

    fn is_transport_failure(&self) -> bool {
        self.status.is_none()
    }
}

struct PendingWebsocketUsage {
    turn_state: super::codex_turn_state::Injection,
    prepared: PreparedGatewayRequest,
    meta: ProviderUsageMetadata,
}

/// Authenticate and route one native Codex WebSocket upgrade.
pub async fn codex_websocket_entry(
    state: ProviderState,
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let authenticated =
        match authenticate_request(state.control_store.as_ref(), &headers, uri.path()).await {
            Ok(authenticated) => authenticated,
            Err(error) => return auth_error_response(error, uri.path()),
        };
    let key = authenticated.key;
    let secret = authenticated.secret;
    let Some(client_path) = normalized_websocket_path(uri.path()) else {
        return (StatusCode::NOT_FOUND, "unsupported codex websocket endpoint").into_response();
    };
    // Current Codex identifies Guardian roles with `x-codex-guardian` and sends
    // both to `/responses`. Legacy per-role paths still select a role.
    let guardian_role = match resolve_websocket_guardian_role(&client_path, &headers) {
        Ok(role) => role,
        Err(response) => return response,
    };
    // Keep the client-facing path for usage attribution; Guardian dials
    // `/v1/responses` upstream.
    let upstream_path =
        if guardian_role.is_some() { "/v1/responses".to_string() } else { client_path.clone() };
    if is_responses_inference_path(&upstream_path) {
        if let Err(error) = validate_codex_identity_headers(&headers) {
            return (error.status, error.message).into_response();
        }
    }
    let ticket_fallback = match state.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => {
            super::codex_dispatch::automatic::configured(&config, &key)
                || (key.codex_turn_state_enabled
                    && config.codex_turn_state.state_fallback
                        == llm_access_core::store::TurnStateFallback::ModelChain)
        },
        Err(_) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "Codex runtime configuration is unavailable")
                .into_response()
        },
    };
    if key.moderation_fallback_enabled || key.codex_fallback.enabled || ticket_fallback {
        // Grok fallback is an HTTP Responses transport, not a continuation of
        // an OpenAI-owned WebSocket. Codex treats HTTP 426 at handshake as an
        // immediate, sticky switch to HTTP, resending full client history.
        // Negotiate before accepting a socket so any later reviewed turn can
        // use the same durable per-key/session fallback path without a retry
        // loop or silently losing previous_response_id context.
        return (
            StatusCode::UPGRADE_REQUIRED,
            "This key requires HTTP Responses for its model fallback chain; retry with POST \
             /v1/responses.",
        )
            .into_response();
    }

    let route_store = state.route_store.clone();
    let routes = match route_store.resolve_codex_route_report(&key).await {
        Ok(report) if !report.routes.is_empty() => report.routes,
        Ok(_) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "codex route is not configured")
                .into_response();
        },
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "codex route resolution failed")
                .into_response();
        },
    };
    state.codex_session_capacity.register_routes(&routes);
    let runtime_config =
        match load_codex_dispatch_runtime_config(state.admin_config_store.as_ref()).await {
            Ok(config) => config,
            Err(response) => return response,
        };
    let responses_protocol = is_responses_inference_path(&upstream_path);
    // Responses identity lives in the first frame. Waiting for it keeps the
    // upstream handshake and body aligned even when root capacity is disabled.
    let defer_session_admission = responses_protocol;
    let key_permit = match try_acquire_key_permit(
        &state.request_limiter,
        &key,
        routes[0].request_max_concurrency,
        routes[0].request_min_start_interval_ms,
    ) {
        Ok(permit) => permit,
        Err(rejection) => {
            let message = codex_key_limit_message(&rejection);
            return codex_key_limit_response(&upstream_path, &message);
        },
    };
    let limit_ids_by_account = HashMap::new();
    let failed_accounts = HashSet::new();
    let preferred_account = if is_responses_inference_path(&upstream_path) {
        let identity = match resolve_codex_request_identity(&headers, None) {
            Ok(identity) => identity,
            Err(error) => return (error.status, error.message).into_response(),
        };
        let own_id = build_codex_affinity_id(
            &key.key_id,
            identity.session.as_ref().map(|session| session.id.as_str()),
            identity.session.as_ref().map(|session| session.source),
        );
        let parent_id = build_codex_affinity_id(
            &key.key_id,
            identity
                .parent_thread_id
                .as_deref()
                .or(identity.forked_from_thread_id.as_deref()),
            Some(CodexResolvedSessionSource::MetadataThreadId),
        );
        parent_id
            .as_ref()
            .and_then(|id| {
                state
                    .codex_session_affinity
                    .lookup(id, &runtime_config.affinity)
            })
            .or_else(|| {
                own_id.as_ref().and_then(|id| {
                    state
                        .codex_session_affinity
                        .lookup(id, &runtime_config.affinity)
                })
            })
    } else {
        None
    };
    let (route, account_permit, auth) =
        if defer_session_admission {
            // Keep only the key permit until a frame supplies its session and model.
            // Selecting an account here would consume pacing twice and could fail
            // authentication on an account that this request will never use.
            (routes[0].clone(), None, None)
        } else {
            let (route, account_permit, _) = match select_codex_route_with_account_permit(
                &state.request_limiter,
                &state.codex_account_cooldowns,
                &routes,
                &failed_accounts,
                preferred_account.as_deref(),
                None,
                CodexRouteSelectionContext {
                    endpoint: &upstream_path,
                    limit_ids_by_account: &limit_ids_by_account,
                    requested_model: None,
                },
            )
            .await
            {
                Ok(selection) => selection,
                Err(response) => return response,
            };
            let route = match hydrate_codex_route_for_dispatch(route, route_store.as_ref()).await {
                Ok(route) => route,
                Err(response) => return response,
            };
            let auth =
                match codex_refresh::ensure_context_for_route(&route, route_store.as_ref(), false)
                    .await
                {
                    Ok(context) => CodexAuthSnapshot {
                        access_token: context.access_token,
                        account_id: context.account_id,
                        installation_id: route.installation_id.clone(),
                        is_fedramp_account: context.is_fedramp_account,
                    },
                    Err(_) => {
                        return (StatusCode::BAD_GATEWAY, "codex account authentication failed")
                            .into_response();
                    },
                };
            (route, Some(account_permit), Some(auth))
        };
    let query = uri
        .query()
        .map(|value| format!("?{value}"))
        .unwrap_or_default();
    let upstream_http_url =
        compute_codex_upstream_url(&codex_upstream_base_url(), &format!("{upstream_path}{query}"));
    let upstream_url = match websocket_url(&upstream_http_url) {
        Ok(url) => url,
        Err(err) => {
            tracing::error!(error = %err, "invalid codex websocket upstream URL");
            return (StatusCode::BAD_GATEWAY, "invalid codex websocket upstream URL")
                .into_response();
        },
    };
    let (upstream, auth) = if defer_session_admission {
        (None, auth)
    } else {
        match connect_upstream_with_auth_recovery(
            &upstream_url,
            &headers,
            &route,
            route_store.as_ref(),
            &runtime_config.client_version,
            responses_protocol,
            None,
            auth.expect("preconnected account authentication"),
        )
        .await
        {
            Ok((upstream, auth)) => (Some(upstream), Some(auth)),
            Err(failure) => {
                tracing::warn!(
                    account = %route.account_name,
                    status = failure.status.map(|status| status.as_u16()),
                    error = %failure.message,
                    "codex websocket upstream handshake failed"
                );
                return upstream_connect_failure_response(failure);
            },
        }
    };
    let (upstream, upstream_response_headers) = upstream
        .map(|upstream| (Some(upstream.socket), upstream.response_headers))
        .unwrap_or((None, HeaderMap::new()));

    let rpm_limiter = Arc::clone(&state.rpm_limiter);
    let activity = Arc::clone(&state.request_activity);
    let control_store = Arc::clone(&state.control_store);
    let geoip = state.geoip.clone();
    let moderation_gate = Arc::clone(&state.moderation_gate);
    let request_limiter = Arc::clone(&state.request_limiter);
    let codex_account_cooldowns = Arc::clone(&state.codex_account_cooldowns);
    let codex_session_affinity = Arc::clone(&state.codex_session_affinity);
    let review_deps = state.dispatch_deps();
    let cpa_caller_credential = secret;
    let usage_headers = headers;
    let usage_uri = uri;
    let mut response = ws
        .max_message_size(MAX_WEBSOCKET_MESSAGE_BYTES)
        .max_frame_size(MAX_WEBSOCKET_MESSAGE_BYTES)
        .on_upgrade(move |downstream| async move {
            let _activity_guard = activity.start(&key.key_id);
            relay_websocket(
                downstream,
                upstream,
                upstream_url,
                auth,
                responses_protocol,
                runtime_config.client_version,
                runtime_config.usage_pre_subtraction_enabled,
                runtime_config.usage_pre_subtraction_tokens,
                runtime_config.max_request_body_bytes,
                runtime_config.account_attempt_limit,
                route,
                rpm_limiter,
                key,
                control_store,
                geoip,
                moderation_gate,
                routes,
                route_store,
                request_limiter,
                codex_account_cooldowns,
                codex_session_affinity,
                review_deps,
                runtime_config.affinity,
                cpa_caller_credential,
                usage_headers,
                usage_uri,
                key_permit,
                account_permit,
            )
            .await;
        });
    copy_upstream_websocket_headers(response.headers_mut(), &upstream_response_headers, false);
    response
}

/// Resolve the Guardian role for one WebSocket handshake.
///
/// `x-codex-guardian` is authoritative; a legacy per-role path still selects a
/// role for older clients but must not contradict the header.
fn resolve_websocket_guardian_role(
    client_path: &str,
    headers: &HeaderMap,
) -> Result<Option<CodexGuardianRole>, Response> {
    let legacy_role = CodexGuardianRole::from_legacy_path(client_path);
    let Some(raw) = headers.get(CODEX_GUARDIAN_HEADER) else {
        return Ok(legacy_role);
    };
    let reject =
        |message: &str| Err((StatusCode::BAD_REQUEST, message.to_string()).into_response());
    let Ok(raw) = raw.to_str() else {
        return reject("x-codex-guardian must be valid ASCII text");
    };
    let Some(header_role) = CodexGuardianRole::from_wire_value(raw) else {
        return reject("x-codex-guardian must be `reviewer` or `classifier`");
    };
    if !is_responses_inference_path(client_path) {
        return reject("x-codex-guardian is only supported on the Responses WebSocket endpoint");
    }
    if legacy_role.is_some_and(|legacy| legacy != header_role) {
        return reject("x-codex-guardian conflicts with the requested Guardian endpoint");
    }
    Ok(Some(header_role))
}

fn normalized_websocket_path(path: &str) -> Option<String> {
    let path = path
        .strip_prefix("/api/llm-gateway")
        .or_else(|| path.strip_prefix("/api/codex-gateway"))
        .or_else(|| path.strip_prefix("/api/llm-access"))
        .unwrap_or(path);
    let path = match path {
        "/responses" => "/v1/responses",
        "/guardian" => "/v1/guardian",
        "/guardian-classifier" => "/v1/guardian-classifier",
        "/realtime" => "/v1/realtime",
        "/live" => "/v1/live",
        value => value,
    };
    let path = path
        .strip_prefix("/live/")
        .map(|call_id| format!("/v1/live/{call_id}"))
        .unwrap_or_else(|| path.to_string());
    if is_responses_inference_path(&path)
        || matches!(path.as_str(), "/v1/realtime" | "/v1/live")
        || path
            .strip_prefix("/v1/live/")
            .is_some_and(|call_id| !call_id.is_empty() && !call_id.contains('/'))
    {
        Some(path)
    } else {
        None
    }
}

fn websocket_url(raw: &str) -> anyhow::Result<String> {
    let mut url = url::Url::parse(raw).context("parse websocket upstream URL")?;
    let scheme = match url.scheme() {
        "http" => "ws",
        "https" => "wss",
        "ws" | "wss" => return Ok(url.to_string()),
        scheme => return Err(anyhow!("unsupported websocket URL scheme `{scheme}`")),
    };
    url.set_scheme(scheme)
        .map_err(|_| anyhow!("failed to set websocket URL scheme"))?;
    Ok(url.to_string())
}

async fn connect_upstream(
    url: &str,
    headers: HeaderMap,
    proxy: Option<&ProviderProxyConfig>,
) -> Result<ConnectedUpstream, UpstreamConnectFailure> {
    let mut request = url.into_client_request().map_err(|err| {
        UpstreamConnectFailure::transport(format!("build websocket handshake request: {err}"))
    })?;
    request.headers_mut().extend(headers);
    let target = url::Url::parse(url).map_err(|err| {
        UpstreamConnectFailure::transport(format!("parse websocket target: {err}"))
    })?;
    let cookies = llm_access_support::chatgpt_cookies::shared_chatgpt_cookies(proxy);
    if let Some(value) = cookies.websocket_cookies(&target) {
        request.headers_mut().insert(header::COOKIE, value);
    }
    let host = target
        .host_str()
        .ok_or_else(|| UpstreamConnectFailure::transport("websocket target has no host"))?;
    let port = target
        .port_or_known_default()
        .ok_or_else(|| UpstreamConnectFailure::transport("websocket target has no port"))?;
    let tls_config = native_tls_config().map_err(|err| {
        UpstreamConnectFailure::transport(format!("configure websocket TLS: {err:#}"))
    })?;

    let stream: BoxIo = match proxy {
        None => Box::new(connect_tcp(host, port).await.map_err(|err| {
            UpstreamConnectFailure::transport(format!("connect websocket target: {err:#}"))
        })?),
        Some(proxy) => connect_proxy(proxy, host, port, Arc::clone(&tls_config))
            .await
            .map_err(|err| {
                UpstreamConnectFailure::transport(format!(
                    "connect websocket target through proxy: {err:#}"
                ))
            })?,
    };
    let result = tokio::time::timeout(
        CONNECT_TIMEOUT,
        client_async_tls_with_config(
            request,
            stream,
            Some(upstream_websocket_config()),
            Some(Connector::Rustls(tls_config)),
        ),
    )
    .await
    .map_err(|_| UpstreamConnectFailure::transport("websocket handshake timed out"))?;
    match result {
        Ok((socket, response)) => {
            cookies.capture_websocket_headers(&target, response.headers());
            Ok(ConnectedUpstream {
                socket,
                response_headers: response.headers().clone(),
            })
        },
        Err(WebSocketError::Http(response)) => {
            cookies.capture_websocket_headers(&target, response.headers());
            let (parts, body) = (*response).into_parts();
            Err(UpstreamConnectFailure {
                status: Some(parts.status),
                headers: parts.headers,
                body,
                message: format!("websocket handshake returned {}", parts.status),
            })
        },
        Err(err) => {
            Err(UpstreamConnectFailure::transport(format!("websocket handshake failed: {err}")))
        },
    }
}

/// A proxy tunnel can be reset between TCP connect and the WebSocket upgrade.
/// Retry one transport-only failure so a transient egress blip does not become
/// a user-visible 502. HTTP handshake responses are returned immediately so
/// authentication and upstream status semantics remain unchanged.
async fn connect_upstream_with_transport_retry(
    url: &str,
    headers: HeaderMap,
    proxy: Option<&ProviderProxyConfig>,
) -> Result<ConnectedUpstream, UpstreamConnectFailure> {
    match connect_upstream(url, headers.clone(), proxy).await {
        Ok(upstream) => Ok(upstream),
        Err(failure) if failure.is_transport_failure() => {
            tracing::debug!(
                error = %failure.message,
                "retrying Codex websocket upstream transport failure"
            );
            tokio::time::sleep(UPSTREAM_TRANSPORT_RETRY_DELAY).await;
            connect_upstream(url, headers, proxy).await
        },
        Err(failure) => Err(failure),
    }
}

fn upstream_websocket_config() -> WebSocketConfig {
    let mut extensions = ExtensionsConfig::default();
    extensions.permessage_deflate = Some(DeflateConfig::default());

    let mut config = WebSocketConfig::default();
    config.max_message_size = Some(MAX_WEBSOCKET_MESSAGE_BYTES);
    config.max_frame_size = Some(MAX_WEBSOCKET_MESSAGE_BYTES);
    config.extensions = extensions;
    config
}

#[allow(clippy::too_many_arguments, reason = "upstream auth is route-scoped")]
async fn connect_upstream_with_auth_recovery(
    url: &str,
    request_headers: &HeaderMap,
    route: &ProviderCodexRoute,
    route_store: &dyn ProviderRouteStore,
    client_version: &str,
    responses_protocol: bool,
    prepared: Option<&PreparedGatewayRequest>,
    mut auth: CodexAuthSnapshot,
) -> Result<(ConnectedUpstream, CodexAuthSnapshot), UpstreamConnectFailure> {
    let upstream_headers = codex_websocket_upstream_headers(
        request_headers,
        &auth,
        client_version,
        responses_protocol,
        prepared,
    );
    let first_failure =
        match connect_upstream_with_transport_retry(url, upstream_headers, route.proxy.as_ref())
            .await
        {
            Ok(upstream) => return Ok((upstream, auth)),
            Err(failure) if failure.is_auth_failure() => failure,
            Err(failure) => return Err(failure),
        };

    let refreshed = match codex_refresh::ensure_context_for_route(route, route_store, true).await {
        Ok(context) => context,
        Err(_) => return Err(first_failure),
    };
    if responses_protocol
        && refreshed.file_owner(&route.account_name)
            != llm_access_core::store::CodexFileOwner::from_route(route)
    {
        return Err(first_failure);
    }
    auth = CodexAuthSnapshot {
        access_token: refreshed.access_token,
        account_id: refreshed.account_id,
        installation_id: route.installation_id.clone(),
        is_fedramp_account: refreshed.is_fedramp_account,
    };
    let upstream_headers = codex_websocket_upstream_headers(
        request_headers,
        &auth,
        client_version,
        responses_protocol,
        prepared,
    );
    let result =
        connect_upstream_with_transport_retry(url, upstream_headers, route.proxy.as_ref()).await;
    if let Err(failure) = &result {
        if failure.is_auth_failure() {
            if let Some(status) = failure.status {
                let body = failure
                    .body
                    .as_deref()
                    .unwrap_or(failure.message.as_bytes());
                codex_refresh::persist_terminal_request_auth_error(
                    route,
                    route_store,
                    &auth.access_token,
                    status,
                    body,
                )
                .await;
            }
        }
    }
    result.map(|upstream| (upstream, auth))
}

fn upstream_connect_failure_response(failure: UpstreamConnectFailure) -> Response {
    let status = failure.status.unwrap_or(StatusCode::BAD_GATEWAY);
    let body = failure
        .body
        .filter(|body| !body.is_empty())
        .map(Bytes::from)
        .unwrap_or_else(|| Bytes::from(failure.message));
    let mut response = (status, body).into_response();
    copy_upstream_websocket_headers(response.headers_mut(), &failure.headers, true);
    response
}

fn copy_upstream_websocket_headers(
    target: &mut HeaderMap,
    source: &HeaderMap,
    include_content_type: bool,
) {
    for (name, value) in source {
        let lower = name.as_str().to_ascii_lowercase();
        if include_content_type && lower == header::CONTENT_TYPE.as_str() {
            target.insert(name.clone(), value.clone());
            continue;
        }
        if is_forwardable_upstream_websocket_header(&lower) {
            target.append(name.clone(), value.clone());
        }
    }
}

fn is_forwardable_upstream_websocket_header(lower: &str) -> bool {
    lower.starts_with("x-") || matches!(lower, "openai-model" | "retry-after" | "www-authenticate")
}

async fn connect_proxy(
    proxy: &ProviderProxyConfig,
    target_host: &str,
    target_port: u16,
    tls_config: Arc<ClientConfig>,
) -> anyhow::Result<BoxIo> {
    let mut url = url::Url::parse(proxy.proxy_url.trim()).context("parse proxy URL")?;
    if let Some(username) = proxy.proxy_username.as_deref() {
        url.set_username(username)
            .map_err(|_| anyhow!("invalid proxy username"))?;
    }
    if let Some(password) = proxy.proxy_password.as_deref() {
        url.set_password(Some(password))
            .map_err(|_| anyhow!("invalid proxy password"))?;
    }
    let tls_proxy = url.scheme() == "https";
    if tls_proxy {
        let port = url
            .port_or_known_default()
            .ok_or_else(|| anyhow!("HTTPS proxy has no port"))?;
        url.set_scheme("http")
            .map_err(|_| anyhow!("invalid HTTPS proxy URL"))?;
        url.set_port(Some(port))
            .map_err(|_| anyhow!("invalid HTTPS proxy port"))?;
    }
    let proxy_config = ProxyConfig::parse(url.as_str()).context("unsupported proxy URL")?;
    let tcp = connect_tcp(&proxy_config.host, proxy_config.port).await?;
    let stream: BoxIo = if tls_proxy {
        let server_name = ServerName::try_from(proxy_config.host.clone())
            .map_err(|_| anyhow!("invalid HTTPS proxy server name"))?;
        let tls = TlsConnector::from(tls_config)
            .connect(server_name, tcp)
            .await
            .context("connect TLS proxy")?;
        Box::new(tls)
    } else {
        Box::new(tcp)
    };
    let stream = connect_via_proxy(stream, &proxy_config, target_host, target_port)
        .await
        .context("open proxy tunnel")?;
    Ok(stream)
}

async fn connect_tcp(host: &str, port: u16) -> anyhow::Result<TcpStream> {
    let address = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address))
        .await
        .map_err(|_| anyhow!("TCP connect timed out"))??;
    stream.set_nodelay(true)?;
    Ok(stream)
}

fn native_tls_config() -> anyhow::Result<Arc<ClientConfig>> {
    let certificates = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    let (added, _) = roots.add_parsable_certificates(certificates.certs);
    if added == 0 {
        return Err(anyhow!("no trusted native TLS roots were loaded"));
    }
    Ok(Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

#[allow(clippy::too_many_arguments, reason = "relay owns all connection-scoped guards")]
async fn relay_websocket(
    mut downstream: WebSocket,
    upstream: Option<UpstreamSocket>,
    upstream_url: String,
    mut auth: Option<CodexAuthSnapshot>,
    responses_protocol: bool,
    client_version: String,
    usage_pre_subtraction_enabled: bool,
    usage_pre_subtraction_tokens: u64,
    max_request_body_bytes: usize,
    account_attempt_limit: usize,
    mut route: ProviderCodexRoute,
    rpm_limiter: Arc<RpmLimiter>,
    mut key: AuthenticatedKey,
    control_store: Arc<dyn ControlStore>,
    geoip: GeoIpResolver,
    moderation_gate: Arc<ModerationGate>,
    route_candidates: Vec<ProviderCodexRoute>,
    route_store: Arc<dyn ProviderRouteStore>,
    request_limiter: Arc<RequestLimiter>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    review_deps: ProviderDispatchDeps,
    affinity_config: CodexAffinityRuntimeConfig,
    cpa_caller_credential: String,
    usage_headers: HeaderMap,
    usage_uri: Uri,
    _key_permit: LimitPermit,
    mut _account_permit: Option<LimitPermit>,
) {
    let endpoint = normalized_websocket_path(usage_uri.path()).expect("validated WebSocket route");
    // Resolved once from the same handshake that the upgrade validated.
    let guardian_role = resolve_websocket_guardian_role(&endpoint, &usage_headers)
        .ok()
        .flatten();
    let mut connection_proxy = route.proxy.clone();
    let mut response_in_flight = false;
    let mut active_response_id = None::<String>;
    let mut pending_usage = None::<PendingWebsocketUsage>;
    let mut websocket_session_id = None::<String>;
    let websocket_execution_session_id = uuid::Uuid::new_v4().to_string();
    let defer_session_admission = upstream.is_none();
    let mut preconnected_upstream = upstream;
    // Capacity-enabled Responses connection:
    //   downstream upgrade (key permit only)
    //     -> first frame supplies client thread / previous_response_id
    //     -> account selection + session lease -> upstream connect/send
    //     -> later frames: same account/thread, fresh RPM admission per start
    //     -> close: release connection lease; keep sent exposure/response owners
    //
    // The Arc below pins the root between turns, when pending_usage is empty.
    // A reconnect selects the recorded response owner before opening upstream.
    let mut websocket_session_lease = None::<Arc<super::codex_capacity::SessionLease>>;
    let mut websocket_client_thread = None::<String>;
    let mut websocket_client_cache_key = None::<String>;
    let upstream = if responses_protocol {
        let mut retry_frame = None;
        let mut retry_meta = None;
        let mut failed_accounts = HashSet::new();
        loop {
            let already_admitted = retry_frame.is_some();
            let next = match retry_frame.take() {
                Some(frame) => Some(Ok(DownstreamMessage::Text(frame))),
                None => downstream.recv().await,
            };
            let Some(message) = next else {
                return;
            };
            let message = match message {
                Ok(message) => message,
                Err(_) => return,
            };
            match message {
                DownstreamMessage::Text(text) => {
                    if !already_admitted {
                        match current_websocket_key(control_store.as_ref(), &cpa_caller_credential)
                            .await
                        {
                            Ok(current) => key = current,
                            Err(error) => {
                                let _ = downstream.send(error).await;
                                return;
                            },
                        }
                        if let Err(rejection) = review_deps.global_request_limiter.admit().await {
                            let _ = downstream
                                .send(DownstreamMessage::Text(
                                    rejection.websocket_event().to_string().into(),
                                ))
                                .await;
                            return;
                        }
                    }
                    let (value, use_responses_lite) = match validate_client_frame(
                        &text,
                        &endpoint,
                        guardian_role,
                        &client_version,
                        key.codex_responses_lite_enabled,
                        key.codex_strip_encrypted_content,
                        Some((key.reasoning_effort, key.reasoning_mode)),
                    ) {
                        Ok(frame) => frame,
                        Err(message) => {
                            if downstream
                                .send(local_error_message(&message, "invalid_websocket_request"))
                                .await
                                .is_err()
                            {
                                return;
                            }
                            continue;
                        },
                    };
                    let file_ids = llm_access_codex::files::input_file_ids(&value);
                    let file_owner = match llm_access_codex::files::resolve_file_owner(
                        route_store.as_ref(),
                        &key.key_id,
                        &file_ids,
                    )
                    .await
                    {
                        Ok(owner) => owner,
                        Err(error) => {
                            let _ = downstream
                                .send(local_error_message(&error.message, "invalid_file_reference"))
                                .await;
                            continue;
                        },
                    };
                    let file_routes;
                    let route_candidates = if let Some(owner) = &file_owner {
                        file_routes = route_candidates
                            .iter()
                            .filter(|candidate| candidate.account_name == owner.account_name)
                            .cloned()
                            .collect::<Vec<_>>();
                        if file_routes.is_empty() {
                            let _ = downstream
                                .send(local_error_message(
                                    "file upload account is unavailable for this key",
                                    "file_account_unavailable",
                                ))
                                .await;
                            continue;
                        }
                        &file_routes
                    } else {
                        &route_candidates
                    };
                    let body = Bytes::copy_from_slice(text.as_bytes());
                    let mut meta = match retry_meta.take() {
                        Some(meta) => meta,
                        None => {
                            failed_accounts.clear();
                            ProviderUsageMetadata::from_request_parts(
                                &Method::GET,
                                &usage_uri,
                                &usage_headers,
                                &geoip,
                            )
                            .await
                            .with_request_body(&body, 0)
                            .with_request_activity(
                                Arc::clone(&review_deps.request_activity),
                                &key.key_id,
                            )
                        },
                    };
                    if usage_pre_subtraction_enabled
                        && usage_pre_subtraction_tokens > 0
                        && is_codex_usage_pre_subtraction_candidate(
                            &endpoint,
                            text.as_bytes(),
                            value.get("model").and_then(Value::as_str),
                        )
                    {
                        merge_routing_diagnostics_json(
                            &mut meta,
                            &json!({
                                "codex_usage_pre_subtraction": {
                                    "eligible": true,
                                    "configured_tokens": usage_pre_subtraction_tokens,
                                }
                            })
                            .to_string(),
                        );
                    }
                    meta.last_message_content = extract_last_message_content(&body).ok().flatten();
                    let mut prepared = match websocket_prepared_request(
                        &value,
                        body.clone(),
                        &usage_headers,
                        use_responses_lite,
                        &endpoint,
                        guardian_role,
                    ) {
                        Ok(prepared) => prepared,
                        Err(message) => {
                            let _ = downstream
                                .send(local_error_message(&message, "invalid_websocket_request"))
                                .await;
                            continue;
                        },
                    };
                    if let Err(error) = apply_cpa_execution_request_identity(
                        &mut prepared,
                        &cpa_caller_credential,
                        &usage_headers,
                        &websocket_execution_session_id,
                    ) {
                        tracing::error!(error = %error, "failed to derive Codex websocket CPA session");
                        let _ = downstream
                            .send(local_error_message(
                                "failed to derive Codex websocket session",
                                "gateway_error",
                            ))
                            .await;
                        return;
                    }
                    // Websocket frames carry service_tier just like HTTP bodies, so the
                    // same key/account fast gate and 2x billing must apply here.
                    prepared = match apply_route_fast_policy(&prepared, &route, &mut meta) {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            tracing::error!(error = ?error, "failed to apply Codex websocket fast policy");
                            let _ = downstream
                                .send(local_error_message(
                                    "failed to apply Codex fast-tier policy",
                                    "gateway_error",
                                ))
                                .await;
                            continue;
                        },
                    };
                    let websocket_affinity_id =
                        codex_session_affinity.request_id(&key.key_id, &prepared, &affinity_config);
                    let parent_affinity_id = build_codex_affinity_id(
                        &key.key_id,
                        prepared
                            .affinity_parent_thread_id
                            .as_deref()
                            .or(prepared.forked_from_thread_id.as_deref()),
                        Some(CodexResolvedSessionSource::MetadataThreadId),
                    );
                    let preferred_account = parent_affinity_id
                        .as_ref()
                        .and_then(|id| codex_session_affinity.lookup(id, &affinity_config))
                        .or_else(|| {
                            websocket_affinity_id
                                .as_ref()
                                .and_then(|id| codex_session_affinity.lookup(id, &affinity_config))
                        });
                    let capacity_input = super::codex_capacity_routing::session_input(
                        &key.key_id,
                        &prepared,
                        &usage_headers,
                    );
                    let current_route_overloaded = codex_model_overload_for_route(
                        codex_account_cooldowns.as_ref(),
                        &route,
                        prepared.model.as_deref(),
                    )
                    .is_some();
                    let mut route_changed = false;
                    let ticket_priorities = if key.codex_turn_state_enabled {
                        match review_deps
                            .admin_config_store
                            .get_admin_runtime_config()
                            .await
                        {
                            Ok(config) => Some(
                                review_deps
                                    .codex_turn_state
                                    .routing_priorities(&usage_headers, &config),
                            ),
                            Err(_) => {
                                let _ = downstream
                                    .send(local_error_message(
                                        "Turn-state routing configuration is unavailable",
                                        "gateway_error",
                                    ))
                                    .await;
                                continue;
                            },
                        }
                    } else {
                        None
                    };
                    if preferred_account
                        .as_deref()
                        .is_some_and(|account_name| account_name != route.account_name)
                        || file_owner
                            .as_ref()
                            .is_some_and(|owner| owner.account_name != route.account_name)
                        || current_route_overloaded
                        || defer_session_admission
                        || !failed_accounts.is_empty()
                        || ticket_priorities.as_ref().is_some_and(|priorities| {
                            let current = priorities.get(&route.account_name).copied().unwrap_or(2);
                            route_candidates.iter().any(|candidate| {
                                !failed_accounts.contains(&candidate.account_name)
                                    && priorities
                                        .get(&candidate.account_name)
                                        .copied()
                                        .unwrap_or(2)
                                        < current
                            })
                        })
                    {
                        drop(_account_permit.take());
                        let limit_ids_by_account = HashMap::new();
                        let (selected_route, selected_permit, _) =
                            match super::codex_capacity_routing::select_capacity_route(
                                super::codex_capacity_routing::CapacityRoutingContext {
                                    store: control_store.as_ref(),
                                    limiter: &request_limiter,
                                    rpm: &rpm_limiter,
                                    rpm_exempt: key.codex_account_rpm_exempt,
                                    sessions: &review_deps.codex_session_capacity,
                                    cooldowns: &codex_account_cooldowns,
                                    routes: route_candidates,
                                    failed: &failed_accounts,
                                    preferred: preferred_account.as_deref(),
                                    ticket_priorities: ticket_priorities.as_ref(),
                                    session_counts: None,
                                    selection: CodexRouteSelectionContext {
                                        endpoint: &endpoint,
                                        limit_ids_by_account: &limit_ids_by_account,
                                        requested_model: prepared.model.as_deref(),
                                    },
                                    input: capacity_input.as_ref(),
                                    meta: &mut meta,
                                },
                            )
                            .await
                            {
                                Ok(selection) => selection,
                                Err(response) => {
                                    if let Some(rejection) =
                                        response
                                            .extensions()
                                            .get::<super::codex_capacity::CapacityRejection>()
                                    {
                                        let message = format!(
                                            "{}; retry after {} ms",
                                            rejection.reason, rejection.retry_after_ms
                                        );
                                        let _ = record_codex_usage(
                                            control_store.as_ref(),
                                            &key,
                                            &prepared,
                                            response.status(),
                                            &route,
                                            missing_codex_usage(),
                                            &meta,
                                        )
                                        .await;
                                        let _ = downstream
                                            .send(local_capacity_error_message(
                                                &message,
                                                rejection.reason,
                                                response.status(),
                                                rejection.retry_after_ms,
                                            ))
                                            .await;
                                        return;
                                    }
                                    if let Some(rejection) =
                                        response
                                            .extensions()
                                            .get::<super::codex_admission::AdmissionRejection>()
                                    {
                                        let _ = record_codex_usage(
                                            control_store.as_ref(),
                                            &key,
                                            &prepared,
                                            response.status(),
                                            &route,
                                            missing_codex_usage(),
                                            &meta,
                                        )
                                        .await;
                                        let _ = downstream
                                            .send(local_capacity_error_message(
                                                &rejection.message,
                                                rejection.code,
                                                response.status(),
                                                rejection.retry_after_ms,
                                            ))
                                            .await;
                                        return;
                                    }
                                    let selection_diagnostics = response
                                        .extensions()
                                        .get::<CodexRouteSelectionDiagnostics>(
                                    );
                                    let has_overload_cooldown =
                                        selection_diagnostics.is_some_and(|diagnostics| {
                                            diagnostics.model_overload_cooldown_count > 0
                                        });
                                    let message = selection_diagnostics
                                        .filter(|diagnostics| !diagnostics.reasons.is_empty())
                                        .map(CodexRouteSelectionDiagnostics::unavailable_message)
                                        .unwrap_or_else(|| {
                                            "codex websocket account selection failed".into()
                                        });
                                    let error_code = if has_overload_cooldown {
                                        "server_is_overloaded"
                                    } else {
                                        "bad_gateway"
                                    };
                                    let _ = downstream
                                        .send(local_error_message(&message, error_code))
                                        .await;
                                    return;
                                },
                            };
                        let selected_route_changed = selected_route.account_name
                            != route.account_name
                            || selected_route.rpm_identity != route.rpm_identity
                            || selected_route.map_gpt53_codex_to_spark
                                != route.map_gpt53_codex_to_spark
                            || selected_route.proxy != route.proxy;
                        route = match hydrate_codex_route_for_dispatch(
                            selected_route.clone(),
                            route_store.as_ref(),
                        )
                        .await
                        {
                            Ok(route) => route,
                            Err(_) => {
                                if prepare_websocket_account_retry(
                                    route_candidates,
                                    &selected_route,
                                    &mut failed_accounts,
                                    account_attempt_limit,
                                    capacity_input.as_ref(),
                                    &mut meta,
                                    "route_hydration",
                                    None,
                                ) {
                                    retry_frame = Some(text);
                                    retry_meta = Some(meta);
                                    continue;
                                }
                                meta.capture_error_class("route_hydration");
                                let _ = record_codex_usage(
                                    control_store.as_ref(),
                                    &key,
                                    &prepared,
                                    StatusCode::BAD_GATEWAY,
                                    &selected_route,
                                    missing_codex_usage(),
                                    &meta,
                                )
                                .await;
                                let _ = downstream
                                    .send(local_error_message(
                                        "codex websocket route hydration failed",
                                        "bad_gateway",
                                    ))
                                    .await;
                                return;
                            },
                        };
                        auth = Some(
                            match codex_refresh::ensure_context_for_route(
                                &route,
                                route_store.as_ref(),
                                false,
                            )
                            .await
                            {
                                Ok(context) => {
                                    if context.file_owner(&route.account_name)
                                        != llm_access_core::store::CodexFileOwner::from_route(
                                            &route,
                                        )
                                    {
                                        let _ = downstream
                                            .send(local_error_message(
                                                "Codex account identity changed; retry on a new \
                                                 connection",
                                                "account_identity_changed",
                                            ))
                                            .await;
                                        continue;
                                    }
                                    CodexAuthSnapshot {
                                        access_token: context.access_token,
                                        account_id: context.account_id,
                                        installation_id: route.installation_id.clone(),
                                        is_fedramp_account: context.is_fedramp_account,
                                    }
                                },
                                Err(_) => {
                                    if prepare_websocket_account_retry(
                                        route_candidates,
                                        &route,
                                        &mut failed_accounts,
                                        account_attempt_limit,
                                        capacity_input.as_ref(),
                                        &mut meta,
                                        "account_auth",
                                        None,
                                    ) {
                                        retry_frame = Some(text);
                                        retry_meta = Some(meta);
                                        continue;
                                    }
                                    meta.capture_error_class("account_auth");
                                    let _ = record_codex_usage(
                                        control_store.as_ref(),
                                        &key,
                                        &prepared,
                                        StatusCode::BAD_GATEWAY,
                                        &route,
                                        missing_codex_usage(),
                                        &meta,
                                    )
                                    .await;
                                    let _ = downstream
                                        .send(local_error_message(
                                            "codex account authentication failed",
                                            "bad_gateway",
                                        ))
                                        .await;
                                    return;
                                },
                            },
                        );
                        _account_permit = Some(selected_permit);
                        route_changed = selected_route_changed
                            || defer_session_admission
                            || !failed_accounts.is_empty();
                    }
                    if file_owner
                        .as_ref()
                        .is_some_and(|owner| !owner.matches_route(&route))
                    {
                        let _ = downstream
                            .send(local_error_message(
                                "file upload account identity has changed",
                                "invalid_file_reference",
                            ))
                            .await;
                        continue;
                    }
                    if let Err(error) = force_account_installation_id(
                        &mut prepared,
                        &usage_headers,
                        &route.installation_id,
                    ) {
                        tracing::error!(error = %error, "failed to apply Codex account installation id");
                        let _ = downstream
                            .send(local_error_message(
                                "failed to apply Codex account installation identity",
                                "gateway_error",
                            ))
                            .await;
                        return;
                    }
                    capture_codex_account_installation_id(&mut meta, &route.installation_id);
                    websocket_client_cache_key = prepared
                        .upstream_session_id
                        .clone()
                        .or_else(|| prepared.resolved_session_id.clone());
                    websocket_client_thread =
                        capacity_input.as_ref().map(|input| input.thread.clone());
                    if let Err(error) = super::codex_capacity_routing::project_account_identity(
                        &mut prepared,
                        &usage_headers,
                        &route,
                        &key.key_id,
                        capacity_input.as_ref(),
                        &mut meta,
                        &review_deps.codex_session_capacity,
                    ) {
                        let _ = downstream
                            .send(local_error_message(&error.message, "invalid_websocket_request"))
                            .await;
                        return;
                    }
                    // The wire thread is known only after account admission.
                    align_responses_lite_prefix_ids(&mut prepared);
                    let client_ip = meta.client_ip.clone();
                    if let Some(rejection) = enforce_websocket_content_review(
                        WebsocketReviewInput {
                            gate: moderation_gate.as_ref(),
                            route: &route,
                            key: &key,
                            prepared: &prepared,
                            headers: &usage_headers,
                            body: &body,
                            client_ip: &client_ip,
                            deps: &review_deps,
                        },
                        control_store.as_ref(),
                        &mut meta,
                    )
                    .await
                    {
                        let _ = downstream.send(rejection.into_message()).await;
                        let _ = downstream.send(DownstreamMessage::Close(None)).await;
                        return;
                    }
                    if let Err(error) = apply_route_default_environment(
                        &mut prepared,
                        &route,
                        max_request_body_bytes,
                        SystemTime::now(),
                        &mut meta,
                    ) {
                        tracing::error!(error = %error, "failed to apply Codex account environment");
                        let _ = downstream
                            .send(local_error_message(
                                &error.message,
                                codex_environment_error_type(error.status),
                            ))
                            .await;
                        return;
                    }
                    let reserved = _account_permit
                        .as_mut()
                        .and_then(|permit| permit.codex_rpm.take());
                    let reservation = match reserved.map(Some).map(Ok).unwrap_or_else(|| {
                        super::codex_capacity_routing::reserve_account_rpm(
                            &rpm_limiter,
                            &format!("codex:{}", route.rpm_identity),
                            route.account_request_rpm_limit,
                            key.codex_account_rpm_exempt,
                            Instant::now(),
                        )
                    }) {
                        Ok(reservation) => reservation,
                        Err(rejection) => {
                            if prepare_websocket_account_retry(
                                route_candidates,
                                &route,
                                &mut failed_accounts,
                                usize::MAX,
                                capacity_input.as_ref(),
                                &mut meta,
                                "account_rpm_limit",
                                Some(StatusCode::TOO_MANY_REQUESTS),
                            ) {
                                retry_frame = Some(text);
                                retry_meta = Some(meta);
                                continue;
                            }
                            let message = format!(
                                "codex account RPM limit reached; retry after {} ms",
                                rejection.retry_after.as_millis()
                            );
                            record_websocket_rpm_rejection(
                                control_store.as_ref(),
                                &key,
                                &prepared,
                                &route,
                                &mut meta,
                                rejection,
                            )
                            .await;
                            if downstream
                                .send(local_capacity_error_message(
                                    &message,
                                    "rate_limit_exceeded",
                                    StatusCode::TOO_MANY_REQUESTS,
                                    rejection.retry_after.as_millis() as u64,
                                ))
                                .await
                                .is_err()
                            {
                                return;
                            }
                            continue;
                        },
                    };
                    let injection_auth = auth
                        .as_ref()
                        .expect("admitted account authentication")
                        .access_token
                        .clone();
                    let mut injection = match select_websocket_turn_state(
                        &review_deps,
                        &key,
                        &route,
                        auth.as_ref().expect("admitted account authentication"),
                        &prepared,
                        &usage_headers,
                        None,
                    )
                    .await
                    {
                        Ok(injection) => injection,
                        Err(reason) => {
                            capture_turn_state_failure(&mut meta, reason);
                            super::codex_turn_state::capture_request_classification(
                                &mut meta,
                                &prepared,
                                &usage_headers,
                            );
                            let _ = record_codex_usage(
                                control_store.as_ref(),
                                &key,
                                &prepared,
                                StatusCode::SERVICE_UNAVAILABLE,
                                &route,
                                missing_codex_usage(),
                                &meta,
                            )
                            .await;
                            let _ = downstream
                                .send(local_error_message(reason, "turn_state_unavailable"))
                                .await;
                            return;
                        },
                    };
                    let mut handshake_route = route.clone();
                    if let Some(proxy) = &injection.egress {
                        handshake_route.proxy = proxy.clone();
                    }
                    connection_proxy = handshake_route.proxy.clone();
                    let mut connected = if route_changed || handshake_route.proxy != route.proxy {
                        drop(preconnected_upstream.take());
                        // The handshake itself exposes these IDs. Keep its root
                        // in the ledger even if the upgrade or first frame fails.
                        if let Some(lease) = &meta.session_lease {
                            lease.mark_sent(Instant::now());
                        }

                        match connect_upstream_with_auth_recovery(
                            &upstream_url,
                            &usage_headers,
                            &handshake_route,
                            route_store.as_ref(),
                            &client_version,
                            true,
                            Some(&prepared),
                            auth.as_ref()
                                .expect("admitted account authentication")
                                .clone(),
                        )
                        .await
                        {
                            Ok((upstream, refreshed)) => {
                                auth = Some(refreshed);
                                upstream.socket
                            },
                            Err(failure) => {
                                let retryable = failure.status.is_none_or(|status| {
                                    status.is_server_error()
                                        || matches!(
                                            status,
                                            StatusCode::TOO_MANY_REQUESTS
                                                | StatusCode::REQUEST_TIMEOUT
                                                | StatusCode::UNAUTHORIZED
                                                | StatusCode::FORBIDDEN
                                        )
                                });
                                if retryable
                                    && prepare_websocket_account_retry(
                                        route_candidates,
                                        &route,
                                        &mut failed_accounts,
                                        account_attempt_limit,
                                        capacity_input.as_ref(),
                                        &mut meta,
                                        "websocket_upstream_handshake",
                                        failure.status,
                                    )
                                {
                                    retry_frame = Some(text);
                                    retry_meta = Some(meta);
                                    continue;
                                }
                                injection.capture_connect_failure(&mut meta);
                                tracing::warn!(
                                    account = %route.account_name,
                                    status = failure.status.map(|status| status.as_u16()),
                                    error = %failure.message,
                                    "codex websocket upstream handshake failed after route change"
                                );
                                meta.capture_error_class("websocket_upstream_handshake");
                                meta.error_message = Some(failure.message.clone());
                                let _ = record_codex_usage(
                                    control_store.as_ref(),
                                    &key,
                                    &prepared,
                                    failure.status.unwrap_or(StatusCode::BAD_GATEWAY),
                                    &route,
                                    missing_codex_usage(),
                                    &meta,
                                )
                                .await;
                                let _ = downstream
                                    .send(local_upstream_connect_error_message(&failure))
                                    .await;
                                return;
                            },
                        }
                    } else {
                        preconnected_upstream
                            .take()
                            .expect("responses websocket should retain its preconnected upstream")
                    };
                    if auth
                        .as_ref()
                        .expect("admitted account authentication")
                        .access_token
                        != injection_auth
                    {
                        injection = match select_websocket_turn_state(
                            &review_deps,
                            &key,
                            &route,
                            auth.as_ref().expect("admitted account authentication"),
                            &prepared,
                            &usage_headers,
                            Some(&connection_proxy),
                        )
                        .await
                        {
                            Ok(injection) => injection,
                            Err(reason) => {
                                capture_turn_state_failure(&mut meta, reason);
                                super::codex_turn_state::capture_request_classification(
                                    &mut meta,
                                    &prepared,
                                    &usage_headers,
                                );
                                let _ = record_codex_usage(
                                    control_store.as_ref(),
                                    &key,
                                    &prepared,
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    &route,
                                    missing_codex_usage(),
                                    &meta,
                                )
                                .await;
                                let _ = downstream
                                    .send(local_error_message(reason, "turn_state_unavailable"))
                                    .await;
                                return;
                            },
                        };
                    }
                    injection.capture(&review_deps.codex_turn_state, &mut meta);
                    let upstream_text = websocket_turn_state_text(&prepared, &injection);
                    if let Some(lease) = &meta.session_lease {
                        lease.mark_sent(Instant::now());
                    }
                    meta.upstream_request =
                        llm_access_core::usage::UsageUpstreamRequest::from_http_request(
                            "GET",
                            &reqwest::Url::parse(&upstream_url).expect("validated websocket URL"),
                            &codex_websocket_upstream_headers(
                                &usage_headers,
                                auth.as_ref().expect("admitted account authentication"),
                                &client_version,
                                true,
                                Some(&prepared),
                            ),
                        );
                    super::codex_capacity_routing::capture_account_capacity(
                        &mut meta,
                        &route,
                        &rpm_limiter,
                        key.codex_account_rpm_exempt,
                    );
                    meta.record_upstream_start();
                    if let Some(reservation) = reservation {
                        reservation.commit();
                    }
                    if connected
                        .send(UpstreamMessage::Text(upstream_text.into()))
                        .await
                        .is_err()
                    {
                        if let Some(metrics) = &meta.codex_turn_state_metrics {
                            metrics.failure();
                        }
                        if prepare_websocket_account_retry(
                            route_candidates,
                            &route,
                            &mut failed_accounts,
                            account_attempt_limit,
                            capacity_input.as_ref(),
                            &mut meta,
                            "websocket_send_failed",
                            Some(StatusCode::BAD_GATEWAY),
                        ) {
                            retry_frame = Some(text);
                            retry_meta = Some(meta);
                            continue;
                        }
                        meta.capture_error_class("websocket_send_failed");
                        let _ = record_codex_usage(
                            control_store.as_ref(),
                            &key,
                            &prepared,
                            StatusCode::BAD_GATEWAY,
                            &route,
                            missing_codex_usage(),
                            &meta,
                        )
                        .await;
                        return;
                    }
                    if let Some(affinity_id) = websocket_affinity_id.as_ref() {
                        codex_session_affinity.remember(
                            affinity_id,
                            &route.account_name,
                            &affinity_config,
                        );
                    }
                    websocket_session_id = prepared
                        .upstream_session_id
                        .clone()
                        .or_else(|| prepared.resolved_session_id.clone());
                    websocket_session_lease = meta.session_lease.clone();
                    response_in_flight = true;
                    pending_usage = Some(PendingWebsocketUsage {
                        turn_state: injection,
                        prepared,
                        meta,
                    });
                    break connected;
                },
                DownstreamMessage::Binary(_) => {
                    if downstream
                        .send(local_error_message(
                            "binary Codex websocket frames are not supported",
                            "invalid_websocket_request",
                        ))
                        .await
                        .is_err()
                    {
                        return;
                    }
                },
                DownstreamMessage::Ping(payload) => {
                    if downstream
                        .send(DownstreamMessage::Pong(payload))
                        .await
                        .is_err()
                    {
                        return;
                    }
                },
                DownstreamMessage::Pong(_) => {},
                DownstreamMessage::Close(_) => return,
            }
        }
    } else {
        preconnected_upstream
            .take()
            .expect("non-responses websocket should retain its preconnected upstream")
    };
    let (mut downstream_tx, mut downstream_rx) = downstream.split();
    let (mut upstream_tx, mut upstream_rx) = upstream.split();

    let mut downstream_closed = false;
    loop {
        tokio::select! {
            downstream_message = downstream_rx.next() => {
                let Some(downstream_message) = downstream_message else {
                    downstream_closed = true;
                    let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                    break;
                };
                let message = match downstream_message {
                    Ok(message) => message,
                    Err(_) => {
                        downstream_closed = true;
                        let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                        break;
                    },
                };
                match message {
                    DownstreamMessage::Text(text) => {
                        match current_websocket_key(control_store.as_ref(), &cpa_caller_credential).await {
                            Ok(current) => key = current,
                            Err(error) => {
                                let _ = downstream_tx.send(error).await;
                                let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                                break;
                            }
                        }
                        if responses_protocol {
                            match super::codex_websocket_interrupt::validate_interrupt(
                                text.as_str(), active_response_id.as_deref(),
                            ) {
                                Ok(true) => {
                                    if upstream_tx.send(UpstreamMessage::Text(text.as_str().into())).await.is_err() {
                                        break;
                                    }
                                    continue;
                                },
                                Err(message) => {
                                    if send_local_error(&mut downstream_tx, &message, "invalid_websocket_request").await.is_err() {
                                        break;
                                    }
                                    continue;
                                },
                                Ok(false) => {},
                            }
                        }
                        if let Err(rejection) = review_deps.global_request_limiter.admit().await {
                            let _ = downstream_tx.send(DownstreamMessage::Text(rejection.websocket_event().to_string().into())).await;
                            break;
                        }
                        let (value, use_responses_lite) = match validate_client_frame(
                            &text,
                            &endpoint,
                            guardian_role,
                            &client_version,
                            key.codex_responses_lite_enabled,
                        key.codex_strip_encrypted_content,
                            Some((key.reasoning_effort, key.reasoning_mode)),
                        ) {
                            Ok(frame) => frame,
                            Err(message) => {
                                if send_local_error(&mut downstream_tx, &message, "invalid_websocket_request").await.is_err() {
                                    break;
                                }
                                continue;
                            },
                        };
                        if responses_protocol {
                            if response_in_flight {
                                if send_local_error(&mut downstream_tx, "a response is already in flight on this websocket", "response_in_flight").await.is_err() {
                                    break;
                                }
                                continue;
                            }
                            let file_ids = llm_access_codex::files::input_file_ids(&value);
                            match llm_access_codex::files::resolve_file_owner(route_store.as_ref(), &key.key_id, &file_ids).await {
                                Ok(Some(owner)) if !owner.matches_route(&route) => {
                                    if send_local_error(&mut downstream_tx, "file belongs to a different upstream account; start a new connection", "invalid_file_reference").await.is_err() { break; }
                                    continue;
                                }
                                Err(error) => {
                                    if send_local_error(&mut downstream_tx, &error.message, "invalid_file_reference").await.is_err() { break; }
                                    continue;
                                }
                                _ => {}
                            }
                            let body = Bytes::copy_from_slice(text.as_bytes());
                            let mut meta = ProviderUsageMetadata::from_request_parts(
                                &Method::GET,
                                &usage_uri,
                                &usage_headers,
                                &geoip,
                            )
                            .await
                            .with_request_body(&body, 0)
                            .with_request_activity(Arc::clone(&review_deps.request_activity), &key.key_id);
                            if usage_pre_subtraction_enabled
                                && usage_pre_subtraction_tokens > 0
                                && is_codex_usage_pre_subtraction_candidate(
                                    &endpoint,
                                    text.as_bytes(),
                                    value.get("model").and_then(Value::as_str),
                                )
                            {
                                merge_routing_diagnostics_json(
                                    &mut meta,
                                    &json!({
                                        "codex_usage_pre_subtraction": {
                                            "eligible": true,
                                            "configured_tokens": usage_pre_subtraction_tokens,
                                        }
                                    })
                                    .to_string(),
                                );
                            }
                            meta.last_message_content =
                                extract_last_message_content(&body).ok().flatten();
                            let mut prepared = match websocket_prepared_request(
                                &value,
                                body.clone(),
                                &usage_headers,
                                use_responses_lite,
                                &endpoint,
                                guardian_role,
                            ) {
                                Ok(prepared) => prepared,
                                Err(message) => {
                                    if send_local_error(&mut downstream_tx, &message, "invalid_websocket_request").await.is_err() { break; }
                                    continue;
                                }
                            };
                            if let Some(session_id) = websocket_client_cache_key.as_deref().or(websocket_session_id.as_deref()) {
                                if let Err(message) = pin_websocket_session(&mut prepared, session_id) {
                                    if send_local_error(
                                        &mut downstream_tx,
                                        &message,
                                        "invalid_websocket_request",
                                    )
                                    .await
                                    .is_err()
                                    {
                                        break;
                                    }
                                    continue;
                                }
                            }
                            prepared = match apply_route_fast_policy(&prepared, &route, &mut meta) {
                                Ok(prepared) => prepared,
                                Err(error) => {
                                    tracing::error!(error = ?error, "failed to apply Codex websocket fast policy");
                                    let _ = send_local_error(&mut downstream_tx, "failed to apply Codex fast-tier policy", "gateway_error").await;
                                    continue;
                                },
                            };
                            if let Err(error) =
                                force_account_installation_id(
                                    &mut prepared,
                                    &usage_headers,
                                    &route.installation_id,
                                )
                            {
                                tracing::error!(error = %error, "failed to apply Codex account installation id");
                                if send_local_error(
                                    &mut downstream_tx,
                                    "failed to apply Codex account installation identity",
                                    "gateway_error",
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                                continue;
                            }
                            capture_codex_account_installation_id(
                                &mut meta,
                                &route.installation_id,
                            );
                            if let Some(lease) = &websocket_session_lease {
                                let input = super::codex_capacity_routing::session_input(&key.key_id, &prepared, &usage_headers);
                                if input.as_ref().map(|input| &input.thread) != websocket_client_thread.as_ref() {
                                    let _ = send_local_error(&mut downstream_tx, "thread_id cannot change within an admitted websocket", "invalid_websocket_request").await;
                                    continue;
                                }
                                if input.as_ref().is_some_and(|input| input.continuation && review_deps.codex_session_capacity.continuation_identity(input).as_deref() != Some(route.rpm_identity.as_str())) {
                                    let reason = "session_continuation_unbound";
                                    let _ = super::codex_capacity_routing::capacity_rejection_response(&endpoint, super::codex_capacity::CapacityRejection { reason, roots_used: 0, root_limit: route.session_capacity.max_root_sessions, retry_after_ms: 1 }, &mut meta);
                                    let _ = record_codex_usage(control_store.as_ref(), &key, &prepared, StatusCode::CONFLICT, &route, missing_codex_usage(), &meta).await;
                                    let _ = downstream_tx.send(local_capacity_error_message("response ID does not belong to this admitted thread", reason, StatusCode::CONFLICT, 0)).await;
                                    continue;
                                }
                                meta.session_lease = Some(Arc::clone(lease));
                                let event = json!({"account": route.account_name, "decision": "websocket_reuse", "rpm_exempt": key.codex_account_rpm_exempt, "client_session_id": input.as_ref().map(|input| &input.root), "client_thread_id": websocket_client_thread, "assignment": lease.assignment, "capacity": review_deps.codex_session_capacity.snapshot(&route.rpm_identity, route.session_capacity, Instant::now()), "limits": route.session_capacity, "rpm": rpm_limiter.snapshot(&format!("codex:{}", route.rpm_identity), route.account_request_rpm_limit, Instant::now())});
                                super::usage_meta::append_routing_diagnostic_event(&mut meta, "codex_session_events", event.clone());
                                merge_routing_diagnostics_json(&mut meta, &json!({"codex_session_capacity": event}).to_string());
                            }
                            let identity_input = super::codex_capacity_routing::session_input(&key.key_id, &prepared, &usage_headers);
                            if let Err(error) = super::codex_capacity_routing::project_account_identity(&mut prepared, &usage_headers, &route, &key.key_id, identity_input.as_ref(), &mut meta, &review_deps.codex_session_capacity) {
                                let _ = send_local_error(&mut downstream_tx, &error.message, "invalid_websocket_request").await;
                                continue;
                            }
                            align_responses_lite_prefix_ids(&mut prepared);
                            let client_ip = meta.client_ip.clone();
                            if let Some(rejection) = enforce_websocket_content_review(
                                WebsocketReviewInput {
                                    gate: moderation_gate.as_ref(),
                                    route: &route,
                                    key: &key,
                                    prepared: &prepared,
                                    headers: &usage_headers,
                                    body: &body,
                                    client_ip: &client_ip,
                                    deps: &review_deps,
                                },
                                control_store.as_ref(),
                                &mut meta,
                            )
                            .await
                            {
                                let _ = downstream_tx.send(rejection.into_message()).await;
                                let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                                break;
                            }
                            if let Err(error) = apply_route_default_environment(
                                &mut prepared,
                                &route,
                                max_request_body_bytes,
                                SystemTime::now(),
                                &mut meta,
                            ) {
                                tracing::error!(error = %error, "failed to apply Codex account environment");
                                if send_local_error(
                                    &mut downstream_tx,
                                    &error.message,
                                    codex_environment_error_type(error.status),
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                                continue;
                            }
                            let reservation = match super::codex_capacity_routing::reserve_account_rpm(
                                &rpm_limiter,
                                &format!("codex:{}", route.rpm_identity),
                                route.account_request_rpm_limit,
                                key.codex_account_rpm_exempt,
                                Instant::now(),
                            ) {
                                Ok(reservation) => reservation,
                                Err(rejection) => {
                                    let message = format!(
                                        "codex account RPM limit reached; retry after {} ms",
                                        rejection.retry_after.as_millis()
                                    );
                                    record_websocket_rpm_rejection(control_store.as_ref(), &key, &prepared, &route, &mut meta, rejection).await;
                                    if downstream_tx.send(local_capacity_error_message(&message, "rate_limit_exceeded", StatusCode::TOO_MANY_REQUESTS, rejection.retry_after.as_millis() as u64)).await.is_err() {
                                        break;
                                    }
                                    continue;
                                },
                            };
                            let mut injection = match select_websocket_turn_state(&review_deps, &key, &route,
                                auth.as_ref().expect("admitted account authentication"), &prepared, &usage_headers, None).await {
                                Ok(injection) => injection,
                                Err(reason) => {
                                    capture_turn_state_failure(&mut meta, reason);
                                    super::codex_turn_state::capture_request_classification(&mut meta, &prepared, &usage_headers);
                                    let _ = record_codex_usage(control_store.as_ref(), &key, &prepared, StatusCode::SERVICE_UNAVAILABLE, &route, missing_codex_usage(), &meta).await;
                                    let _ = send_local_error(&mut downstream_tx, reason, "turn_state_unavailable").await;
                                    continue;
                                }
                            };
                            // Each turn uses its freshly selected egress. A ticket promotion or
                            // binding toggle may require a new upstream connection between turns.
                            let desired_proxy = injection.egress.clone().unwrap_or_else(|| route.proxy.clone());
                            if desired_proxy != connection_proxy {
                                let mut handshake_route = route.clone();
                                handshake_route.proxy = desired_proxy.clone();
                                match connect_upstream_with_auth_recovery(&upstream_url, &usage_headers, &handshake_route,
                                    route_store.as_ref(), &client_version, true, Some(&prepared),
                                    auth.as_ref().expect("admitted account authentication").clone()).await {
                                    Ok((connected, refreshed)) => {
                                        let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                                        (upstream_tx, upstream_rx) = connected.socket.split();
                                        connection_proxy = desired_proxy;
                                        auth = Some(refreshed);
                                        injection = match select_websocket_turn_state(&review_deps, &key, &route,
                                            auth.as_ref().expect("refreshed authentication"), &prepared, &usage_headers, Some(&connection_proxy)).await {
                                            Ok(injection) => injection,
                                            Err(reason) => {
                                                capture_turn_state_failure(&mut meta, reason);
                                                super::codex_turn_state::capture_request_classification(&mut meta, &prepared, &usage_headers);
                                                let _ = record_codex_usage(control_store.as_ref(), &key, &prepared, StatusCode::SERVICE_UNAVAILABLE, &route, missing_codex_usage(), &meta).await;
                                                let _ = send_local_error(&mut downstream_tx, reason, "turn_state_unavailable").await;
                                                continue;
                                            }
                                        };
                                    }
                                    Err(failure) => {
                                        injection.capture_connect_failure(&mut meta);
                                        meta.capture_error_class("websocket_upstream_handshake");
                                        meta.error_message = Some(failure.message.clone());
                                        let _ = record_codex_usage(control_store.as_ref(), &key, &prepared,
                                            failure.status.unwrap_or(StatusCode::BAD_GATEWAY), &route, missing_codex_usage(), &meta).await;
                                        let _ = downstream_tx.send(local_upstream_connect_error_message(&failure)).await;
                                        continue;
                                    }
                                }
                            }
                            injection.capture(&review_deps.codex_turn_state, &mut meta);
                            let upstream_text = websocket_turn_state_text(&prepared, &injection);
                            if let Some(lease) = &meta.session_lease { lease.mark_sent(Instant::now()); }
                            meta.upstream_request = llm_access_core::usage::UsageUpstreamRequest::from_http_request("GET", &reqwest::Url::parse(&upstream_url).expect("validated websocket URL"), &codex_websocket_upstream_headers(&usage_headers, auth.as_ref().expect("admitted account authentication"), &client_version, true, Some(&prepared)));
                            super::codex_capacity_routing::capture_account_capacity(&mut meta, &route, &rpm_limiter, key.codex_account_rpm_exempt);
                            meta.record_upstream_start();
                            if let Some(reservation) = reservation { reservation.commit(); }
                            if upstream_tx
                                .send(UpstreamMessage::Text(upstream_text.into()))
                                .await
                                .is_err()
                            {
                                meta.capture_error_class("websocket_send_failed");
                                let _ = record_codex_usage(control_store.as_ref(), &key, &prepared, StatusCode::BAD_GATEWAY, &route, missing_codex_usage(), &meta).await;
                                break;
                            }
                            // The connection keeps its selected account across
                            // continuations; refresh the calling thread's index
                            // so newly spawned descendants inherit that account.
                            if let Some(id) = codex_session_affinity.request_id(&key.key_id, &prepared, &affinity_config) {
                                codex_session_affinity.remember(&id, &route.account_name, &affinity_config);
                            }
                            response_in_flight = true;
                            pending_usage = Some(PendingWebsocketUsage { turn_state: injection, prepared, meta });
                        } else if upstream_tx.send(UpstreamMessage::Text(text.as_str().into())).await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Binary(_) => {
                        if send_local_error(&mut downstream_tx, "binary Codex websocket frames are not supported", "invalid_websocket_request").await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Ping(payload) => {
                        if upstream_tx.send(UpstreamMessage::Ping(payload)).await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Pong(payload) => {
                        if upstream_tx.send(UpstreamMessage::Pong(payload)).await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Close(_) => {
                        downstream_closed = true;
                        let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                        break;
                    },
                }
            },
            upstream_message = upstream_rx.next() => {
                let Some(upstream_message) = upstream_message else {
                    let _ = downstream_tx.send(DownstreamMessage::Close(None)).await;
                    break;
                };
                let message = match upstream_message {
                    Ok(message) => message,
                    Err(_) => {
                        let _ = downstream_tx.send(DownstreamMessage::Close(None)).await;
                        break;
                    },
                };
                match message {
                    UpstreamMessage::Text(text) => {
                        if responses_protocol && response_in_flight {
                            if let Ok(value) = serde_json::from_str::<Value>(text.as_str()) {
                                if value.get("type").and_then(Value::as_str) == Some("response.created") {
                                    active_response_id = value.pointer("/response/id").and_then(Value::as_str).map(str::to_string);
                                }
                            }
                        }
                        if let (Some(pending), Some(observed)) = (pending_usage.as_mut(), super::codex_turn_state::websocket_state_headers(text.as_str())) {
                            review_deps.codex_turn_state.observe(&pending.turn_state, &observed, 200, &mut pending.meta);
                        }
                        let terminal = responses_protocol.then(|| terminal_response_event(text.as_str())).flatten();
                        if let Some(pending) = &pending_usage {
                            if terminal.is_some() || pending.meta.codex_turn_state_metrics.as_ref().is_some_and(|metrics| metrics.needs_first_output()) {
                                super::codex_turn_state::observe_completion(&pending.meta, text.as_str());
                            }
                        }
                        if let Some(lease) = pending_usage.as_ref().and_then(|pending| pending.meta.session_lease.as_ref()) {
                            if let Ok(value) = serde_json::from_str::<Value>(text.as_str()) { lease.remember_response(&value); }
                        }
                        let classified_error = terminal.and_then(|event_type| {
                            classify_codex_sse_event_failure(
                                StatusCode::OK,
                                &HeaderMap::new(),
                                Some(event_type),
                                text.as_str(),
                            )
                        });
                        let review_id = classified_error.as_ref().and_then(|error| {
                            pending_usage.as_ref().and_then(|pending| {
                                maybe_record_codex_upstream_policy_ban(
                                    &moderation_gate,
                                    &key,
                                    &pending.prepared,
                                    &pending.meta,
                                    error,
                                )
                            })
                        });
                        let outbound_text = adjust_websocket_usage_text(
                            text.as_str(),
                            terminal.is_some(),
                            usage_pre_subtraction_tokens_from_meta(
                                pending_usage.as_ref().map(|pending| &pending.meta),
                            ),
                        )
                        .and_then(|text| {
                            review_id
                                .as_deref()
                                .and_then(|review_id| append_websocket_review_id(&text, review_id))
                                .or(Some(text))
                        })
                        .unwrap_or_else(|| {
                            review_id
                            .as_deref()
                            .and_then(|review_id| {
                                append_websocket_review_id(text.as_str(), review_id)
                            })
                            .unwrap_or_else(|| text.to_string())
                        });
                        let outbound_text = pending_usage.as_ref().filter(|pending| !pending.prepared.account_identity_restore_map.is_empty()).and_then(|pending| {
                            let mut value = serde_json::from_str::<Value>(&outbound_text).ok()?;
                            llm_access_codex::request::restore_account_session_identity(&mut value, &pending.prepared.account_identity_restore_map);
                            Some(value.to_string())
                        }).unwrap_or(outbound_text);
                        if terminal.is_some() {
                            response_in_flight = false;
                            active_response_id = None;
                        }
                        if downstream_tx.send(DownstreamMessage::Text(outbound_text.into())).await.is_err() {
                            downstream_closed = true;
                            break;
                        }
                        if let Some((event_type, mut pending)) = terminal.and_then(|event_type| pending_usage.take().map(|pending| (event_type, pending))) {
                            pending.meta.observe_stream_write(text.len(), Some(event_type));
                            let status = if let Some(error) = classified_error.as_ref() {
                                pending.meta.capture_error_class(error.class.as_str());
                                pending.meta.error_message = Some(error.message.clone());
                                pending.meta.error_body = Some(text.to_string());
                                pending.meta.mark_stream_internal_incomplete();
                                codex_status_for_error_class(error.status, error.class)
                            } else if matches!(event_type, "response.completed" | "response.incomplete") {
                                pending.meta.mark_stream_completed_cleanly();
                                StatusCode::OK
                            } else {
                                pending.meta.capture_error_class("upstream_event_failure");
                                pending.meta.error_message = Some("Codex websocket response failed".to_string());
                                pending.meta.error_body = Some(text.to_string());
                                pending.meta.mark_stream_internal_incomplete();
                                StatusCode::BAD_GATEWAY
                            };
                            let usage = extract_usage_from_bytes(text.as_bytes())
                                .unwrap_or_else(missing_codex_usage);
                            if let Err(err) = record_codex_usage(
                                control_store.as_ref(),
                                &key,
                                &pending.prepared,
                                status,
                                &route,
                                usage,
                                &pending.meta,
                            )
                            .await
                            {
                                tracing::warn!(
                                    key_id = %key.key_id,
                                    account = %route.account_name,
                                    error = %err,
                                    "failed to record Codex websocket usage"
                                );
                            }
                        }
                        if review_id.is_some() {
                            let _ = downstream_tx.send(DownstreamMessage::Close(None)).await;
                            let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                            break;
                        }
                    },
                    UpstreamMessage::Binary(payload) => {
                        if downstream_tx.send(DownstreamMessage::Binary(payload.as_ref().to_vec().into())).await.is_err() {
                            downstream_closed = true;
                            break;
                        }
                    },
                    UpstreamMessage::Ping(payload) => {
                        if downstream_tx.send(DownstreamMessage::Ping(payload.as_ref().to_vec().into())).await.is_err() {
                            downstream_closed = true;
                            break;
                        }
                    },
                    UpstreamMessage::Pong(payload) => {
                        if downstream_tx.send(DownstreamMessage::Pong(payload.as_ref().to_vec().into())).await.is_err() {
                            downstream_closed = true;
                            break;
                        }
                    },
                    UpstreamMessage::Close(_) => {
                        let _ = downstream_tx.send(DownstreamMessage::Close(None)).await;
                        break;
                    },
                    UpstreamMessage::Frame(_) => {},
                }
            },
        }
    }
    if let Some(mut pending) = pending_usage {
        if downstream_closed {
            if let Some(metrics) = &pending.meta.codex_turn_state_metrics {
                metrics.cancel();
            }
        }
        pending.meta.capture_error_class("websocket_disconnect");
        pending.meta.error_message =
            Some("Codex websocket disconnected before terminal response".to_string());
        pending.meta.mark_stream_internal_incomplete();
        if let Err(err) = record_codex_usage(
            control_store.as_ref(),
            &key,
            &pending.prepared,
            StatusCode::BAD_GATEWAY,
            &route,
            missing_codex_usage(),
            &pending.meta,
        )
        .await
        {
            tracing::warn!(
                key_id = %key.key_id,
                account = %route.account_name,
                error = %err,
                "failed to record interrupted Codex websocket usage"
            );
        }
    }
}

fn websocket_prepared_request(
    value: &Value,
    client_request_body: Bytes,
    headers: &HeaderMap,
    use_responses_lite: bool,
    endpoint: &str,
    guardian_role: Option<CodexGuardianRole>,
) -> Result<PreparedGatewayRequest, String> {
    let canonical_body = Bytes::from(value.to_string());
    let identity =
        resolve_codex_request_identity(headers, Some(value)).map_err(|error| error.message)?;
    let resolved_session = identity.session;
    Ok(PreparedGatewayRequest {
        original_path: endpoint.to_string(),
        upstream_path: if guardian_role.is_some() {
            "/v1/responses".to_string()
        } else {
            endpoint.to_string()
        },
        method: Method::GET,
        client_request_body: Some(client_request_body),
        request_body: canonical_body.clone(),
        model: value
            .get("model")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        client_visible_model: None,
        wants_stream: true,
        force_upstream_stream: false,
        content_type: "application/json".to_string(),
        response_adapter: GatewayResponseAdapter::Responses,
        use_responses_lite,
        thread_anchor: value
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        resolved_session_id: resolved_session.as_ref().map(|session| session.id.clone()),
        resolved_session_source: resolved_session.as_ref().map(|session| session.source),
        upstream_session_id: resolved_session.as_ref().map(|session| session.id.clone()),
        upstream_identity_headers: None,
        strip_account_bound_turn_state: false,
        account_identity_restore_map: Default::default(),
        forked_from_thread_id: identity.forked_from_thread_id,
        affinity_thread_id: identity.thread_id,
        affinity_parent_thread_id: identity.parent_thread_id,
        tool_name_restore_map: BTreeMap::new(),
        billable_multiplier: 1,
        last_message_content: extract_last_message_content(&canonical_body).ok().flatten(),
        guardian_role,
    })
}

fn pin_websocket_session(
    prepared: &mut PreparedGatewayRequest,
    session_id: &str,
) -> Result<(), String> {
    let mut value = serde_json::from_slice::<Value>(&prepared.request_body)
        .map_err(|_| "Codex websocket frame is not valid JSON".to_string())?;
    let root = value
        .as_object_mut()
        .ok_or_else(|| "Codex websocket frame must be a JSON object".to_string())?;
    if let Some(existing) = root
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if existing != session_id {
            return Err("prompt_cache_key cannot change within a websocket session".to_string());
        }
    } else {
        root.insert("prompt_cache_key".to_string(), Value::String(session_id.to_string()));
    }
    prepared.request_body = Bytes::from(
        serde_json::to_vec(&value)
            .map_err(|_| "failed to encode Codex websocket frame".to_string())?,
    );
    prepared.thread_anchor = Some(session_id.to_string());
    prepared.upstream_session_id = Some(session_id.to_string());
    if prepared.resolved_session_id.is_none() {
        prepared.resolved_session_id = Some(session_id.to_string());
        prepared.resolved_session_source = Some(CodexResolvedSessionSource::CpaDerived);
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct WebsocketReviewInput<'a> {
    gate: &'a ModerationGate,
    route: &'a ProviderCodexRoute,
    key: &'a AuthenticatedKey,
    prepared: &'a PreparedGatewayRequest,
    headers: &'a HeaderMap,
    body: &'a Bytes,
    client_ip: &'a str,
    deps: &'a ProviderDispatchDeps,
}

fn capture_websocket_review_diagnostics(
    meta: &mut ProviderUsageMetadata,
    diagnostics: Option<Value>,
) {
    if let Some(diagnostics) = diagnostics {
        merge_routing_diagnostics_json(meta, &diagnostics.to_string());
    }
}

enum WebsocketReviewDenied {
    Local { message: String, error_type: &'static str },
    ReviewError(Box<super::structured_review::ReviewErrorResponse>),
}

impl WebsocketReviewDenied {
    fn into_message(self) -> DownstreamMessage {
        match self {
            Self::Local {
                message,
                error_type,
            } => local_error_message(&message, error_type),
            Self::ReviewError(response) => {
                // The HTTP upgrade has completed: carry the terminal HTTP
                // status and retry hint in a Responses websocket error event.
                let body = serde_json::from_slice::<Value>(&response.body).ok();
                let error = body.as_ref().and_then(|body| body.get("error")).cloned()
                    .unwrap_or_else(|| json!({"type":"rate_limit_error", "message":String::from_utf8_lossy(&response.body)}));
                let mut event =
                    json!({"type":"error", "status":response.status.as_u16(), "error":error});
                if let Some(value) = response
                    .headers
                    .get(header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok())
                {
                    event["headers"] = json!({"retry-after":value});
                }
                DownstreamMessage::Text(event.to_string().into())
            },
        }
    }
}

async fn record_websocket_review_rejection(
    control_store: &dyn ControlStore,
    input: WebsocketReviewInput<'_>,
    meta: &mut ProviderUsageMetadata,
    status: StatusCode,
    error_class: &str,
    message: &str,
    session_blocked: bool,
) {
    meta.capture_error_class(error_class);
    meta.error_message = Some(message.to_string());
    if session_blocked {
        meta.mark_session_blocked();
    }
    meta.mark_stream_internal_incomplete();
    if let Err(err) = record_codex_usage(
        control_store,
        input.key,
        input.prepared,
        status,
        input.route,
        missing_codex_usage(),
        meta,
    )
    .await
    {
        tracing::warn!(
            key_id = %input.key.key_id,
            account = %input.route.account_name,
            error = %err,
            "failed to record rejected Codex websocket review"
        );
    }
}

async fn enforce_websocket_content_review(
    input: WebsocketReviewInput<'_>,
    control_store: &dyn ControlStore,
    meta: &mut ProviderUsageMetadata,
) -> Option<WebsocketReviewDenied> {
    match websocket_content_review(input).await {
        CodexContentGate::Allow {
            diagnostics,
        } => {
            capture_websocket_review_diagnostics(meta, diagnostics);
            None
        },
        CodexContentGate::Block {
            review_id,
            diagnostics,
            source: _,
        } => {
            capture_websocket_review_diagnostics(meta, diagnostics);
            let message = moderation_blocked_message(&review_id);
            record_websocket_review_rejection(
                control_store,
                input,
                meta,
                StatusCode::FORBIDDEN,
                "content_policy_violation",
                &message,
                true,
            )
            .await;
            Some(WebsocketReviewDenied::Local {
                message,
                error_type: "content_policy_violation",
            })
        },
        CodexContentGate::ReviewFailed {
            review_id,
            failure,
            diagnostics,
        } => {
            capture_websocket_review_diagnostics(meta, Some(diagnostics));
            if let Some(response) = &failure.terminal_response {
                super::usage_meta::capture_response_body(
                    meta,
                    &String::from_utf8_lossy(&response.body),
                );
            }
            record_websocket_review_rejection(
                control_store,
                input,
                meta,
                failure.status(),
                failure.kind,
                &failure.message,
                false,
            )
            .await;
            if let Some(response) = failure.terminal_response {
                return Some(WebsocketReviewDenied::ReviewError(response));
            }
            Some(WebsocketReviewDenied::Local {
                message: format!(
                    "Content review is temporarily unavailable. Review id: {review_id}."
                ),
                error_type: "gateway_error",
            })
        },
    }
}

async fn websocket_content_review(input: WebsocketReviewInput<'_>) -> CodexContentGate {
    let WebsocketReviewInput {
        gate,
        route,
        key,
        prepared,
        headers,
        body,
        client_ip,
        deps,
    } = input;
    let session_id = prepared
        .resolved_session_id
        .as_deref()
        .or(prepared.upstream_session_id.as_deref());
    let parent_thread_id = llm_access_codex::request::resolve_codex_thread_id(headers)
        .or_else(|| session_id.map(ToString::to_string));
    let source_identity =
        session_id
            .zip(parent_thread_id.as_deref())
            .map(|(session_id, parent_thread_id)| super::structured_review::ReviewSourceIdentity {
                session_id,
                parent_thread_id,
            });
    if let ModerationDecision::Block {
        review_id,
    } = enforce_existing_moderation_ban(
        gate,
        MODERATION_PROVIDER_CODEX,
        &key.key_id,
        session_id,
        body,
    ) {
        return CodexContentGate::Block {
            review_id,
            diagnostics: None,
            source: super::codex_content_review::ModerationBlockSource::ExistingBan,
        };
    }
    let model = prepared.model.as_deref().unwrap_or_default();
    let moderation_request = || ModerationRequest {
        provider: MODERATION_PROVIDER_CODEX,
        key,
        session_id,
        endpoint: &prepared.original_path,
        model,
        headers,
        body,
        client_ip,
    };
    let review_input = || CodexContentReviewInput {
        client_body: body,
        normalized_body: &prepared.request_body,
        source_identity,
        excluded_codex_account_name: Some(&route.account_name),
    };
    let ordinary =
        screen_key_moderation(route.moderation_enabled, gate, moderation_request(), || {
            moderation_text_for_json_body(body).unwrap_or_default()
        });
    let dynamic = screen_key_codex_dynamic_cyber_moderation(
        route.moderation_enabled,
        gate,
        moderation_request(),
        || moderation_text_for_codex_dynamic_body(&prepared.request_body).unwrap_or_default(),
    );
    apply_codex_content_reviews([ordinary, dynamic], gate, key, review_input(), deps).await
}

fn append_websocket_review_id(text: &str, review_id: &str) -> Option<String> {
    let mut value = serde_json::from_str::<Value>(text).ok()?;
    let pointer = ["/response/error/message", "/error/message"]
        .into_iter()
        .find(|pointer| value.pointer(pointer).is_some())?;
    let message = value.pointer(pointer)?.as_str()?.trim();
    let replacement = format!("{message} Moderation review id: {review_id}.");
    *value.pointer_mut(pointer)? = Value::String(replacement);
    serde_json::to_string(&value).ok()
}

fn usage_pre_subtraction_tokens_from_meta(meta: Option<&ProviderUsageMetadata>) -> u64 {
    meta.and_then(|meta| meta.routing_diagnostics_json.as_deref())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get("codex_usage_pre_subtraction").cloned())
        .and_then(|value| value.get("configured_tokens").and_then(Value::as_u64))
        .unwrap_or(0)
}

fn adjust_websocket_usage_text(text: &str, terminal: bool, amount: u64) -> Option<String> {
    if !terminal || amount == 0 {
        return Some(text.to_string());
    }
    let mut value = serde_json::from_str::<Value>(text).ok()?;
    if subtract_openai_usage_in_value(&mut value, amount) == 0 {
        return Some(text.to_string());
    }
    serde_json::to_string(&value).ok()
}

async fn select_websocket_turn_state(
    deps: &ProviderDispatchDeps,
    key: &AuthenticatedKey,
    route: &ProviderCodexRoute,
    auth: &CodexAuthSnapshot,
    prepared: &PreparedGatewayRequest,
    headers: &HeaderMap,
    bound_proxy: Option<&Option<llm_access_core::store::ProviderProxyConfig>>,
) -> Result<super::codex_turn_state::Injection, &'static str> {
    let config = deps
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .map_err(|_| "turn_state_config_unavailable")?;
    let mut injection = deps
        .codex_turn_state
        .select(key, route, auth, prepared, headers, &config)?;
    injection.mark_websocket();
    if injection.requires_model_fallback() {
        return Err("turn_state_http_required");
    }
    if let Some(proxy) = bound_proxy {
        injection.bind_websocket_egress(proxy)?;
    }
    Ok(injection)
}

fn websocket_turn_state_text(
    prepared: &PreparedGatewayRequest,
    injection: &super::codex_turn_state::Injection,
) -> String {
    let mut body: Value =
        serde_json::from_slice(&prepared.request_body).expect("validated websocket body");
    injection.apply_body(&mut body, true);
    body.to_string()
}

fn capture_turn_state_failure(meta: &mut ProviderUsageMetadata, reason: &str) {
    meta.capture_error_class("turn_state_unavailable");
    merge_routing_diagnostics_json(
        meta,
        &json!({"codex_turn_state": {"injected": false, "outcome": reason}}).to_string(),
    );
}

fn validate_client_frame(
    text: &str,
    endpoint: &str,
    guardian_role: Option<CodexGuardianRole>,
    client_version: &str,
    responses_lite_enabled: bool,
    strip_encrypted_content: bool,
    reasoning_policy: Option<(
        llm_access_core::store::KeyReasoningEffort,
        llm_access_core::store::KeyReasoningMode,
    )>,
) -> Result<(Value, bool), String> {
    if text.len() > MAX_WEBSOCKET_MESSAGE_BYTES {
        return Err("Codex websocket frame is too large".to_string());
    }
    let mut value = serde_json::from_str::<Value>(text)
        .map_err(|err| format!("Codex websocket frame is not valid JSON: {err}"))?;
    let use_responses_lite = if is_responses_inference_path(endpoint) {
        prepare_responses_websocket_request_for_role(
            &mut value,
            CodexRequestPolicy {
                strip_encrypted_content,
                reasoning_effort: reasoning_policy.map(|(effort, _)| effort),
                reasoning_mode: reasoning_policy.map(|(_, mode)| mode).unwrap_or_default(),
                client_version,
                responses_lite_enabled,
            },
            guardian_role,
        )
        .map_err(|err| err.message)?
    } else if value
        .as_object()
        .and_then(|root| root.get("type"))
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(|event_type| event_type.is_empty())
    {
        return Err("realtime websocket frame requires a non-empty string `type`".to_string());
    } else {
        false
    };
    Ok((value, use_responses_lite))
}

fn terminal_response_event(text: &str) -> Option<&'static str> {
    serde_json::from_str::<Value>(text)
        .ok()
        .and_then(|value| {
            value
                .get("type")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .and_then(|event_type| match event_type.as_str() {
            "response.completed" => Some("response.completed"),
            "response.incomplete" => Some("response.incomplete"),
            "response.failed" => Some("response.failed"),
            "error" => Some("error"),
            _ => None,
        })
}

fn codex_environment_error_type(status: StatusCode) -> &'static str {
    if status.is_client_error() {
        "invalid_websocket_request"
    } else {
        "gateway_error"
    }
}

// A socket can outlive a key-policy edit. Recheck the cached authentication
// snapshot before each new request, before admitting any Codex generation.
async fn current_websocket_key(
    control_store: &dyn ControlStore,
    secret: &str,
) -> Result<AuthenticatedKey, DownstreamMessage> {
    match control_store.authenticate_bearer_secret(secret).await {
        Ok(Some(key)) if key.codex_fallback.enabled || key.moderation_fallback_enabled => {
            Err(local_error_message(
                "This key now requires HTTP Responses; retry with POST /v1/responses and full \
                 history.",
                "websocket_http_required",
            ))
        },
        Ok(Some(key)) => Ok(key),
        _ => Err(local_error_message(
            "Unable to verify the current key routing policy; reconnect before retrying.",
            "key_policy_unavailable",
        )),
    }
}

async fn send_local_error(
    downstream: &mut futures_util::stream::SplitSink<WebSocket, DownstreamMessage>,
    message: &str,
    code: &str,
) -> Result<(), axum::Error> {
    downstream.send(local_error_message(message, code)).await
}

fn local_error_message(message: &str, code: &str) -> DownstreamMessage {
    DownstreamMessage::Text(
        json!({
            "type": "error",
            "error": {
                "message": message,
                "type": "invalid_request_error",
                "code": code,
            }
        })
        .to_string()
        .into(),
    )
}

fn local_capacity_error_message(
    message: &str,
    code: &str,
    status: StatusCode,
    retry_after_ms: u64,
) -> DownstreamMessage {
    let mut event = json!({"type":"error", "status":status.as_u16(), "error":{"type":if status == StatusCode::TOO_MANY_REQUESTS { "rate_limit_error" } else { "invalid_request_error" }, "code":code, "message":message}});
    if status == StatusCode::TOO_MANY_REQUESTS {
        event["headers"] = json!({"retry-after":retry_after_ms.div_ceil(1000).max(1).to_string()});
    }
    DownstreamMessage::Text(event.to_string().into())
}

fn local_upstream_connect_error_message(failure: &UpstreamConnectFailure) -> DownstreamMessage {
    let headers = failure
        .headers
        .iter()
        .filter(|(name, _)| {
            is_forwardable_upstream_websocket_header(&name.as_str().to_ascii_lowercase())
        })
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.as_str().to_string(), Value::String(value.to_string())))
        })
        .collect::<serde_json::Map<_, _>>();
    let mut event = json!({
        "type": "error",
        "error": {
            "code": "upstream_websocket_handshake_failed",
            "message": failure.message,
        },
    });
    if let Some(status) = failure.status {
        event["status"] = Value::from(status.as_u16());
    }
    if !headers.is_empty() {
        event["headers"] = Value::Object(headers);
    }
    DownstreamMessage::Text(event.to_string().into())
}


async fn record_websocket_rpm_rejection(
    control: &dyn ControlStore,
    key: &AuthenticatedKey,
    prepared: &PreparedGatewayRequest,
    route: &ProviderCodexRoute,
    meta: &mut ProviderUsageMetadata,
    rejection: super::RpmLimitRejection,
) {
    meta.capture_error_class("account_rpm_limit");
    meta.error_message = Some(format!(
        "account RPM {}/{}; retry after {} ms",
        rejection.observed,
        rejection.limit,
        rejection.retry_after.as_millis()
    ));
    super::usage_meta::append_routing_diagnostic_event(
        meta,
        "codex_session_events",
        json!({"account": route.account_name, "decision": "reject", "reason": "account_rpm_limit", "rpm": {"observed": rejection.observed, "limit": rejection.limit, "retry_after_ms": rejection.retry_after.as_millis() as u64}}),
    );
    let _ = record_codex_usage(
        control,
        key,
        prepared,
        StatusCode::TOO_MANY_REQUESTS,
        route,
        missing_codex_usage(),
        meta,
    )
    .await;
}


/// Before the first upstream frame reaches the client, a handshake/send failure
/// may select another identity. A continuation cannot leave its response owner.
#[allow(
    clippy::too_many_arguments,
    reason = "precommit retry needs route scope, ownership, budget and usage context"
)]
fn prepare_websocket_account_retry(
    routes: &[ProviderCodexRoute],
    route: &ProviderCodexRoute,
    failed: &mut HashSet<String>,
    attempt_limit: usize,
    input: Option<&super::codex_capacity::SessionInput>,
    meta: &mut ProviderUsageMetadata,
    reason: &str,
    status: Option<StatusCode>,
) -> bool {
    if input.is_some_and(|input| input.continuation) {
        return false;
    }
    failed.extend(
        routes
            .iter()
            .filter(|candidate| candidate.rpm_identity == route.rpm_identity)
            .map(|candidate| candidate.account_name.clone()),
    );
    let attempts = routes
        .iter()
        .filter(|candidate| failed.contains(&candidate.account_name))
        .map(|candidate| &candidate.rpm_identity)
        .collect::<HashSet<_>>()
        .len();
    if attempts >= attempt_limit
        || !routes
            .iter()
            .any(|candidate| !failed.contains(&candidate.account_name))
    {
        return false;
    }
    meta.mark_failover();
    super::usage_meta::append_routing_diagnostic_event(
        meta,
        "codex_session_events",
        json!({"decision":"retry_account", "account":route.account_name, "reason":reason, "status":status.map(|status| status.as_u16()), "phase":"upstream_precommit"}),
    );
    true
}

#[cfg(test)]
mod tests {
    #[test]
    fn guardian_frames_use_body_parent_identity_for_account_affinity() {
        let affinity = super::super::CodexSessionAffinity::default();
        let config = super::super::CodexAffinityRuntimeConfig::default();
        let mut root_headers = HeaderMap::new();
        root_headers.insert("session-id", "root-session".parse().expect("header"));
        root_headers.insert("thread-id", "parent-thread".parse().expect("header"));
        let frame = json!({"type":"response.create", "model":"gpt-5.5", "input":[{"role":"user", "content":"hello"}]});
        let root = websocket_prepared_request(
            &frame,
            Bytes::from(frame.to_string()),
            &root_headers,
            false,
            "/v1/responses",
            None,
        )
        .expect("parent frame");
        let id = affinity
            .request_id("key-a", &root, &config)
            .expect("parent affinity");
        affinity.remember(&id, "account-a", &config);
        let mut child = frame;
        child["model"] = json!("gpt-6-astra");
        child["tool_choice"] = json!("none");
        child["instructions"] = json!("Guardian instructions");
        child["client_metadata"] = json!({"x-codex-turn-metadata":json!({"session_id":"root-session", "thread_id":"child", "parent_thread_id":"parent-thread"}).to_string()});
        let endpoint = "/v1/guardian-classifier";
        let role = Some(CodexGuardianRole::Classifier);
        let (wire, lite) =
            validate_client_frame(&child.to_string(), endpoint, role, "0.153.4", true, false, None)
                .expect("Guardian frame");
        let prepared = websocket_prepared_request(
            &wire,
            Bytes::from(child.to_string()),
            &root_headers,
            lite,
            endpoint,
            role,
        )
        .expect("child frame");
        // Guardian dials `/responses` upstream while usage keeps the client path.
        assert_eq!(prepared.upstream_path, "/v1/responses");
        assert_eq!(prepared.original_path, endpoint);
        let child_id = affinity
            .request_id("key-a", &prepared, &config)
            .expect("child affinity");
        assert_ne!(id, child_id);
        let parent_id = build_codex_affinity_id(
            "key-a",
            prepared.affinity_parent_thread_id.as_deref(),
            Some(CodexResolvedSessionSource::MetadataThreadId),
        )
        .expect("parent lookup");
        assert_eq!(affinity.lookup(&parent_id, &config).as_deref(), Some("account-a"));
        let other_key = build_codex_affinity_id(
            "key-b",
            prepared.affinity_parent_thread_id.as_deref(),
            Some(CodexResolvedSessionSource::MetadataThreadId),
        )
        .expect("other key");
        assert!(affinity.lookup(&other_key, &config).is_none());
    }
    use super::*;

    #[test]
    fn normalizes_supported_native_and_alias_paths() {
        assert_eq!(normalized_websocket_path("/v1/responses").as_deref(), Some("/v1/responses"));
        assert_eq!(
            normalized_websocket_path("/api/llm-gateway/v1/realtime").as_deref(),
            Some("/v1/realtime")
        );
        assert_eq!(
            normalized_websocket_path("/api/codex-gateway/live/call-1").as_deref(),
            Some("/v1/live/call-1")
        );
        assert_eq!(
            normalized_websocket_path("/v1/live/call-1").as_deref(),
            Some("/v1/live/call-1")
        );
    }

    #[test]
    fn upstream_websocket_enables_permessage_deflate() {
        let config = upstream_websocket_config();
        assert!(config.extensions.permessage_deflate.is_some());
    }

    #[tokio::test]
    async fn upstream_connect_offers_deflate_and_captures_terminal_http_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind websocket test server");
        let address = listener.local_addr().expect("websocket test address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept websocket client");
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer).await.expect("read handshake");
                assert!(read > 0, "websocket handshake ended before its headers");
                request.extend_from_slice(&buffer[..read]);
            }

            let body = br#"{"error":"session ended"}"#;
            let response = format!(
                "HTTP/1.1 410 Gone\r\ncontent-type: application/json\r\nx-request-id: \
                 request-1\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("write response headers");
            stream.write_all(body).await.expect("write response body");
            String::from_utf8(request).expect("handshake should be UTF-8")
        });

        let failure = match connect_upstream(
            &format!("ws://{address}/v1/live/call-1"),
            HeaderMap::new(),
            None,
        )
        .await
        {
            Ok(_) => panic!("410 handshake must fail"),
            Err(failure) => failure,
        };
        let request = server.await.expect("websocket test server task");

        assert!(request
            .to_ascii_lowercase()
            .contains("sec-websocket-extensions: permessage-deflate"));
        assert_eq!(failure.status, Some(StatusCode::GONE));
        assert_eq!(failure.body.as_deref(), Some(br#"{"error":"session ended"}"#.as_slice()));
        assert_eq!(failure.headers["x-request-id"], "request-1");
    }

    #[tokio::test]
    async fn upstream_transport_retry_recovers_after_proxy_like_disconnect() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind websocket retry server");
        let address = listener.local_addr().expect("websocket retry address");
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.expect("accept websocket client");
                let mut request = Vec::new();
                let mut buffer = [0_u8; 4096];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let read = stream.read(&mut buffer).await.expect("read handshake");
                    assert!(read > 0, "websocket handshake ended before its headers");
                    request.extend_from_slice(&buffer[..read]);
                }
                if attempt == 0 {
                    continue;
                }
                let request = String::from_utf8(request).expect("handshake should be UTF-8");
                let key = request
                    .lines()
                    .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
                    .expect("websocket key");
                let accept = tungstenite::handshake::derive_accept_key(key.trim().as_bytes());
                let response = format!(
                    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: \
                     Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                );
                stream
                    .write_all(response.as_bytes())
                    .await
                    .expect("write websocket handshake");
            }
        });

        let upstream = connect_upstream_with_transport_retry(
            &format!("ws://{address}/v1/live/call-1"),
            HeaderMap::new(),
            None,
        )
        .await
        .expect("transport retry should recover");
        drop(upstream);
        server.await.expect("retry server task");
    }

    #[test]
    fn successful_handshake_forwards_current_codex_response_metadata() {
        let mut source = HeaderMap::new();
        source.insert("x-codex-turn-state", "turn-state".parse().expect("turn state"));
        source.insert("x-reasoning-included", "true".parse().expect("reasoning included"));
        source.insert("openai-model", "gpt-5.6-sol".parse().expect("model"));
        source.insert(header::CONTENT_TYPE, "application/json".parse().expect("content type"));
        source.insert(
            header::SEC_WEBSOCKET_ACCEPT,
            "upstream-accept".parse().expect("websocket accept"),
        );
        let mut target = HeaderMap::new();

        copy_upstream_websocket_headers(&mut target, &source, false);

        assert_eq!(target["x-codex-turn-state"], "turn-state");
        assert_eq!(target["x-reasoning-included"], "true");
        assert_eq!(target["openai-model"], "gpt-5.6-sol");
        assert!(!target.contains_key(header::CONTENT_TYPE));
        assert!(!target.contains_key(header::SEC_WEBSOCKET_ACCEPT));
    }

    #[test]
    fn realtime_terminal_handshake_status_and_diagnostics_are_preserved() {
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "request-1".parse().expect("request id"));
        headers.insert(header::CONTENT_TYPE, "application/json".parse().expect("content type"));
        headers.insert(
            header::SEC_WEBSOCKET_ACCEPT,
            "upstream-accept".parse().expect("websocket accept"),
        );
        headers.insert(header::SET_COOKIE, "private=value".parse().expect("set-cookie"));
        let response = upstream_connect_failure_response(UpstreamConnectFailure {
            status: Some(StatusCode::GONE),
            headers,
            body: Some(br#"{"error":"session ended"}"#.to_vec()),
            message: "websocket handshake returned 410 Gone".to_string(),
        });

        assert_eq!(response.status(), StatusCode::GONE);
        assert_eq!(response.headers()["x-request-id"], "request-1");
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert!(!response
            .headers()
            .contains_key(header::SEC_WEBSOCKET_ACCEPT));
        assert!(!response.headers().contains_key(header::SET_COOKIE));
    }

    #[test]
    fn routed_reconnect_error_keeps_the_upstream_status_envelope() {
        let failure = UpstreamConnectFailure {
            status: Some(StatusCode::UPGRADE_REQUIRED),
            headers: HeaderMap::from_iter([
                (
                    "x-request-id".parse().expect("header name"),
                    "request-1".parse().expect("header value"),
                ),
                (header::SET_COOKIE, "private=value".parse().expect("set-cookie")),
            ]),
            body: None,
            message: "websocket handshake returned 426 Upgrade Required".to_string(),
        };
        let DownstreamMessage::Text(message) = local_upstream_connect_error_message(&failure)
        else {
            panic!("expected a text websocket error");
        };
        let value: Value = serde_json::from_str(&message).expect("wrapped error JSON");

        assert_eq!(value["type"], "error");
        assert_eq!(value["status"], 426);
        assert_eq!(value["error"]["code"], "upstream_websocket_handshake_failed");
        assert_eq!(value["headers"]["x-request-id"], "request-1");
        assert!(value["headers"].get("set-cookie").is_none());
    }

    #[test]
    fn responses_websocket_validates_the_effective_key_policy() {
        use llm_access_core::store::KeyReasoningEffort;
        for (model, effort, expected) in [
            ("gpt-5.6-sol", KeyReasoningEffort::Medium, "medium"),
            ("gpt-5.5", KeyReasoningEffort::Max, "xhigh"),
        ] {
            let frame = json!({
                "type":"response.create", "model":model,
                "reasoning":{"effort":"none"},
                "input":[
                    {"type":"agent_message","author":"/root","recipient":"/root/worker","content":[{"type":"input_text","text":"Readable message"},{"type":"encrypted_content","encrypted_content":"opaque"}]},
                    {"role":"user","content":"hello"}
                ]
            }).to_string();
            let (value, _) = validate_client_frame(
                &frame,
                "/v1/responses",
                None,
                llm_access_core::store::DEFAULT_CODEX_CLIENT_VERSION,
                true,
                true,
                Some((effort, llm_access_core::store::KeyReasoningMode::Force)),
            )
            .expect("key policy must precede validation");
            assert_eq!(value["reasoning"]["effort"], expected);
            let agent = value["input"]
                .as_array()
                .expect("input")
                .iter()
                .find(|item| item["type"] == "agent_message")
                .expect("readable message remains");
            assert_eq!(agent["content"], json!([{"type":"input_text","text":"Readable message"}]));
        }
    }

    #[test]
    fn rejects_invalid_frames_before_upstream_dispatch() {
        let error = validate_client_frame(
            r#"{"type":"response.create","model":"gpt-5.5","input":[],"unknown":true}"#,
            "/v1/responses",
            None,
            "0.146.0",
            true,
            false,
            None,
        )
        .expect_err("unknown websocket fields must be rejected");
        assert!(error.contains("unsupported top-level"));

        let error = validate_client_frame(
            r#"{"event":"session.update"}"#,
            "/v1/realtime",
            None,
            "0.146.0",
            true,
            false,
            None,
        )
        .expect_err("realtime events require type");
        assert!(error.contains("requires a non-empty string `type`"));
    }

    #[test]
    fn responses_websocket_lite_follows_key_and_model_catalog() {
        for model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "codex-auto-review"] {
            let frame = json!({
                "type": "response.create",
                "model": model,
                "instructions": "client supplied instructions",
                "input": [{
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "hello"}]
                }],
                "access_programs": {"cyber": "daybreak_blue"},
                "client_metadata": {
                    "source": "test",
                    "ws_request_header_x_openai_internal_codex_responses_lite": "true"
                }
            })
            .to_string();

            let (enabled, use_responses_lite) =
                validate_client_frame(&frame, "/v1/responses", None, "0.146.0", true, false, None)
                    .expect("enabled websocket Lite request");
            let expected_instructions =
                llm_access_codex::models::codex_model_transport_profile(model)
                    .expect("model catalog")
                    .expect("model profile")
                    .base_instructions
                    .clone();
            assert!(use_responses_lite, "model={model}");
            assert_eq!(enabled["input"][0]["type"], "additional_tools");
            assert_eq!(enabled["input"][1]["content"][0]["text"], expected_instructions);
            assert!(enabled.get("instructions").is_none());
            assert_eq!(
                enabled["client_metadata"]
                    ["ws_request_header_x_openai_internal_codex_responses_lite"],
                "true"
            );
            assert_eq!(enabled["client_metadata"]["source"], "test");
            assert_eq!(enabled["access_programs"], json!({"cyber": "standard"}));

            let (disabled, use_responses_lite) =
                validate_client_frame(&frame, "/v1/responses", None, "0.146.0", false, false, None)
                    .expect("disabled websocket Lite request");
            assert!(!use_responses_lite, "model={model}");
            assert!(disabled.get("instructions").is_some());
            assert!(disabled["client_metadata"]
                .get("ws_request_header_x_openai_internal_codex_responses_lite")
                .is_none());
            assert_eq!(disabled["client_metadata"]["source"], "test");
            assert_eq!(disabled["access_programs"], json!({"cyber": "standard"}));
            assert!(disabled["input"]
                .as_array()
                .is_some_and(|input| input.iter().all(|item| item["type"] != "additional_tools")));
        }
    }

    #[test]
    fn responses_websocket_lite_mode_can_change_per_request() {
        let frame = |model: &str| {
            json!({
                "type": "response.create",
                "model": model,
                "input": [{
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "hello"}]
                }]
            })
            .to_string()
        };

        let (_, first_standard) = validate_client_frame(
            &frame("gpt-5.5"),
            "/v1/responses",
            None,
            "0.146.0",
            true,
            false,
            None,
        )
        .expect("first standard request");
        let (_, lite) = validate_client_frame(
            &frame("gpt-5.6-sol"),
            "/v1/responses",
            None,
            "0.146.0",
            true,
            false,
            None,
        )
        .expect("Lite request");
        let (_, second_standard) = validate_client_frame(
            &frame("gpt-5.5"),
            "/v1/responses",
            None,
            "0.146.0",
            true,
            false,
            None,
        )
        .expect("second standard request");

        assert!(!first_standard);
        assert!(lite);
        assert!(!second_standard);
    }

    #[test]
    fn websocket_frames_apply_the_key_and_account_fast_gate() {
        let headers = HeaderMap::new();
        let frame = json!({
            "type": "response.create",
            "model": "gpt-6-astra",
            "service_tier": "fast",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "hello"}]
            }]
        });
        let prepared = || {
            websocket_prepared_request(
                &frame,
                Bytes::from(frame.to_string()),
                &headers,
                false,
                "/v1/responses",
                None,
            )
            .expect("valid request identity")
        };

        let mut route = super::super::tests::codex_route_for_account("codex-a", "token");
        let mut meta =
            ProviderUsageMetadata::synthetic_request("GET", "ws://upstream/v1/responses");

        route.codex_fast_enabled = true;
        route.account_codex_fast_enabled = true;
        let allowed =
            apply_route_fast_policy(&prepared(), &route, &mut meta).expect("fast-enabled policy");
        let allowed_body: Value =
            serde_json::from_slice(&allowed.request_body).expect("fast-enabled body");
        assert_eq!(allowed_body["service_tier"], "priority");
        assert_eq!(allowed.billable_multiplier, 2);

        // Either side disabled strips the tier and bills at the base rate
        // instead of rejecting, and the downgrade is recorded in usage.
        route.account_codex_fast_enabled = false;
        let mut denied_meta =
            ProviderUsageMetadata::synthetic_request("GET", "ws://upstream/v1/responses");
        let denied = apply_route_fast_policy(&prepared(), &route, &mut denied_meta)
            .expect("fast-disabled policy");
        let denied_body: Value =
            serde_json::from_slice(&denied.request_body).expect("fast-disabled body");
        assert!(denied_body.get("service_tier").is_none());
        assert_eq!(denied.billable_multiplier, 1);
        let diagnostics: Value = serde_json::from_str(
            denied_meta
                .routing_diagnostics_json
                .as_deref()
                .expect("fast policy diagnostics"),
        )
        .expect("diagnostics json");
        assert_eq!(diagnostics["codex_fast_policy"]["stripped"], true);
        assert_eq!(diagnostics["codex_fast_policy"]["requested_service_tier"], "fast");
        assert_eq!(diagnostics["codex_fast_policy"]["effective_service_tier"], Value::Null);
        assert_eq!(diagnostics["codex_fast_policy"]["billable_multiplier"], 1);
    }

    #[test]
    fn cpa_session_is_pinned_across_responses_frames() {
        let headers = HeaderMap::new();
        let execution_session_id = "websocket-connection-a";
        let first = json!({
            "type": "response.create",
            "model": "gpt-5.5",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "first prompt"}]
            }]
        });
        let mut first_prepared = websocket_prepared_request(
            &first,
            Bytes::from(first.to_string()),
            &headers,
            false,
            "/v1/responses",
            None,
        )
        .expect("valid request identity");
        apply_cpa_execution_request_identity(
            &mut first_prepared,
            "caller-a",
            &headers,
            execution_session_id,
        )
        .expect("CPA websocket identity");
        let session_id = first_prepared
            .upstream_session_id
            .clone()
            .expect("upstream session");

        let second = json!({
            "type": "response.create",
            "model": "gpt-5.5",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "follow up"}]
            }]
        });
        let mut second_prepared = websocket_prepared_request(
            &second,
            Bytes::from(second.to_string()),
            &headers,
            false,
            "/v1/responses",
            None,
        )
        .expect("valid request identity");
        pin_websocket_session(&mut second_prepared, &session_id)
            .expect("connection session should pin");
        let second_body: Value =
            serde_json::from_slice(&second_prepared.request_body).expect("second body");

        assert_eq!(second_body["prompt_cache_key"], session_id);
        assert_eq!(second_prepared.resolved_session_id, first_prepared.resolved_session_id);
        assert_eq!(
            first_prepared.resolved_session_source,
            Some(CodexResolvedSessionSource::CpaExecution)
        );
    }

    #[test]
    fn websocket_policy_error_includes_moderation_review_id() {
        let upstream = json!({
            "type": "response.failed",
            "response": {
                "error": {
                    "code": "bio_policy",
                    "message": "Request blocked by policy."
                }
            }
        })
        .to_string();

        let surfaced = append_websocket_review_id(&upstream, "review-1")
            .expect("policy payload should be rewritten");
        let surfaced: Value = serde_json::from_str(&surfaced).expect("surface payload");
        assert_eq!(
            surfaced["response"]["error"]["message"],
            "Request blocked by policy. Moderation review id: review-1."
        );
    }
}
