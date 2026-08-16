//! Strict Codex WebSocket authentication, account routing, and frame relay.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{anyhow, Context};
use axum::{
    body::Bytes,
    extract::ws::{Message as DownstreamMessage, WebSocket, WebSocketUpgrade},
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use futures_util::{SinkExt, StreamExt};
use llm_access_codex::{
    request::{
        apply_cpa_execution_request_identity, extract_last_message_content,
        force_account_installation_id, prepare_responses_websocket_request, resolve_codex_session,
        validate_codex_identity_headers, CodexRequestPolicy,
    },
    response::extract_usage_from_bytes,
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
    client_async_tls_with_config,
    proxy::connect_via_proxy,
    tungstenite::{
        client::IntoClientRequest,
        protocol::{Message as UpstreamMessage, WebSocketConfig},
        proxy::ProxyConfig,
    },
    Connector, MaybeTlsStream, WebSocketStream,
};

use super::{
    build_codex_affinity_id,
    codex_auth::{
        codex_upstream_base_url, codex_websocket_upstream_headers, compute_codex_upstream_url,
        load_codex_dispatch_runtime_config,
    },
    codex_dispatch::{codex_status_for_error_class, maybe_record_codex_upstream_policy_ban},
    codex_sse::{missing_codex_usage, record_codex_usage},
    codex_upstream_error::classify_codex_sse_event_failure,
    entry::{
        is_active_key, is_quota_exhausted, key_matches_route, presented_secret,
        quota_exhausted_response,
    },
    limiter::{codex_key_limit_message, codex_key_limit_response, try_acquire_key_permit},
    route_selection::{
        hydrate_codex_route_for_dispatch, select_codex_route_with_account_permit,
        CodexRouteSelectionContext,
    },
    usage_meta::capture_codex_account_installation_id,
    CodexAccountCooldowns, CodexAffinityRuntimeConfig, CodexAuthSnapshot, CodexSessionAffinity,
    LimitPermit, ProviderState, ProviderUsageMetadata, RequestLimiter, RpmLimiter,
};
use crate::{
    codex_refresh,
    geoip::GeoIpResolver,
    moderation::{
        enforce_existing_moderation_ban, enforce_key_codex_dynamic_cyber_moderation,
        enforce_key_moderation, moderation_blocked_message, moderation_text_for_codex_dynamic_body,
        moderation_text_for_json_body, ModerationDecision, ModerationGate, ModerationRequest,
        MODERATION_PROVIDER_CODEX,
    },
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_WEBSOCKET_MESSAGE_BYTES: usize = 32 * 1024 * 1024;

trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T> AsyncIo for T where T: AsyncRead + AsyncWrite + Unpin + Send {}
type BoxIo = Box<dyn AsyncIo>;
type UpstreamSocket = WebSocketStream<MaybeTlsStream<BoxIo>>;

struct PendingWebsocketUsage {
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
    let Some(secret) = presented_secret(&headers, uri.path()).map(str::to_owned) else {
        return (StatusCode::UNAUTHORIZED, "missing bearer token").into_response();
    };
    let key = match state.authenticate_bearer_secret(&secret).await {
        Ok(Some(key)) => key,
        Ok(None) => return (StatusCode::UNAUTHORIZED, "invalid bearer token").into_response(),
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "authentication backend error")
                .into_response();
        },
    };
    if !is_active_key(&key) {
        return (StatusCode::FORBIDDEN, "llm key is not active").into_response();
    }
    if !key_matches_route(&key, uri.path()) {
        return (StatusCode::FORBIDDEN, "llm key does not match provider route").into_response();
    }
    if is_quota_exhausted(&key) {
        return quota_exhausted_response(&key);
    }
    let Some(upstream_path) = normalized_websocket_path(uri.path()) else {
        return (StatusCode::NOT_FOUND, "unsupported codex websocket endpoint").into_response();
    };
    if upstream_path == "/v1/responses" {
        if let Err(error) = validate_codex_identity_headers(&headers) {
            return (error.status, error.message).into_response();
        }
    }

    let route_store = state.route_store.clone();
    let routes = match route_store.resolve_codex_route_candidates(&key).await {
        Ok(routes) if !routes.is_empty() => routes,
        Ok(_) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "codex route is not configured")
                .into_response();
        },
        Err(_) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "codex route resolution failed")
                .into_response();
        },
    };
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
    let (route, account_permit, _) = match select_codex_route_with_account_permit(
        &state.request_limiter,
        &state.codex_account_cooldowns,
        &routes,
        &failed_accounts,
        None,
        None,
        CodexRouteSelectionContext {
            endpoint: &upstream_path,
            limit_ids_by_account: &limit_ids_by_account,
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
        match codex_refresh::ensure_context_for_route(&route, route_store.as_ref(), false).await {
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
    let runtime_config =
        match load_codex_dispatch_runtime_config(state.admin_config_store.as_ref()).await {
            Ok(config) => config,
            Err(response) => return response,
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
    let responses_protocol = upstream_path == "/v1/responses";
    let upstream = if responses_protocol {
        None
    } else {
        let upstream_headers = codex_websocket_upstream_headers(
            &headers,
            &auth,
            &runtime_config.client_version,
            responses_protocol,
            None,
        );
        match connect_upstream(&upstream_url, upstream_headers, route.proxy.as_ref()).await {
            Ok(upstream) => Some(upstream),
            Err(err) => {
                tracing::warn!(account = %route.account_name, error = %err, "codex websocket upstream handshake failed");
                return (StatusCode::BAD_GATEWAY, "codex websocket upstream handshake failed")
                    .into_response();
            },
        }
    };

    let rpm_limiter = Arc::clone(&state.rpm_limiter);
    let activity = Arc::clone(&state.request_activity);
    let control_store = Arc::clone(&state.control_store);
    let geoip = state.geoip.clone();
    let moderation_gate = Arc::clone(&state.moderation_gate);
    let request_limiter = Arc::clone(&state.request_limiter);
    let codex_account_cooldowns = Arc::clone(&state.codex_account_cooldowns);
    let codex_session_affinity = Arc::clone(&state.codex_session_affinity);
    let cpa_caller_credential = secret;
    let usage_headers = headers;
    let usage_uri = uri;
    ws.max_message_size(MAX_WEBSOCKET_MESSAGE_BYTES)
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
                runtime_config.affinity,
                cpa_caller_credential,
                usage_headers,
                usage_uri,
                key_permit,
                account_permit,
            )
            .await;
        })
}

fn normalized_websocket_path(path: &str) -> Option<String> {
    let path = path
        .strip_prefix("/api/llm-gateway")
        .or_else(|| path.strip_prefix("/api/codex-gateway"))
        .or_else(|| path.strip_prefix("/api/llm-access"))
        .unwrap_or(path);
    let path = match path {
        "/responses" => "/v1/responses",
        "/realtime" => "/v1/realtime",
        "/live" => "/v1/live",
        value => value,
    };
    let path = path
        .strip_prefix("/live/")
        .map(|call_id| format!("/v1/live/{call_id}"))
        .unwrap_or_else(|| path.to_string());
    if matches!(path.as_str(), "/v1/responses" | "/v1/realtime" | "/v1/live")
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
) -> anyhow::Result<UpstreamSocket> {
    let mut request = url
        .into_client_request()
        .context("build websocket handshake request")?;
    request.headers_mut().extend(headers);
    let target = url::Url::parse(url).context("parse websocket target")?;
    let host = target
        .host_str()
        .ok_or_else(|| anyhow!("websocket target has no host"))?;
    let port = target
        .port_or_known_default()
        .ok_or_else(|| anyhow!("websocket target has no port"))?;
    let tls_config = native_tls_config()?;

    let stream: BoxIo = match proxy {
        None => Box::new(connect_tcp(host, port).await?),
        Some(proxy) => connect_proxy(proxy, host, port, Arc::clone(&tls_config)).await?,
    };
    let mut config = WebSocketConfig::default();
    config.max_message_size = Some(MAX_WEBSOCKET_MESSAGE_BYTES);
    config.max_frame_size = Some(MAX_WEBSOCKET_MESSAGE_BYTES);
    let (socket, _) = tokio::time::timeout(
        CONNECT_TIMEOUT,
        client_async_tls_with_config(
            request,
            stream,
            Some(config),
            Some(Connector::Rustls(tls_config)),
        ),
    )
    .await
    .map_err(|_| anyhow!("websocket handshake timed out"))??;
    Ok(socket)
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
    mut auth: CodexAuthSnapshot,
    responses_protocol: bool,
    client_version: String,
    mut route: ProviderCodexRoute,
    rpm_limiter: Arc<RpmLimiter>,
    key: AuthenticatedKey,
    control_store: Arc<dyn ControlStore>,
    geoip: GeoIpResolver,
    moderation_gate: Arc<ModerationGate>,
    route_candidates: Vec<ProviderCodexRoute>,
    route_store: Arc<dyn ProviderRouteStore>,
    request_limiter: Arc<RequestLimiter>,
    codex_account_cooldowns: Arc<CodexAccountCooldowns>,
    codex_session_affinity: Arc<CodexSessionAffinity>,
    affinity_config: CodexAffinityRuntimeConfig,
    cpa_caller_credential: String,
    usage_headers: HeaderMap,
    usage_uri: Uri,
    _key_permit: LimitPermit,
    mut _account_permit: LimitPermit,
) {
    let mut response_in_flight = false;
    let mut pending_usage = None::<PendingWebsocketUsage>;
    let mut websocket_session_id = None::<String>;
    let mut websocket_use_responses_lite = None::<bool>;
    let websocket_execution_session_id = uuid::Uuid::new_v4().to_string();
    let upstream = match upstream {
        Some(upstream) => upstream,
        None => loop {
            let Some(message) = downstream.recv().await else {
                return;
            };
            let message = match message {
                Ok(message) => message,
                Err(_) => return,
            };
            match message {
                DownstreamMessage::Text(text) => {
                    let (value, use_responses_lite) = match validate_client_frame(
                        &text,
                        true,
                        &client_version,
                        key.codex_responses_lite_enabled,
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
                    let body = Bytes::copy_from_slice(text.as_bytes());
                    let mut meta = ProviderUsageMetadata::from_request_parts(
                        &Method::GET,
                        &usage_uri,
                        &usage_headers,
                        &geoip,
                    )
                    .await
                    .with_request_body(&body, 0);
                    meta.last_message_content = extract_last_message_content(&body).ok().flatten();
                    let mut prepared = websocket_prepared_request(
                        &value,
                        body.clone(),
                        &usage_headers,
                        use_responses_lite,
                    );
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
                    let websocket_affinity_id = build_codex_affinity_id(
                        &key.key_id,
                        prepared.resolved_session_id.as_deref(),
                        prepared.resolved_session_source,
                    );
                    let preferred_account =
                        websocket_affinity_id.as_ref().and_then(|affinity_id| {
                            codex_session_affinity.lookup(affinity_id, &affinity_config)
                        });
                    if preferred_account
                        .as_deref()
                        .is_some_and(|account_name| account_name != route.account_name)
                    {
                        drop(_account_permit);
                        let failed_accounts = HashSet::new();
                        let limit_ids_by_account = HashMap::new();
                        let (selected_route, selected_permit, _) =
                            match select_codex_route_with_account_permit(
                                &request_limiter,
                                &codex_account_cooldowns,
                                &route_candidates,
                                &failed_accounts,
                                preferred_account.as_deref(),
                                None,
                                CodexRouteSelectionContext {
                                    endpoint: "/v1/responses",
                                    limit_ids_by_account: &limit_ids_by_account,
                                },
                            )
                            .await
                            {
                                Ok(selection) => selection,
                                Err(_) => {
                                    let _ = downstream
                                        .send(local_error_message(
                                            "codex websocket account selection failed",
                                            "bad_gateway",
                                        ))
                                        .await;
                                    return;
                                },
                            };
                        route = match hydrate_codex_route_for_dispatch(
                            selected_route,
                            route_store.as_ref(),
                        )
                        .await
                        {
                            Ok(route) => route,
                            Err(_) => {
                                let _ = downstream
                                    .send(local_error_message(
                                        "codex websocket route hydration failed",
                                        "bad_gateway",
                                    ))
                                    .await;
                                return;
                            },
                        };
                        auth = match codex_refresh::ensure_context_for_route(
                            &route,
                            route_store.as_ref(),
                            false,
                        )
                        .await
                        {
                            Ok(context) => CodexAuthSnapshot {
                                access_token: context.access_token,
                                account_id: context.account_id,
                                installation_id: route.installation_id.clone(),
                                is_fedramp_account: context.is_fedramp_account,
                            },
                            Err(_) => {
                                let _ = downstream
                                    .send(local_error_message(
                                        "codex account authentication failed",
                                        "bad_gateway",
                                    ))
                                    .await;
                                return;
                            },
                        };
                        _account_permit = selected_permit;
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
                    if let Some(review_id) = websocket_moderation_review_id(
                        &moderation_gate,
                        &route,
                        &key,
                        &prepared,
                        &usage_headers,
                        &body,
                        &meta.client_ip,
                    ) {
                        let message = moderation_blocked_message(&review_id);
                        let _ = downstream
                            .send(local_error_message(&message, "content_policy_violation"))
                            .await;
                        let _ = downstream.send(DownstreamMessage::Close(None)).await;
                        return;
                    }
                    let reservation = match rpm_limiter.try_reserve(
                        &format!("codex:{}", route.rpm_identity),
                        route.account_request_rpm_limit,
                        Instant::now(),
                    ) {
                        Ok(reservation) => reservation,
                        Err(rejection) => {
                            let message = format!(
                                "codex account RPM limit reached; retry after {} ms",
                                rejection.retry_after.as_millis()
                            );
                            if downstream
                                .send(local_error_message(&message, "rate_limit_exceeded"))
                                .await
                                .is_err()
                            {
                                return;
                            }
                            continue;
                        },
                    };
                    let upstream_headers = codex_websocket_upstream_headers(
                        &usage_headers,
                        &auth,
                        &client_version,
                        true,
                        Some(&prepared),
                    );
                    let mut connected = match connect_upstream(
                        &upstream_url,
                        upstream_headers,
                        route.proxy.as_ref(),
                    )
                    .await
                    {
                        Ok(upstream) => upstream,
                        Err(err) => {
                            tracing::warn!(account = %route.account_name, error = %err, "codex websocket upstream handshake failed");
                            let _ = downstream
                                .send(local_error_message(
                                    "codex websocket upstream handshake failed",
                                    "bad_gateway",
                                ))
                                .await;
                            return;
                        },
                    };
                    let upstream_text =
                        String::from_utf8_lossy(&prepared.request_body).into_owned();
                    if connected
                        .send(UpstreamMessage::Text(upstream_text.into()))
                        .await
                        .is_err()
                    {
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
                        .resolved_session_id
                        .clone()
                        .or_else(|| prepared.upstream_session_id.clone());
                    websocket_use_responses_lite = Some(prepared.use_responses_lite);
                    reservation.commit();
                    response_in_flight = true;
                    pending_usage = Some(PendingWebsocketUsage {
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
        },
    };
    let (mut downstream_tx, mut downstream_rx) = downstream.split();
    let (mut upstream_tx, mut upstream_rx) = upstream.split();

    loop {
        tokio::select! {
            downstream_message = downstream_rx.next() => {
                let Some(downstream_message) = downstream_message else {
                    let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                    break;
                };
                let message = match downstream_message {
                    Ok(message) => message,
                    Err(_) => {
                        let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                        break;
                    },
                };
                match message {
                    DownstreamMessage::Text(text) => {
                        let (value, use_responses_lite) = match validate_client_frame(
                            &text,
                            responses_protocol,
                            &client_version,
                            key.codex_responses_lite_enabled,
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
                            let reservation = match rpm_limiter.try_reserve(
                                &format!("codex:{}", route.rpm_identity),
                                route.account_request_rpm_limit,
                                Instant::now(),
                            ) {
                                Ok(reservation) => reservation,
                                Err(rejection) => {
                                    let message = format!(
                                        "codex account RPM limit reached; retry after {} ms",
                                        rejection.retry_after.as_millis()
                                    );
                                    if send_local_error(&mut downstream_tx, &message, "rate_limit_exceeded").await.is_err() {
                                        break;
                                    }
                                    continue;
                                },
                            };
                            let body = Bytes::copy_from_slice(text.as_bytes());
                            let mut meta = ProviderUsageMetadata::from_request_parts(
                                &Method::GET,
                                &usage_uri,
                                &usage_headers,
                                &geoip,
                            )
                            .await
                            .with_request_body(&body, 0);
                            meta.last_message_content =
                                extract_last_message_content(&body).ok().flatten();
                            let mut prepared = websocket_prepared_request(
                                &value,
                                body.clone(),
                                &usage_headers,
                                use_responses_lite,
                            );
                            if websocket_use_responses_lite
                                .is_some_and(|current| current != prepared.use_responses_lite)
                            {
                                if send_local_error(
                                    &mut downstream_tx,
                                    "Responses Lite transport cannot change within a websocket session",
                                    "invalid_websocket_request",
                                )
                                .await
                                .is_err()
                                {
                                    break;
                                }
                                continue;
                            }
                            if let Some(session_id) = websocket_session_id.as_deref() {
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
                            if let Some(review_id) = websocket_moderation_review_id(
                                &moderation_gate,
                                &route,
                                &key,
                                &prepared,
                                &usage_headers,
                                &body,
                                &meta.client_ip,
                            ) {
                                let message = moderation_blocked_message(&review_id);
                                let _ = send_local_error(
                                    &mut downstream_tx,
                                    &message,
                                    "content_policy_violation",
                                )
                                .await;
                                let _ = upstream_tx.send(UpstreamMessage::Close(None)).await;
                                break;
                            }
                            let upstream_text =
                                String::from_utf8_lossy(&prepared.request_body).into_owned();
                            if upstream_tx
                                .send(UpstreamMessage::Text(upstream_text.into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            reservation.commit();
                            response_in_flight = true;
                            pending_usage = Some(PendingWebsocketUsage { prepared, meta });
                        } else if upstream_tx.send(UpstreamMessage::Text(text.into())).await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Binary(_) => {
                        if send_local_error(&mut downstream_tx, "binary Codex websocket frames are not supported", "invalid_websocket_request").await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Ping(payload) => {
                        if upstream_tx.send(UpstreamMessage::Ping(payload.into())).await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Pong(payload) => {
                        if upstream_tx.send(UpstreamMessage::Pong(payload.into())).await.is_err() {
                            break;
                        }
                    },
                    DownstreamMessage::Close(_) => {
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
                        let terminal = responses_protocol.then(|| terminal_response_event(text.as_str())).flatten();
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
                        let outbound_text = review_id
                            .as_deref()
                            .and_then(|review_id| {
                                append_websocket_review_id(text.as_str(), review_id)
                            })
                            .unwrap_or_else(|| text.to_string());
                        if terminal.is_some() {
                            response_in_flight = false;
                        }
                        if downstream_tx.send(DownstreamMessage::Text(outbound_text)).await.is_err() {
                            break;
                        }
                        if let (Some(event_type), Some(mut pending)) = (terminal, pending_usage.take()) {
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
                        if downstream_tx.send(DownstreamMessage::Binary(payload.to_vec())).await.is_err() {
                            break;
                        }
                    },
                    UpstreamMessage::Ping(payload) => {
                        if downstream_tx.send(DownstreamMessage::Ping(payload.to_vec())).await.is_err() {
                            break;
                        }
                    },
                    UpstreamMessage::Pong(payload) => {
                        if downstream_tx.send(DownstreamMessage::Pong(payload.to_vec())).await.is_err() {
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
) -> PreparedGatewayRequest {
    let canonical_body = Bytes::from(value.to_string());
    let resolved_session = resolve_codex_session(headers);
    PreparedGatewayRequest {
        original_path: "/v1/responses".to_string(),
        upstream_path: "/v1/responses".to_string(),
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
        forked_from_thread_id: None,
        tool_name_restore_map: BTreeMap::new(),
        billable_multiplier: 1,
        last_message_content: extract_last_message_content(&canonical_body).ok().flatten(),
    }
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

fn websocket_moderation_review_id(
    gate: &Arc<ModerationGate>,
    route: &ProviderCodexRoute,
    key: &AuthenticatedKey,
    prepared: &PreparedGatewayRequest,
    headers: &HeaderMap,
    body: &Bytes,
    client_ip: &str,
) -> Option<String> {
    let session_id = prepared
        .resolved_session_id
        .as_deref()
        .or(prepared.upstream_session_id.as_deref());
    if let ModerationDecision::Block {
        review_id,
    } = enforce_existing_moderation_ban(
        gate,
        MODERATION_PROVIDER_CODEX,
        &key.key_id,
        session_id,
        body,
    ) {
        return Some(review_id);
    }
    let model = prepared.model.as_deref().unwrap_or_default();
    if let ModerationDecision::Block {
        review_id,
    } = enforce_key_moderation(
        route.moderation_enabled,
        gate,
        ModerationRequest {
            provider: MODERATION_PROVIDER_CODEX,
            key,
            session_id,
            endpoint: &prepared.original_path,
            model,
            headers,
            body,
            client_ip,
        },
        || moderation_text_for_json_body(body).unwrap_or_default(),
    ) {
        return Some(review_id);
    }
    match enforce_key_codex_dynamic_cyber_moderation(
        route.moderation_enabled,
        gate,
        ModerationRequest {
            provider: MODERATION_PROVIDER_CODEX,
            key,
            session_id,
            endpoint: &prepared.original_path,
            model,
            headers,
            body,
            client_ip,
        },
        || moderation_text_for_codex_dynamic_body(&prepared.request_body).unwrap_or_default(),
    ) {
        ModerationDecision::Allow => None,
        ModerationDecision::Block {
            review_id,
        } => Some(review_id),
    }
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

fn validate_client_frame(
    text: &str,
    responses_protocol: bool,
    client_version: &str,
    responses_lite_enabled: bool,
) -> Result<(Value, bool), String> {
    if text.len() > MAX_WEBSOCKET_MESSAGE_BYTES {
        return Err("Codex websocket frame is too large".to_string());
    }
    let mut value = serde_json::from_str::<Value>(text)
        .map_err(|err| format!("Codex websocket frame is not valid JSON: {err}"))?;
    let use_responses_lite = if responses_protocol {
        prepare_responses_websocket_request(&mut value, CodexRequestPolicy {
            client_version,
            responses_lite_enabled,
        })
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
        .to_string(),
    )
}

#[cfg(test)]
mod tests {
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
    fn rejects_invalid_frames_before_upstream_dispatch() {
        let error = validate_client_frame(
            r#"{"type":"response.create","model":"gpt-5.5","input":[],"unknown":true}"#,
            true,
            "0.146.0",
            true,
        )
        .expect_err("unknown websocket fields must be rejected");
        assert!(error.contains("unsupported top-level"));

        let error = validate_client_frame(r#"{"event":"session.update"}"#, false, "0.146.0", true)
            .expect_err("realtime events require type");
        assert!(error.contains("requires a non-empty string `type`"));
    }

    #[test]
    fn responses_websocket_lite_follows_key_and_model_catalog() {
        for model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra"] {
            let frame = json!({
                "type": "response.create",
                "model": model,
                "instructions": "client supplied instructions",
                "input": [{
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "hello"}]
                }]
            })
            .to_string();

            let (enabled, use_responses_lite) =
                validate_client_frame(&frame, true, "0.146.0", true)
                    .expect("enabled websocket Lite request");
            let expected_instructions =
                llm_access_codex::models::codex_model_transport_profile(model)
                    .expect("model catalog")
                    .expect("model profile")
                    .base_instructions
                    .as_str();
            assert!(use_responses_lite, "model={model}");
            assert_eq!(enabled["input"][0]["type"], "additional_tools");
            assert_eq!(enabled["input"][1]["content"][0]["text"], expected_instructions);
            assert!(enabled.get("instructions").is_none());

            let (disabled, use_responses_lite) =
                validate_client_frame(&frame, true, "0.146.0", false)
                    .expect("disabled websocket Lite request");
            assert!(!use_responses_lite, "model={model}");
            assert!(disabled.get("instructions").is_some());
            assert!(disabled["input"]
                .as_array()
                .is_some_and(|input| input.iter().all(|item| item["type"] != "additional_tools")));
        }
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
        let mut first_prepared =
            websocket_prepared_request(&first, Bytes::from(first.to_string()), &headers, false);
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
        let mut second_prepared =
            websocket_prepared_request(&second, Bytes::from(second.to_string()), &headers, false);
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
