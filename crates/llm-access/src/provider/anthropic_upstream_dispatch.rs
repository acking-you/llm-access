//! Direct standard Anthropic upstream dispatch for Kiro-owned keys.

use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use async_stream::stream;
use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, HeaderMap, Method, Request, Response, StatusCode, Uri, Version},
    response::IntoResponse,
};
use futures_util::StreamExt;
use llm_access_anthropic_pool::{
    apply_anthropic_auth_headers, build_messages_url, merge_usage, parse_usage_from_value,
    AnthropicUsageSummary, SmoothWeightedRoundRobin, WeightedChannel, ANTHROPIC_VERSION_2023_06_01,
};
use llm_access_core::{
    headers::extract_client_ip_from_headers,
    provider::{ProtocolFamily, ProviderType},
    store::{
        self as core_store, AnthropicUpstreamChannelUsageDelta, AuthenticatedKey,
        KiroRouteResolveTiming, ProviderAnthropicUpstreamRoute,
    },
    usage::UsageEvent,
};
use llm_access_kiro::anthropic::{preflight::PreprocessedMessagesRequest, types::MessagesRequest};

use super::{
    anthropic_upstream_diagnostics::{
        build_direct_anthropic_routing_diagnostics, direct_anthropic_preflight_stats,
    },
    anthropic_upstream_payload::{
        build_route_payload, prepare_direct_anthropic_payload, DirectAnthropicPreparedPayload,
    },
    client::anthropic_upstream_client,
    content_review::{apply_content_reviews, ContentGate, ContentReviewInput},
    errors::anthropic_json_error,
    kiro_error::kiro_json_error,
    kiro_model::{kiro_affinity_session_id, resolve_kiro_request_session},
    kiro_protocol::normalized_kiro_messages_path,
    kiro_usage::record_kiro_selection_failure,
    limiter::{kiro_key_limit_response, try_acquire_key_permit},
    moderation_fallback::{
        dispatch_moderation_fallback, is_moderation_fallback_hop, ModerationFallbackConfig,
        ModerationFallbackInput,
    },
    usage_meta::{
        capture_client_request_body_json, capture_error_bytes, capture_error_message,
        capture_response_body, capture_upstream_request_body_json, captured_body_json,
        merge_routing_diagnostics_json, send_upstream_request,
    },
    util::{clamp_duration_ms, clamp_u64_to_i64, now_millis},
    KiroSelectionFailureRecord, LimitPermit, ProviderDispatchDeps, ProviderUsageMetadata,
    RpmLimitRejection, MAX_PROVIDER_PROXY_BODY_BYTES,
};
use crate::moderation::{
    moderation_text_for_kiro, screen_kiro_moderation, ModerationRequest, MODERATION_PROVIDER_KIRO,
};

static DIRECT_ANTHROPIC_SCHEDULER: LazyLock<Mutex<SmoothWeightedRoundRobin>> =
    LazyLock::new(|| Mutex::new(SmoothWeightedRoundRobin::default()));
const MAX_DIRECT_ANTHROPIC_RESPONSE_BYTES: usize = MAX_PROVIDER_PROXY_BODY_BYTES;

pub(super) struct AnthropicKiroFallback {
    pub request: Request<Body>,
    pub kiro_snapshot_timing: KiroRouteResolveTiming,
}

pub(super) enum AnthropicUpstreamDispatchOutcome {
    Handled(axum::response::Response),
    Fallback(Box<AnthropicKiroFallback>),
}

fn kiro_pool_fallback(
    request: Request<Body>,
    kiro_snapshot_timing: &KiroRouteResolveTiming,
) -> AnthropicUpstreamDispatchOutcome {
    AnthropicUpstreamDispatchOutcome::Fallback(Box::new(AnthropicKiroFallback {
        request,
        kiro_snapshot_timing: kiro_snapshot_timing.clone(),
    }))
}

#[derive(Clone)]
struct ReplayableRequest {
    method: Method,
    uri: Uri,
    version: Version,
    headers: HeaderMap,
    body: Bytes,
    thinking_guard_diagnostics: Option<super::KiroThinkingGuardDiagnostics>,
    automatic: Option<super::request_fallback::AutomaticRequest>,
}

impl ReplayableRequest {
    fn rebuild(&self) -> Request<Body> {
        let mut request = Request::builder()
            .method(self.method.clone())
            .uri(self.uri.clone())
            .version(self.version)
            .body(Body::from(self.body.clone()))
            .expect("replayable provider request should build");
        *request.headers_mut() = self.headers.clone();
        if let Some(automatic) = self.automatic.clone() {
            request.extensions_mut().insert(automatic);
        }
        if let Some(diagnostics) = self.thinking_guard_diagnostics.clone() {
            request.extensions_mut().insert(diagnostics);
        }
        request
    }
}

struct DirectAnthropicDispatchContext<'a> {
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    model: &'a str,
    effective_model: &'a str,
    authoritative_target: bool,
    model_profile: Option<&'a str>,
    model_profile_prompt_sha256: Option<&'a str>,
    guard_request: &'a MessagesRequest,
    request_uri: &'a Uri,
    request_headers: &'a HeaderMap,
    request_body: &'a Bytes,
    deps: &'a ProviderDispatchDeps,
    automatic: Option<&'a super::request_fallback::AutomaticRequest>,
}

#[derive(Clone)]
struct DirectAnthropicUsageContext {
    key: AuthenticatedKey,
    endpoint: String,
    model: String,
    mapped_model: Option<String>,
    deps: ProviderDispatchDeps,
}

impl DirectAnthropicUsageContext {
    fn from_dispatch(
        context: &DirectAnthropicDispatchContext<'_>,
        mapped_model: Option<String>,
    ) -> Self {
        Self {
            key: context.key.clone(),
            endpoint: context.endpoint.to_string(),
            model: context.model.to_string(),
            mapped_model,
            deps: context.deps.clone(),
        }
    }
}

pub(super) async fn maybe_dispatch_anthropic_upstream_pool(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> AnthropicUpstreamDispatchOutcome {
    let resolution = match deps
        .route_store
        .resolve_anthropic_upstream_resolution(&key)
        .await
    {
        Ok(resolution) => resolution,
        Err(err) => {
            tracing::warn!(
                key_id = %key.key_id,
                error = %err,
                "direct anthropic upstream route resolution failed"
            );
            return AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "direct Anthropic upstream route resolution failed",
            ));
        },
    };
    let mode = resolution.pool_mode;
    if mode == core_store::ANTHROPIC_UPSTREAM_POOL_MODE_DISABLED {
        return kiro_pool_fallback(request, &resolution.kiro_snapshot_timing);
    }
    if mode == core_store::ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC {
        // Kiro-first keys still honor exact model->channel preferences: a
        // model pinned to a channel dispatches there first and only falls back
        // to the Kiro pool when that channel fails or is cooling down.
        return dispatch_model_channel_preference_before_kiro(
            key,
            request,
            deps,
            resolution.model_channel_preferences,
            resolution.routes,
            resolution.kiro_snapshot_timing,
        )
        .await;
    }
    let routes = resolution.routes;
    if routes.is_empty() {
        return if mode == core_store::ANTHROPIC_UPSTREAM_POOL_MODE_ONLY {
            AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "direct Anthropic upstream route is not configured",
            ))
        } else {
            kiro_pool_fallback(request, &resolution.kiro_snapshot_timing)
        };
    }

    let fallback_to_kiro = mode == core_store::ANTHROPIC_UPSTREAM_POOL_MODE_PREFERRED_BEFORE_KIRO;
    dispatch_anthropic_upstream_routes(
        key,
        request,
        deps,
        resolution.model_channel_preferences,
        routes,
        fallback_to_kiro,
        resolution.kiro_snapshot_timing,
    )
    .await
}

/// In `kiro_before_anthropic` mode, route a request whose exact model has a
/// configured channel preference to that channel first; everything else (no
/// preference, unparseable body, unknown channel) falls through to Kiro.
async fn dispatch_model_channel_preference_before_kiro(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
    model_channel_preferences: std::collections::BTreeMap<String, String>,
    routes: Vec<ProviderAnthropicUpstreamRoute>,
    kiro_snapshot_timing: KiroRouteResolveTiming,
) -> AnthropicUpstreamDispatchOutcome {
    if model_channel_preferences.is_empty() || routes.is_empty() {
        return kiro_pool_fallback(request, &kiro_snapshot_timing);
    }
    let (parts, body) = request.into_parts();
    let body = match to_bytes(body, MAX_PROVIDER_PROXY_BODY_BYTES).await {
        Ok(body) => body,
        Err(_) => {
            return AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "request body is too large",
            ));
        },
    };
    let replay = ReplayableRequest {
        method: parts.method,
        uri: parts.uri,
        version: parts.version,
        headers: parts.headers,
        body,
        thinking_guard_diagnostics: parts
            .extensions
            .get::<super::KiroThinkingGuardDiagnostics>()
            .cloned(),
        automatic: parts
            .extensions
            .get::<super::request_fallback::AutomaticRequest>()
            .cloned(),
    };
    let Some(model) = peek_request_model(&replay.body) else {
        return kiro_pool_fallback(replay.rebuild(), &kiro_snapshot_timing);
    };
    let managed = deps.kiro_model_registry.resolve(&model);
    if managed.as_ref().is_some_and(|model| !model.enabled) {
        return AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            &format!("model `{model}` is disabled"),
        ));
    }
    let preference_model = managed
        .as_ref()
        .filter(|model| model.authoritative_target)
        .map(|model| model.target_model_id.as_str())
        .unwrap_or(&model);
    let Some(channel) =
        core_store::kiro_model_channel_preference(&model_channel_preferences, preference_model)
    else {
        return kiro_pool_fallback(replay.rebuild(), &kiro_snapshot_timing);
    };
    let preferred_routes = routes
        .into_iter()
        .filter(|route| route.channel_name == channel)
        .collect::<Vec<_>>();
    if preferred_routes.is_empty() {
        tracing::warn!(
            key_id = %key.key_id,
            model = %model,
            channel,
            "model channel preference points at a channel that is not resolvable; using kiro pool"
        );
        return kiro_pool_fallback(replay.rebuild(), &kiro_snapshot_timing);
    }
    dispatch_anthropic_upstream_routes(
        key,
        replay.rebuild(),
        deps,
        model_channel_preferences,
        preferred_routes,
        true,
        kiro_snapshot_timing,
    )
    .await
}

fn peek_request_model(body: &Bytes) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct ModelOnly {
        model: String,
    }
    serde_json::from_slice::<ModelOnly>(body)
        .ok()
        .map(|payload| payload.model.trim().to_string())
        .filter(|model| !model.is_empty())
}

pub(super) async fn dispatch_anthropic_upstream_after_unsupported_kiro_model(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Option<axum::response::Response> {
    let resolution = match deps
        .route_store
        .resolve_anthropic_upstream_resolution(&key)
        .await
    {
        Ok(resolution) => resolution,
        Err(err) => {
            tracing::warn!(
                key_id = %key.key_id,
                error = %err,
                "direct anthropic upstream route resolution failed after unsupported Kiro model"
            );
            return Some(kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "direct Anthropic upstream route resolution failed",
            ));
        },
    };
    if resolution.pool_mode != core_store::ANTHROPIC_UPSTREAM_POOL_MODE_KIRO_BEFORE_ANTHROPIC {
        return None;
    }
    if resolution.routes.is_empty() {
        return None;
    }
    match dispatch_anthropic_upstream_routes(
        key,
        request,
        deps,
        resolution.model_channel_preferences,
        resolution.routes,
        false,
        resolution.kiro_snapshot_timing,
    )
    .await
    {
        AnthropicUpstreamDispatchOutcome::Handled(response) => Some(response),
        AnthropicUpstreamDispatchOutcome::Fallback(_) => None,
    }
}

async fn dispatch_anthropic_upstream_routes(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
    model_channel_preferences: std::collections::BTreeMap<String, String>,
    routes: Vec<ProviderAnthropicUpstreamRoute>,
    fallback_to_kiro: bool,
    kiro_snapshot_timing: KiroRouteResolveTiming,
) -> AnthropicUpstreamDispatchOutcome {
    let automatic = request
        .extensions()
        .get::<super::request_fallback::AutomaticRequest>()
        .cloned();
    let thinking_guard_diagnostics = request
        .extensions()
        .get::<super::KiroThinkingGuardDiagnostics>()
        .cloned();
    let method = request.method().clone();
    let uri = request.uri().clone();
    let version = request.version();
    let headers = request.headers().clone();
    let body_read_started = Instant::now();
    let body = match to_bytes(request.into_body(), MAX_PROVIDER_PROXY_BODY_BYTES).await {
        Ok(body) => body,
        Err(_) => {
            return AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "request body is too large",
            ));
        },
    };
    let mut replay = ReplayableRequest {
        method,
        uri,
        version,
        headers,
        body,
        thinking_guard_diagnostics,
        automatic,
    };
    let mut usage_meta = ProviderUsageMetadata::from_request_parts(
        &replay.method,
        &replay.uri,
        &replay.headers,
        &deps.geoip,
    )
    .await
    .with_request_body(&replay.body, clamp_duration_ms(body_read_started.elapsed()))
    .with_request_activity(Arc::clone(&deps.request_activity), &key.key_id);
    if let Some(diagnostics) = replay.thinking_guard_diagnostics.as_ref() {
        merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.json);
    }
    usage_meta.record_route_resolve(&kiro_snapshot_timing);

    let Some(public_path) = normalized_kiro_messages_path(replay.uri.path()) else {
        return AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "unsupported endpoint",
        ));
    };
    if replay.method != Method::POST {
        return AnthropicUpstreamDispatchOutcome::Handled(kiro_json_error(
            StatusCode::METHOD_NOT_ALLOWED,
            "invalid_request_error",
            "unsupported method",
        ));
    }
    capture_client_request_body_json(&mut usage_meta, &replay.body);

    let parse_started = Instant::now();
    let prepared = match prepare_direct_anthropic_payload(
        &replay.body,
        &deps.kiro_model_registry,
        key.reasoning_mode,
        key.reasoning_effort,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(err) => return AnthropicUpstreamDispatchOutcome::Handled(err.into_response()),
    };
    usage_meta.mark_pre_handler_done(clamp_duration_ms(parse_started.elapsed()));
    let DirectAnthropicPreparedPayload {
        original_model,
        effective_model,
        authoritative_target,
        model_profile,
        model_profile_prompt_sha256,
        guard_request,
        preflight,
    } = prepared;
    let resolved_session =
        resolve_kiro_request_session(&replay.headers, preflight.request.metadata.as_ref());
    // Preserve the direct pool's root-level bans, excluding generated roots.
    let moderation_session_id = super::kiro_model::kiro_moderation_session_id(&resolved_session)
        .and_then(|_| kiro_affinity_session_id(&resolved_session));
    usage_meta = match enforce_direct_anthropic_moderation(
        DirectAnthropicModerationInput {
            route: &routes[0],
            key: &key,
            endpoint: public_path,
            model: &original_model,
            request_headers: &replay.headers,
            body: &replay.body,
            payload: &preflight.request,
            session_id: moderation_session_id,
        },
        &deps,
        usage_meta,
    )
    .await
    {
        DirectAnthropicModerationOutcome::Allow(meta) => *meta,
        DirectAnthropicModerationOutcome::Handled(response) => {
            return AnthropicUpstreamDispatchOutcome::Handled(response);
        },
    };
    let preflight_stats = direct_anthropic_preflight_stats(&preflight);
    if preflight_stats.normalized() {
        tracing::info!(
            key_id = %key.key_id,
            endpoint = %public_path,
            model = %original_model,
            preflight_change_count = preflight_stats.change_count,
            tool_use_id_rewrite_count = preflight_stats.tool_use_id_rewrite_count,
            normalization_event_count = preflight_stats.normalization_event_count,
            tool_normalization_event_count = preflight_stats.tool_normalization_event_count,
            tool_schema_keyword_count = preflight_stats.tool_schema_keyword_count,
            "direct anthropic request preflight normalized"
        );
    }

    let mut automatic = replay.automatic.clone();
    let context = DirectAnthropicDispatchContext {
        key: &key,
        endpoint: public_path,
        model: &original_model,
        effective_model: &effective_model,
        authoritative_target,
        model_profile: model_profile.as_deref(),
        model_profile_prompt_sha256: model_profile_prompt_sha256.as_deref(),
        guard_request: &guard_request,
        request_uri: &replay.uri,
        request_headers: &replay.headers,
        request_body: &replay.body,
        deps: &deps,
        automatic: None,
    };
    let preference_model =
        if authoritative_target { effective_model.as_str() } else { original_model.as_str() };
    let preferred_channel =
        core_store::kiro_model_channel_preference(&model_channel_preferences, preference_model);
    let route_queue = order_routes_for_request(routes, preferred_channel);
    // Channels in an active request-path cooldown are skipped up front, so a
    // rate-limited channel is not re-hammered on every request. When that
    // leaves no candidate, preferred-before-kiro keys fall through to the Kiro
    // pool immediately and only-mode keys get a retryable 429.
    let mut shortest_cooldown: Option<Duration> = None;
    let route_queue = route_queue
        .into_iter()
        .filter(|route| {
            match deps
                .anthropic_channel_cooldowns
                .cooldown_for_channel(&route.channel_name)
            {
                Some(active) => {
                    shortest_cooldown = Some(match shortest_cooldown {
                        Some(current) => current.min(active.remaining),
                        None => active.remaining,
                    });
                    false
                },
                None => true,
            }
        })
        .collect::<Vec<_>>();
    if route_queue.is_empty() {
        return if fallback_to_kiro {
            kiro_pool_fallback(replay.rebuild(), &kiro_snapshot_timing)
        } else {
            AnthropicUpstreamDispatchOutcome::Handled(all_channels_cooling_down_response(
                shortest_cooldown,
            ))
        };
    }
    let attempt_limit = match direct_anthropic_attempt_limit(&deps).await {
        Ok(limit) => limit,
        Err(response) => return AnthropicUpstreamDispatchOutcome::Handled(response),
    };
    let route_count = route_queue.len();
    let mut attempt_count = 0_usize;
    let mut thinking_guard_diagnostics = replay.thinking_guard_diagnostics.clone();
    let mut last_failure: Option<axum::response::Response> = None;
    let mut last_upstream_rate_limit: Option<axum::response::Response> = None;
    let mut shortest_local_rpm_rejection: Option<(String, RpmLimitRejection)> = None;
    for (index, route) in route_queue.into_iter().enumerate() {
        if attempt_count >= attempt_limit {
            break;
        }
        if let Some(automatic) = &mut automatic {
            if attempt_count > 0 {
                automatic.advance_primary();
            }
            usage_meta.protocol_trace = automatic.protocol_trace.at(automatic.chain.attempt);
            merge_routing_diagnostics_json(
                &mut usage_meta,
                &serde_json::json!({"request_chain":automatic.chain,
                    "pool_retry":{"next_layer_available":automatic.next_layer_available}})
                .to_string(),
            );
        }
        attempt_count = attempt_count.saturating_add(1);
        let context = DirectAnthropicDispatchContext {
            automatic: automatic.as_ref(),
            ..context
        };
        let response = match dispatch_one_route(
            &context,
            &route,
            &preflight,
            &mut usage_meta,
            &mut thinking_guard_diagnostics,
        )
        .await
        {
            Ok(response) => response,
            Err(rejection) => {
                attempt_count = attempt_count.saturating_sub(1);
                let replace = shortest_local_rpm_rejection
                    .as_ref()
                    .is_none_or(|(_, current)| rejection.retry_after < current.retry_after);
                if replace {
                    shortest_local_rpm_rejection = Some((route.channel_name.clone(), rejection));
                }
                let has_next_route = attempt_count < attempt_limit && index + 1 < route_count;
                if has_next_route || fallback_to_kiro {
                    usage_meta.mark_failover();
                }
                continue;
            },
        };
        if automatic
            .as_ref()
            .is_some_and(|request| request.next_layer_available)
            && matches!(response.status().as_u16(), 403 | 429 | 502 | 503)
        {
            note_direct_channel_failure(
                &deps,
                &route,
                response.status(),
                response.headers(),
                &usage_meta,
            )
            .await;
            return AnthropicUpstreamDispatchOutcome::Handled(response);
        }
        let is_preferred_route = preferred_channel
            .map(|channel| route.channel_name == channel)
            .unwrap_or(false);
        if !should_failover_direct_route(response.status(), is_preferred_route) {
            return AnthropicUpstreamDispatchOutcome::Handled(response);
        }
        note_direct_channel_failure(
            &deps,
            &route,
            response.status(),
            response.headers(),
            &usage_meta,
        )
        .await;
        let has_next_route = attempt_count < attempt_limit && index + 1 < route_count;
        if has_next_route || fallback_to_kiro {
            usage_meta.mark_failover();
        }
        usage_meta.error_message = None;
        usage_meta.error_class = None;
        usage_meta.error_body = None;
        usage_meta.response_body = None;
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            last_upstream_rate_limit = Some(response);
        } else {
            last_failure = Some(response);
        }
    }

    if fallback_to_kiro {
        if let Some(automatic) = &mut automatic {
            if attempt_count > 0 {
                automatic.advance_primary();
            }
        }
        replay.automatic = automatic;
        replay.thinking_guard_diagnostics = thinking_guard_diagnostics;
        kiro_pool_fallback(replay.rebuild(), &kiro_snapshot_timing)
    } else {
        AnthropicUpstreamDispatchOutcome::Handled(
            last_upstream_rate_limit
                .or_else(|| {
                    shortest_local_rpm_rejection.map(|(channel_name, rejection)| {
                        direct_anthropic_rpm_limit_response(&channel_name, rejection)
                    })
                })
                .or(last_failure)
                .unwrap_or_else(|| {
                    kiro_json_error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "api_error",
                        "direct Anthropic upstream route is not available",
                    )
                }),
        )
    }
}

async fn direct_anthropic_attempt_limit(
    deps: &ProviderDispatchDeps,
) -> Result<usize, axum::response::Response> {
    deps.admin_config_store
        .get_admin_runtime_config()
        .await
        .map(|config| {
            usize::try_from(config.account_failure_retry_limit)
                .unwrap_or(usize::MAX)
                .max(1)
        })
        .map_err(|err| {
            tracing::warn!(
                error = %err,
                "failed to load direct anthropic account attempt limit"
            );
            kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "runtime config store error",
            )
        })
}

fn direct_anthropic_rpm_limit_response(
    channel_name: &str,
    rejection: RpmLimitRejection,
) -> axum::response::Response {
    let retry_after_seconds = rejection
        .retry_after
        .as_secs()
        .saturating_add(u64::from(rejection.retry_after.subsec_nanos() > 0))
        .max(1);
    let message = format!(
        "Direct Anthropic channel `{channel_name}` reached its configured RPM limit: observed {} \
         request starts, limit {}. Please retry after {retry_after_seconds} seconds.",
        rejection.observed, rejection.limit
    );
    let mut response =
        anthropic_json_error(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", &message);
    if let Ok(value) = header::HeaderValue::from_str(&retry_after_seconds.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

const DIRECT_CHANNEL_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(60);
const DIRECT_CHANNEL_SERVER_ERROR_COOLDOWN: Duration = Duration::from_secs(30);
const DIRECT_CHANNEL_MAX_RETRY_AFTER_COOLDOWN: Duration = Duration::from_secs(10 * 60);
const DIRECT_CHANNEL_ERROR_SNIPPET_CHARS: usize = 300;

fn all_channels_cooling_down_response(shortest_wait: Option<Duration>) -> axum::response::Response {
    let retry_after = shortest_wait
        .map(|wait| wait.as_secs().max(1).to_string())
        .unwrap_or_else(|| "1".to_string());
    let mut response = kiro_json_error(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limit_error",
        "All upstream channels are cooling down. Please retry later.",
    );
    if let Ok(value) = header::HeaderValue::from_str(&retry_after) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

fn direct_channel_cooldown_for_failure(status: StatusCode, headers: &HeaderMap) -> Duration {
    let default = if status == StatusCode::TOO_MANY_REQUESTS {
        DIRECT_CHANNEL_RATE_LIMIT_COOLDOWN
    } else {
        DIRECT_CHANNEL_SERVER_ERROR_COOLDOWN
    };
    super::errors::retry_after_header_duration(headers)
        .map(|wait| wait.clamp(Duration::from_secs(1), DIRECT_CHANNEL_MAX_RETRY_AFTER_COOLDOWN))
        .unwrap_or(default)
}

/// Record one failed channel attempt: arm the request-path cooldown for
/// retryable failures and persist the failure as the channel's `last_error`.
async fn note_direct_channel_failure(
    deps: &ProviderDispatchDeps,
    route: &ProviderAnthropicUpstreamRoute,
    status: StatusCode,
    response_headers: &HeaderMap,
    usage_meta: &ProviderUsageMetadata,
) {
    if is_retryable_direct_status(status) {
        let cooldown = direct_channel_cooldown_for_failure(status, response_headers);
        deps.anthropic_channel_cooldowns
            .mark_channel_cooldown(&route.channel_name, cooldown);
        tracing::warn!(
            channel = %route.channel_name,
            status = status.as_u16(),
            cooldown_ms = cooldown.as_millis() as u64,
            "marked direct anthropic channel in request-path cooldown"
        );
    }
    let detail = usage_meta
        .error_body
        .as_deref()
        .or(usage_meta.error_message.as_deref())
        .unwrap_or("");
    let detail = detail
        .chars()
        .take(DIRECT_CHANNEL_ERROR_SNIPPET_CHARS)
        .collect::<String>();
    let error = if detail.is_empty() {
        format!("http {} from direct upstream", status.as_u16())
    } else {
        format!("http {} from direct upstream: {detail}", status.as_u16())
    };
    if let Err(err) = deps
        .control_store
        .record_anthropic_upstream_channel_error(&route.channel_name, &error, now_millis())
        .await
    {
        tracing::warn!(
            channel = %route.channel_name,
            error = %err,
            "failed to persist direct anthropic channel error"
        );
    }
}

/// Apply the same structured moderation review used by the native Kiro path.
/// The direct Anthropic pool short-circuits `dispatch_kiro_proxy`, so it must
/// perform review and the reviewed-rejection fallback before selecting a
/// direct channel.
struct DirectAnthropicModerationInput<'a> {
    route: &'a ProviderAnthropicUpstreamRoute,
    key: &'a AuthenticatedKey,
    endpoint: &'a str,
    model: &'a str,
    request_headers: &'a HeaderMap,
    body: &'a Bytes,
    payload: &'a llm_access_kiro::anthropic::types::MessagesRequest,
    session_id: Option<&'a str>,
}

enum DirectAnthropicModerationOutcome {
    Allow(Box<ProviderUsageMetadata>),
    Handled(axum::response::Response),
}

async fn enforce_direct_anthropic_moderation(
    input: DirectAnthropicModerationInput<'_>,
    deps: &ProviderDispatchDeps,
    mut usage_meta: ProviderUsageMetadata,
) -> DirectAnthropicModerationOutcome {
    let client_ip = extract_client_ip_from_headers(input.request_headers);
    let screening = screen_kiro_moderation(
        input.route.moderation_enabled,
        &deps.moderation_gate,
        ModerationRequest {
            provider: MODERATION_PROVIDER_KIRO,
            key: input.key,
            session_id: input.session_id,
            endpoint: input.endpoint,
            model: input.model,
            headers: input.request_headers,
            body: input.body,
            client_ip: &client_ip,
        },
        super::request_usage::original_for_moderation().as_deref(),
        || moderation_text_for_kiro(input.payload),
    ).await;
    let audit = screening.kiro_audit(
        input.route.moderation_enabled,
        &deps.moderation_gate,
        input.session_id,
    );
    merge_routing_diagnostics_json(&mut usage_meta, &audit.to_string());
    match apply_content_reviews(
        [screening],
        &deps.moderation_gate,
        input.key,
        ContentReviewInput {
            client_body: input.body,
            normalized_body: input.body,
        },
        deps,
    )
    .await
    {
        ContentGate::Allow {
            diagnostics: Some(diagnostics),
            ..
        } => {
            merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            DirectAnthropicModerationOutcome::Allow(Box::new(usage_meta))
        },
        ContentGate::Allow {
            diagnostics: None,
            ..
        } => DirectAnthropicModerationOutcome::Allow(Box::new(usage_meta)),
        ContentGate::Block {
            review_id,
            diagnostics,
            source,
        } => {
            let mut diagnostics = diagnostics;
            let config = if is_moderation_fallback_hop(input.request_headers) {
                Err("nested_hop")
            } else if !source.allows_fallback() || !input.key.moderation_fallback_enabled {
                Err("key_disabled")
            } else {
                deps.admin_config_store.get_admin_runtime_config().await.map_err(|error| {
                    tracing::warn!(%error, "moderation fallback configuration unavailable");
                    "config_unavailable"
                })
            };
            let fallback_config = ModerationFallbackConfig::for_block(
                config.as_ref().map_err(|reason| *reason),
                input.key,
                input.model,
                source,
                &mut diagnostics,
            );
            if let Some(fallback_config) = fallback_config {
                let permit = match try_acquire_key_permit(
                    &deps.request_limiter,
                    input.key,
                    input.route.request_max_concurrency,
                    input.route.request_min_start_interval_ms,
                ) {
                    Ok(permit) => permit,
                    Err(rejection) => {
                        if let Some(diagnostics) = &diagnostics {
                            merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
                        }
                        usage_meta.capture_error_class("key_concurrency");
                        capture_error_message(&mut usage_meta, "Kiro key request limit reached");
                        if let Err(error) = record_kiro_selection_failure(KiroSelectionFailureRecord {
                            control_store: deps.control_store.as_ref(),
                            key: input.key,
                            endpoint: input.endpoint,
                            model: Some(input.model),
                            status: StatusCode::TOO_MANY_REQUESTS,
                            meta: &usage_meta,
                        }).await {
                            tracing::warn!(%error, "failed to record a rate-limited review handoff");
                        }
                        return DirectAnthropicModerationOutcome::Handled(kiro_key_limit_response(
                            &rejection,
                        ));
                    },
                };
                let response = dispatch_moderation_fallback(ModerationFallbackInput {
                    liftgate: None,
                    key: input.key.clone(),
                    provider_type: ProviderType::Kiro,
                    endpoint: input.endpoint.to_string(),
                    query: None,
                    original_model: Some(input.model.to_string()),
                    request_headers: input.request_headers.clone(),
                    client_body: input.body.clone(),
                    body: input.body.clone(),
                    config: fallback_config,
                    // Retain the moderation audit even if success logging is disabled.
                    capture_success_details: true,
                    permit: Arc::new(permit),
                    usage_meta,
                    control_store: Arc::clone(&deps.control_store),
                    review_id,
                    review_diagnostics: diagnostics.map(|value| value.to_string()),
                })
                .await;
                return DirectAnthropicModerationOutcome::Handled(response);
            }
            if let Some(diagnostics) = diagnostics {
                merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            }
            let (status, kind, message) = if matches!(config, Err("config_unavailable")) {
                let message = "Moderation fallback configuration unavailable".to_owned();
                usage_meta.capture_error_class("moderation_fallback_config_unavailable");
                capture_error_message(&mut usage_meta, &message);
                (StatusCode::INTERNAL_SERVER_ERROR, "api_error", message)
            } else {
                let message = source.capture_rejection(&review_id, input.session_id, &mut usage_meta);
                (StatusCode::FORBIDDEN, "permission_error", message)
            };
            if let Err(error) = record_kiro_selection_failure(KiroSelectionFailureRecord {
                control_store: deps.control_store.as_ref(),
                key: input.key,
                endpoint: input.endpoint,
                model: Some(input.model),
                status,
                meta: &usage_meta,
            }).await {
                tracing::warn!(%error, "failed to record direct Anthropic moderation block");
            }
            DirectAnthropicModerationOutcome::Handled(kiro_json_error(status, kind, &message))
        },
        ContentGate::ReviewFailed {
            review_id,
            failure,
            diagnostics,
        } => {
            let status = failure.status();
            merge_routing_diagnostics_json(&mut usage_meta, &diagnostics.to_string());
            let message = format!("moderation review {review_id} failed: {}", failure.message);
            usage_meta.capture_error_class(failure.kind);
            capture_error_message(&mut usage_meta, &message);
            if let Some(response) = &failure.terminal_response {
                capture_response_body(&mut usage_meta, &response.public_body());
            }
            if let Err(error) = record_kiro_selection_failure(KiroSelectionFailureRecord {
                control_store: deps.control_store.as_ref(),
                key: input.key,
                endpoint: input.endpoint,
                model: Some(input.model),
                status,
                meta: &usage_meta,
            })
            .await
            {
                tracing::warn!(%error, "failed to record direct Anthropic review rejection");
            }
            DirectAnthropicModerationOutcome::Handled(failure.terminal_response.map_or_else(
                || {
                    kiro_json_error(
                        status,
                        "api_error",
                        super::structured_review::PUBLIC_REVIEW_ERROR_MESSAGE,
                    )
                },
                |response| response.into_response(),
            ))
        },
    }
}

fn order_routes_for_request(
    mut routes: Vec<ProviderAnthropicUpstreamRoute>,
    preferred_channel: Option<&str>,
) -> Vec<ProviderAnthropicUpstreamRoute> {
    let mut ordered = Vec::with_capacity(routes.len());
    if let Some(channel) = preferred_channel
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if let Some(index) = routes
            .iter()
            .position(|route| route.channel_name == channel)
        {
            ordered.push(routes.remove(index));
        }
    }
    if let Some(route) = select_weighted_route_global(&mut routes) {
        ordered.push(route);
    }
    let mut local_scheduler = SmoothWeightedRoundRobin::default();
    while let Some(route) = select_weighted_route(&mut local_scheduler, &mut routes) {
        ordered.push(route);
    }
    ordered
}

fn select_weighted_route_global(
    routes: &mut Vec<ProviderAnthropicUpstreamRoute>,
) -> Option<ProviderAnthropicUpstreamRoute> {
    let mut scheduler = DIRECT_ANTHROPIC_SCHEDULER
        .lock()
        .expect("direct anthropic scheduler lock");
    select_weighted_route(&mut scheduler, routes)
}

fn select_weighted_route(
    scheduler: &mut SmoothWeightedRoundRobin,
    routes: &mut Vec<ProviderAnthropicUpstreamRoute>,
) -> Option<ProviderAnthropicUpstreamRoute> {
    if routes.is_empty() {
        return None;
    }
    let weighted = routes
        .iter()
        .map(|route| WeightedChannel {
            name: route.channel_name.clone(),
            weight: route.weight,
        })
        .collect::<Vec<_>>();
    let selected_name = scheduler.select(&weighted).map(str::to_string);
    let index = selected_name
        .and_then(|name| routes.iter().position(|route| route.channel_name == name))
        .unwrap_or(0);
    Some(routes.remove(index))
}

async fn dispatch_one_route(
    context: &DirectAnthropicDispatchContext<'_>,
    route: &ProviderAnthropicUpstreamRoute,
    preflight: &PreprocessedMessagesRequest,
    usage_meta: &mut ProviderUsageMetadata,
    thinking_guard_diagnostics: &mut Option<super::KiroThinkingGuardDiagnostics>,
) -> Result<axum::response::Response, RpmLimitRejection> {
    let permit_result = if let Some(automatic) = context.automatic {
        automatic.acquire_kiro_permit(
            &context.deps.request_limiter,
            context.key,
            route.request_max_concurrency,
            route.request_min_start_interval_ms,
        )
    } else {
        try_acquire_key_permit(
            &context.deps.request_limiter,
            context.key,
            route.request_max_concurrency,
            route.request_min_start_interval_ms,
        )
        .map(Arc::new)
    };
    let key_permit = match permit_result {
        Ok(permit) => permit,
        Err(rejection) => return Ok(kiro_key_limit_response(&rejection)),
    };
    let channel_permit = match context.deps.request_limiter.try_acquire(
        format!("anthropic-upstream-channel:{}", route.channel_name),
        Some(route.channel_max_concurrency),
        Some(route.channel_min_start_interval_ms),
    ) {
        Ok(permit) => permit,
        Err(rejection) => return Ok(kiro_key_limit_response(&rejection)),
    };
    if thinking_guard_diagnostics.is_none() && context.key.kiro_thinking_guard_enabled {
        *thinking_guard_diagnostics = match super::kiro_thinking_guard::inspect_messages(
            context.key,
            super::kiro_thinking_guard::KiroThinkingGuardInput {
                payload: context.guard_request,
                meta: usage_meta,
                uri: context.request_uri,
                headers: context.request_headers,
                body: context.request_body,
            },
            key_permit.clone(),
            context.deps,
        )
        .await
        {
            Ok(diagnostics) => Some(diagnostics),
            Err(response) => return Ok(response),
        };
        if let Some(diagnostics) = thinking_guard_diagnostics.as_ref() {
            merge_routing_diagnostics_json(usage_meta, &diagnostics.json);
        }
    }

    if let Some(automatic) = context.automatic {
        automatic.admit_kiro(key_permit.clone());
    }
    let upstream_url = match build_messages_url(&route.base_url) {
        Ok(url) => url,
        Err(err) => {
            tracing::warn!(
                channel = %route.channel_name,
                error = %err,
                "direct anthropic upstream url is invalid"
            );
            return Ok(kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "direct Anthropic upstream URL is invalid",
            ));
        },
    };
    let client = match anthropic_upstream_client(route.proxy.as_ref()) {
        Ok(client) => client,
        Err(err) => {
            tracing::warn!(
                channel = %route.channel_name,
                error = %err,
                "direct anthropic upstream client build failed"
            );
            return Ok(kiro_json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "api_error",
                "direct Anthropic upstream client build failed",
            ));
        },
    };
    merge_routing_diagnostics_json(
        usage_meta,
        &build_direct_anthropic_routing_diagnostics(
            &route.channel_name,
            &route.pool_mode_at_event,
            preflight,
            context.model,
            context.effective_model,
            context.model_profile,
            context.model_profile_prompt_sha256,
        ),
    );
    let (route_payload, mapped_model) = match build_route_payload(
        if context.authoritative_target { "{}" } else { &route.model_name_map_json },
        &preflight.request,
    ) {
        Ok(output) => output,
        Err(err) => {
            tracing::warn!(
                key_id = %context.key.key_id,
                channel = %route.channel_name,
                error = %err,
                "direct anthropic model mapping failed"
            );
            return Ok(kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "model mapping failed",
            ));
        },
    };
    let upstream_body = match serde_json::to_vec(&route_payload) {
        Ok(body) => Bytes::from(body),
        Err(err) => {
            tracing::warn!(
                key_id = %context.key.key_id,
                channel = %route.channel_name,
                error = %err,
                "direct anthropic upstream body serialization failed"
            );
            return Ok(kiro_json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "request serialization failed",
            ));
        },
    };
    capture_upstream_request_body_json(usage_meta, &upstream_body);
    let mut request = apply_anthropic_auth_headers(
        client.post(upstream_url),
        &route.api_key,
        context
            .request_headers
            .get("anthropic-version")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(ANTHROPIC_VERSION_2023_06_01),
    )
    .header(header::CONTENT_TYPE, "application/json")
    .body(upstream_body.clone());
    let mapped_model = if context.authoritative_target {
        Some(context.effective_model.to_string())
    } else {
        mapped_model
    };
    let usage_context = DirectAnthropicUsageContext::from_dispatch(context, mapped_model.clone());
    for header_name in ["anthropic-beta", "accept", "user-agent"] {
        if let Some(value) = context.request_headers.get(header_name) {
            request = request.header(header_name, value.clone());
        }
    }
    let rpm_reservation = context.deps.rpm_limiter.try_reserve(
        &format!("anthropic:{}", route.channel_name),
        route.channel_rpm_limit,
        Instant::now(),
    )?;
    let response =
        match send_upstream_request(&client, request, usage_meta, Some(rpm_reservation), super::upstream_protocol::SendInfo {
            protocol: super::upstream_protocol::Wire::AnthropicMessages,
            account: &route.channel_name,
            model: Some(mapped_model.as_deref().unwrap_or(context.effective_model)),
            scope: "inference",
        }).await {
            Ok(response) => response,
            Err(err) => {
                capture_error_message(usage_meta, &err.to_string());
                usage_meta.capture_error_class("upstream_transport_error");
                let status = StatusCode::BAD_GATEWAY;
                record_direct_usage(
                    &usage_context,
                    route,
                    status,
                    AnthropicUsageSummary::missing(),
                    usage_meta,
                    Some(upstream_body.clone()),
                )
                .await;
                return Ok(kiro_json_error(
                    status,
                    "api_error",
                    "direct Anthropic upstream request failed",
                ));
            },
        };
    usage_meta.mark_upstream_headers();
    let status = response.status();
    let headers = response.headers().clone();
    if status.is_success() && is_anthropic_event_stream(&headers) {
        // The key/channel permits move into the streamed body so the
        // concurrency caps stay held until the stream finishes, matching the
        // Kiro path where permits live in the response context.
        return Ok(build_streaming_downstream_response(
            status,
            &headers,
            response,
            usage_context,
            route.clone(),
            usage_meta.clone(),
            upstream_body,
            vec![key_permit, Arc::new(channel_permit)],
        ));
    }

    let body = match read_limited_response_body(response, MAX_DIRECT_ANTHROPIC_RESPONSE_BYTES).await
    {
        Ok(body) => body,
        Err(err) => {
            capture_error_message(usage_meta, &err);
            usage_meta.capture_error_class("upstream_body_error");
            let status = StatusCode::BAD_GATEWAY;
            record_direct_usage(
                &usage_context,
                route,
                status,
                AnthropicUsageSummary::missing(),
                usage_meta,
                Some(upstream_body),
            )
            .await;
            return Ok(kiro_json_error(
                status,
                "api_error",
                "direct Anthropic upstream response read failed",
            ));
        },
    };
    usage_meta.mark_post_headers_body();
    usage_meta.mark_stream_finish();
    if !status.is_success() {
        capture_error_bytes(usage_meta, &body);
        usage_meta.capture_error_class("upstream_error");
    }
    let usage = parse_anthropic_response_usage(&headers, &body);
    let usage = if !status.is_success() && is_retryable_direct_status(status) {
        AnthropicUsageSummary::missing()
    } else {
        usage
    };
    record_direct_usage(&usage_context, route, status, usage, usage_meta, Some(upstream_body))
        .await;
    Ok(build_downstream_response(status, &headers, body))
}

async fn read_limited_response_body(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<Bytes, String> {
    if response
        .content_length()
        .is_some_and(|len| len > max_bytes as u64)
    {
        return Err("direct Anthropic upstream response is too large".to_string());
    }
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|err| format!("failed to read direct Anthropic upstream body: {err}"))?;
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err("direct Anthropic upstream response is too large".to_string());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(body))
}

fn is_anthropic_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .any(|part| part.trim().eq_ignore_ascii_case("text/event-stream"))
        })
}

fn is_retryable_direct_status(status: StatusCode) -> bool {
    status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS || status.as_u16() == 529
}

fn should_failover_direct_route(status: StatusCode, is_preferred_route: bool) -> bool {
    !status.is_success() && (is_retryable_direct_status(status) || is_preferred_route)
}

#[allow(clippy::too_many_arguments, reason = "streaming context mirrors the non-stream path")]
fn build_streaming_downstream_response(
    status: StatusCode,
    headers: &HeaderMap,
    response: reqwest::Response,
    usage_context: DirectAnthropicUsageContext,
    route: ProviderAnthropicUpstreamRoute,
    mut usage_meta: ProviderUsageMetadata,
    upstream_body: Bytes,
    permits: Vec<Arc<LimitPermit>>,
) -> axum::response::Response {
    let mut body_stream = response.bytes_stream();
    let body = stream! {
        let _permits = permits;
        let mut usage = AnthropicUsageSummary::missing();
        let mut pending_line = String::new();
        while let Some(chunk_result) = body_stream.next().await {
            let chunk = match chunk_result {
                Ok(chunk) => chunk,
                Err(err) => {
                    capture_error_message(&mut usage_meta, &err.to_string());
                    usage_meta.capture_error_class("upstream_body_error");
                    usage_meta.mark_stream_internal_incomplete();
                    record_direct_usage(
                        &usage_context,
                        &route,
                        StatusCode::BAD_GATEWAY,
                        AnthropicUsageSummary::missing(),
                        &usage_meta,
                        Some(upstream_body.clone()),
                    )
                    .await;
                    yield Err(io::Error::other(format!(
                        "failed to read direct Anthropic upstream stream: {err}"
                    )));
                    return;
                },
            };
            usage_meta.observe_stream_write(chunk.len(), None);
            observe_anthropic_sse_chunk(&chunk, &mut pending_line, &mut usage);
            yield Ok::<Bytes, io::Error>(chunk);
        }
        observe_anthropic_sse_tail(&mut pending_line, &mut usage);
        usage_meta.mark_post_headers_body();
        usage_meta.mark_stream_completed_cleanly();
        record_direct_usage(
            &usage_context,
            &route,
            status,
            usage,
            &usage_meta,
            Some(upstream_body),
        )
        .await;
    };
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        if is_hop_by_hop_header(name.as_str()) || *name == header::CONTENT_LENGTH {
            continue;
        }
        builder = builder.header(name, value);
    }
    builder
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn observe_anthropic_sse_chunk(
    chunk: &Bytes,
    pending_line: &mut String,
    usage: &mut AnthropicUsageSummary,
) {
    pending_line.push_str(&String::from_utf8_lossy(chunk));
    while let Some(line_end) = pending_line.find('\n') {
        let mut line = pending_line[..line_end].to_string();
        if line.ends_with('\r') {
            line.pop();
        }
        observe_anthropic_sse_line(&line, usage);
        pending_line.drain(..=line_end);
    }
}

fn observe_anthropic_sse_tail(pending_line: &mut String, usage: &mut AnthropicUsageSummary) {
    if pending_line.is_empty() {
        return;
    }
    let line = std::mem::take(pending_line);
    observe_anthropic_sse_line(&line, usage);
}

fn observe_anthropic_sse_line(line: &str, usage: &mut AnthropicUsageSummary) {
    let Some(data) = line.trim_start().strip_prefix("data:") else {
        return;
    };
    let data = data.trim();
    if data.is_empty() || data == "[DONE]" {
        return;
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(data) else {
        return;
    };
    *usage = merge_usage(*usage, parse_usage_from_value(&value));
}

fn parse_anthropic_response_usage(headers: &HeaderMap, body: &Bytes) -> AnthropicUsageSummary {
    if is_anthropic_event_stream(headers) {
        return parse_anthropic_sse_usage(body);
    }
    serde_json::from_slice::<serde_json::Value>(body)
        .map(|value| parse_usage_from_value(&value))
        .unwrap_or_else(|_| AnthropicUsageSummary::missing())
}

fn parse_anthropic_sse_usage(body: &Bytes) -> AnthropicUsageSummary {
    let mut usage = AnthropicUsageSummary::missing();
    let mut pending_line = String::new();
    observe_anthropic_sse_chunk(body, &mut pending_line, &mut usage);
    observe_anthropic_sse_tail(&mut pending_line, &mut usage);
    usage
}

async fn record_direct_usage(
    context: &DirectAnthropicUsageContext,
    route: &ProviderAnthropicUpstreamRoute,
    status: StatusCode,
    usage: AnthropicUsageSummary,
    meta: &ProviderUsageMetadata,
    upstream_request_body_json: Option<Bytes>,
) {
    let (billable_uncached_input_tokens, billable_cached_input_tokens) =
        direct_anthropic_billing_input_tokens(usage, &route.cache_hit_rate_limits);
    let billable_tokens = if usage.usage_missing {
        0
    } else {
        core_store::compute_kiro_billable_tokens(
            Some(context.mapped_model.as_deref().unwrap_or(&context.model)),
            billable_uncached_input_tokens,
            billable_cached_input_tokens,
            usage.output_tokens.max(0) as u64,
            &parse_billable_multipliers(&route.billable_model_multipliers_json),
        )
    };
    let used_at_ms = now_millis();
    let event = UsageEvent {
        event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        created_at_ms: used_at_ms,
        provider_type: ProviderType::Kiro,
        protocol_family: ProtocolFamily::Anthropic,
        key_id: context.key.key_id.clone(),
        key_name: context.key.key_name.clone(),
        account_name: Some(route.channel_name.clone()),
        account_group_id_at_event: route.account_group_id_at_event.clone(),
        route_strategy_at_event: Some(route.route_strategy_at_event),
        request_method: meta.request_method.clone(),
        request_url: meta.request_url.clone(),
        endpoint: context.endpoint.clone(),
        model: Some(context.model.clone()),
        mapped_model: context.mapped_model.clone(),
        status_code: status.as_u16() as i64,
        request_body_bytes: meta.request_body_bytes,
        quota_failover_count: meta.quota_failover_count,
        retry: meta.retry.clone(),
        routing_diagnostics_json: meta.protocol_diagnostics().or_else(|| {
            Some(
                serde_json::json!({
                "upstream_pool": "direct_anthropic",
                "channel_name": route.channel_name,
                "pool_mode": route.pool_mode_at_event,
                })
                .to_string(),
            )
        }),
        input_uncached_tokens: usage.input_uncached_tokens.max(0),
        input_cached_tokens: usage.input_cached_tokens.max(0),
        output_tokens: usage.output_tokens.max(0),
        billable_tokens: clamp_u64_to_i64(billable_tokens),
        credit_usage: None,
        usage_missing: usage.usage_missing,
        credit_usage_missing: true,
        client_ip: meta.client_ip.clone(),
        ip_region: meta.ip_region.clone(),
        request_headers_json: meta.request_headers_json.clone(),
        upstream_request: meta.upstream_request.clone(),
        last_message_content: meta.last_message_content.clone(),
        client_request_body_json: captured_body_json(&meta.client_request_body_json),
        upstream_request_body_json: captured_body_json(&upstream_request_body_json),
        full_request_json: None,
        error_message: meta.error_message.clone(),
        error_class: meta.error_class.clone(),
        session_blocked: meta.session_blocked,
        response_image_count: None,
        error_body: meta.error_body.clone(),
        response_body: meta.response_body.clone(),
        timing: meta.to_timing(),
        stream: meta.to_stream_details(),
    };
    if let Err(err) = context
        .deps
        .control_store
        .apply_usage_rollup_owned(event)
        .await
    {
        tracing::warn!(
            key_id = %context.key.key_id,
            channel = %route.channel_name,
            error = %err,
            "failed to record direct anthropic upstream usage event"
        );
    }
    let delta = AnthropicUpstreamChannelUsageDelta {
        input_uncached_tokens: usage.input_uncached_tokens.max(0) as u64,
        input_cached_tokens: usage.input_cached_tokens.max(0) as u64,
        output_tokens: usage.output_tokens.max(0) as u64,
        billable_tokens,
        usage_missing: usage.usage_missing,
        used_at_ms,
    };
    if let Err(err) = context
        .deps
        .control_store
        .record_anthropic_upstream_channel_usage(&route.channel_name, delta)
        .await
    {
        tracing::warn!(
            key_id = %context.key.key_id,
            channel = %route.channel_name,
            error = %err,
            "failed to record direct anthropic upstream channel usage"
        );
    }
}

fn direct_anthropic_billing_input_tokens(
    usage: AnthropicUsageSummary,
    limits: &[core_store::AnthropicCacheHitRateLimit],
) -> (u64, u64) {
    let input_uncached_tokens = usage.input_uncached_tokens.max(0) as u64;
    let cache_creation_input_tokens = usage.cache_creation_input_tokens.max(0) as u64;
    let cache_read_input_tokens = usage.cache_read_input_tokens.max(0) as u64;
    let total_input_tokens = input_uncached_tokens
        .saturating_add(cache_creation_input_tokens)
        .saturating_add(cache_read_input_tokens);
    let billable_cached_input_tokens = core_store::cap_anthropic_cache_read_tokens(
        total_input_tokens,
        cache_read_input_tokens,
        limits,
    );
    let reclassified_cache_read_tokens =
        cache_read_input_tokens.saturating_sub(billable_cached_input_tokens);
    let billable_uncached_input_tokens = input_uncached_tokens
        .saturating_add(cache_creation_input_tokens)
        .saturating_add(reclassified_cache_read_tokens);
    (billable_uncached_input_tokens, billable_cached_input_tokens)
}

fn parse_billable_multipliers(raw: &str) -> BTreeMap<String, f64> {
    core_store::parse_kiro_billable_model_multipliers_with_defaults(raw)
        .unwrap_or_else(|_| core_store::default_kiro_billable_model_multipliers())
}

fn build_downstream_response(
    status: StatusCode,
    headers: &HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        if is_hop_by_hop_header(name.as_str()) {
            continue;
        }
        builder = builder.header(name, value);
    }
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn is_hop_by_hop_header(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Bytes,
        http::{header, HeaderMap, HeaderValue, StatusCode},
    };
    use llm_access_anthropic_pool::AnthropicUsageSummary;
    use llm_access_core::{
        provider::RouteStrategy,
        store::{AnthropicCacheHitRateLimit, ProviderAnthropicUpstreamRoute},
    };

    use super::{
        build_direct_anthropic_routing_diagnostics, build_route_payload,
        direct_anthropic_billing_input_tokens, is_anthropic_event_stream,
        is_retryable_direct_status, observe_anthropic_sse_chunk, observe_anthropic_sse_tail,
        order_routes_for_request, parse_anthropic_sse_usage, prepare_direct_anthropic_payload,
        should_failover_direct_route, DirectAnthropicPreparedPayload,
    };

    async fn prepare_test_direct_payload(body: &[u8]) -> DirectAnthropicPreparedPayload {
        prepare_direct_anthropic_payload(
            body,
            &crate::kiro_models::KiroModelRegistry::default(),
            Default::default(),
            Default::default(),
        )
        .await
        .expect("test direct payload should be valid")
    }

    fn test_route(channel_name: &str, weight: u64) -> ProviderAnthropicUpstreamRoute {
        ProviderAnthropicUpstreamRoute {
            channel_name: channel_name.to_string(),
            pool_mode_at_event: "kiro_before_anthropic".to_string(),
            account_group_id_at_event: None,
            route_strategy_at_event: RouteStrategy::Auto,
            base_url: "https://example.com".to_string(),
            api_key: "sk-test".to_string(),
            weight,
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            moderation_enabled: true,
            channel_max_concurrency: 1,
            channel_rpm_limit: 5,
            channel_min_start_interval_ms: 0,
            cache_hit_rate_limits: Vec::new(),
            model_name_map_json: "{}".to_string(),
            billable_model_multipliers_json: "{}".to_string(),
            proxy: None,
        }
    }

    #[test]
    fn cache_hit_rate_limit_reclassifies_excess_cache_reads_for_billing() {
        let usage = AnthropicUsageSummary {
            input_uncached_tokens: 10_000,
            input_cached_tokens: 90_000,
            cache_creation_input_tokens: 10_000,
            cache_read_input_tokens: 80_000,
            output_tokens: 1_000,
            usage_missing: false,
        };
        let limits = [AnthropicCacheHitRateLimit {
            min_context_tokens: 64_000,
            max_cache_hit_rate_basis_points: 4_000,
        }];

        let (uncached, cached) = direct_anthropic_billing_input_tokens(usage, &limits);

        assert_eq!(cached, 40_000);
        assert_eq!(uncached, 60_000);
        assert_eq!(uncached + cached, 100_000);
    }

    #[test]
    fn cache_hit_rate_limit_preserves_upstream_billing_split_when_below_cap() {
        let usage = AnthropicUsageSummary {
            input_uncached_tokens: 10_000,
            input_cached_tokens: 30_000,
            cache_creation_input_tokens: 5_000,
            cache_read_input_tokens: 25_000,
            output_tokens: 1_000,
            usage_missing: false,
        };

        let (uncached, cached) = direct_anthropic_billing_input_tokens(usage, &[]);

        assert_eq!(uncached, 15_000);
        assert_eq!(cached, 25_000);
    }

    #[test]
    fn parses_anthropic_sse_usage_without_double_counting_cache() {
        let body = Bytes::from_static(
            br#"event: message_start
data: {"type":"message_start","message":{"usage":{"input_tokens":10,"cache_creation_input_tokens":4,"cache_read_input_tokens":20,"output_tokens":1}}}

event: message_delta
data: {"type":"message_delta","usage":{"output_tokens":9}}

data: [DONE]
"#,
        );

        let usage = parse_anthropic_sse_usage(&body);

        assert!(!usage.usage_missing);
        assert_eq!(usage.input_uncached_tokens, 10);
        assert_eq!(usage.input_cached_tokens, 24);
        assert_eq!(usage.cache_creation_input_tokens, 4);
        assert_eq!(usage.cache_read_input_tokens, 20);
        assert_eq!(usage.output_tokens, 9);
    }

    #[test]
    fn parses_anthropic_sse_usage_across_chunk_boundaries() {
        let mut usage = llm_access_anthropic_pool::AnthropicUsageSummary::missing();
        let mut pending_line = String::new();

        observe_anthropic_sse_chunk(
            &Bytes::from_static(br#"data: {"usage":{"input_tokens":7,"#),
            &mut pending_line,
            &mut usage,
        );
        observe_anthropic_sse_chunk(
            &Bytes::from_static(
                br#""cache_read_input_tokens":2,"output_tokens":4}}
data: [DONE]
"#,
            ),
            &mut pending_line,
            &mut usage,
        );
        observe_anthropic_sse_tail(&mut pending_line, &mut usage);

        assert!(!usage.usage_missing);
        assert_eq!(usage.input_uncached_tokens, 7);
        assert_eq!(usage.input_cached_tokens, 2);
        assert_eq!(usage.output_tokens, 4);
    }

    #[test]
    fn detects_event_stream_content_type_without_allocating_header_name() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("Text/Event-Stream; charset=utf-8"),
        );

        assert!(is_anthropic_event_stream(&headers));
    }

    #[test]
    fn classifies_direct_upstream_retryable_statuses() {
        assert!(is_retryable_direct_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_direct_status(StatusCode::INTERNAL_SERVER_ERROR));
        assert!(is_retryable_direct_status(StatusCode::from_u16(529).expect("status")));
        assert!(!is_retryable_direct_status(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn preferred_channel_failover_accepts_non_retryable_upstream_errors() {
        assert!(should_failover_direct_route(StatusCode::BAD_REQUEST, true));
        assert!(should_failover_direct_route(StatusCode::FORBIDDEN, true));
        assert!(!should_failover_direct_route(StatusCode::BAD_REQUEST, false));
        assert!(!should_failover_direct_route(StatusCode::OK, true));
    }

    #[test]
    fn preferred_model_channel_is_tried_first_without_removing_fallback_routes() {
        let ordered = order_routes_for_request(
            vec![
                test_route("balanced-a", 100),
                test_route("dario", 1),
                test_route("balanced-b", 100),
            ],
            Some("dario"),
        );
        let channel_names = ordered
            .iter()
            .map(|route| route.channel_name.as_str())
            .collect::<Vec<_>>();

        assert_eq!(channel_names.first().copied(), Some("dario"));
        assert_eq!(channel_names.len(), 3);
        assert!(channel_names.contains(&"balanced-a"));
        assert!(channel_names.contains(&"balanced-b"));
    }

    #[test]
    fn builds_route_payload_with_route_specific_model_mapping() {
        let payload = llm_access_kiro::anthropic::types::MessagesRequest {
            model: "public-model".to_string(),
            _max_tokens: 128,
            messages: vec![],
            stream: false,
            system: None,
            tools: None,
            _tool_choice: None,
            thinking: None,
            output_config: None,
            metadata: None,
        };

        let (route_a_payload, route_a_model) =
            build_route_payload(r#"{"public-model":"upstream-a"}"#, &payload)
                .expect("route a payload");
        let (route_b_payload, route_b_model) =
            build_route_payload(r#"{"public-model":"upstream-b"}"#, &payload)
                .expect("route b payload");

        assert_eq!(route_a_model.as_deref(), Some("upstream-a"));
        assert_eq!(route_b_model.as_deref(), Some("upstream-b"));
        assert_eq!(route_a_payload.model, "upstream-a");
        assert_eq!(route_b_payload.model, "upstream-b");
        assert_eq!(payload.model, "public-model");
    }

    #[tokio::test]
    async fn prepares_direct_payload_with_shared_kiro_anthropic_preflight() {
        let payload = serde_json::json!({
            "model": "public-model",
            "max_tokens": 128,
            "messages": [
                {"role": "user", "content": "Run the tool"},
                {
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "toolu.01:bad",
                            "name": "read_file",
                            "input": {"path": "/tmp/test.txt"}
                        }
                    ]
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "toolu.01:bad",
                            "content": "file content"
                        }
                    ]
                }
            ]
        });

        let prepared = prepare_test_direct_payload(payload.to_string().as_bytes()).await;
        assert_eq!(prepared.original_model, "public-model");
        assert_eq!(prepared.preflight.tool_use_id_rewrites.len(), 1);

        let rewritten_id = &prepared.preflight.tool_use_id_rewrites[0].rewritten_tool_use_id;
        assert_ne!(rewritten_id, "toolu.01:bad");
        assert!(rewritten_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'));

        assert_eq!(prepared.preflight.request.messages[1].content[0]["id"], *rewritten_id);
        assert_eq!(prepared.preflight.request.messages[2].content[0]["tool_use_id"], *rewritten_id);
    }

    #[tokio::test]
    async fn prepares_direct_payload_without_kiro_model_whitelist() {
        let dario_models = [
            "claude-fable-5",
            "claude-fable-5[1m]",
            "claude-opus-4-8",
            "claude-opus-4-8[1m]",
            "claude-opus-4-7",
            "claude-opus-4-7[1m]",
            "claude-opus-4-6",
            "claude-opus-4-6[1m]",
            "claude-opus-4-5-20251101",
            "claude-opus-4-5-20251101[1m]",
            "claude-opus-4-1-20250805",
            "claude-opus-4-1-20250805[1m]",
            "claude-sonnet-5",
            "claude-sonnet-5[1m]",
            "claude-sonnet-4-6",
            "claude-sonnet-4-6[1m]",
            "claude-sonnet-4-5-20250929",
            "claude-sonnet-4-5-20250929[1m]",
            "claude-haiku-4-5-20251001",
        ];

        for model in dario_models {
            let payload = serde_json::json!({
                "model": model,
                "max_tokens": 128,
                "messages": [
                    {"role": "user", "content": "hello"}
                ]
            });

            let prepared = prepare_test_direct_payload(payload.to_string().as_bytes()).await;
            let (route_payload, mapped_model) =
                build_route_payload("{}", &prepared.preflight.request).expect("route payload");

            assert_eq!(prepared.original_model, model);
            assert_eq!(route_payload.model, model);
            assert!(mapped_model.is_none());
        }
    }

    #[tokio::test]
    async fn direct_guard_keeps_original_user_turn_before_preflight_role_normalization() {
        let payload = serde_json::json!({
            "model": "claude-fable-5",
            "max_tokens": 128,
            "messages": [
                {"role": "user", "content": "who are you?"},
                {"role": "system", "content": "dynamic client context"}
            ]
        });

        let prepared = prepare_test_direct_payload(payload.to_string().as_bytes()).await;

        assert_eq!(prepared.guard_request.model, "claude-fable-5");
        assert_eq!(prepared.guard_request.messages.len(), 2);
        assert_eq!(prepared.guard_request.messages[0].role, "user");
        assert_eq!(prepared.guard_request.messages[0].content, serde_json::json!("who are you?"));
        assert_eq!(prepared.guard_request.messages[1].role, "system");
    }

    #[tokio::test]
    async fn global_model_profile_wins_over_direct_route_mapping_without_identity_rewrite() {
        let registry = crate::kiro_models::KiroModelRegistry::from_records(vec![
            llm_access_core::store::AdminKiroModelProfile {
                model_id: "claude-fable-5".to_string(),
                kind: llm_access_core::store::KIRO_MODEL_PROFILE_KIND_CUSTOM.to_string(),
                display_name: "Claude Fable 5".to_string(),
                target_model_id: "claude-opus-5".to_string(),
                system_prompt: Some("managed instruction".to_string()),
                subtract_system_prompt_tokens: false,
                system_prompt_token_offset: 5_000,
                enabled: true,
                created_at_ms: 1_000,
                updated_at_ms: 1_000,
            },
        ])
        .expect("registry");
        let payload = serde_json::json!({
            "model": "claude-fable-5",
            "max_tokens": 128,
            "system": "You are Claude Code, Anthropic's official CLI for Claude.\nYou are powered by the model named Claude Opus 5. The exact model ID is claude-opus-5.\nclient instruction",
            "messages": [{"role": "user", "content": "hello"}]
        });

        let prepared = prepare_direct_anthropic_payload(
            payload.to_string().as_bytes(),
            &registry,
            Default::default(),
            Default::default(),
        )
        .await
        .expect("prepared payload");
        let (route_payload, mapped_model) = build_route_payload(
            if prepared.authoritative_target {
                "{}"
            } else {
                r#"{"claude-opus-5":"wrong-target"}"#
            },
            &prepared.preflight.request,
        )
        .expect("route payload");

        assert_eq!(prepared.original_model, "claude-fable-5");
        assert_eq!(prepared.effective_model, "claude-opus-5");
        assert!(prepared.authoritative_target);
        assert_eq!(route_payload.model, "claude-opus-5");
        assert!(mapped_model.is_none());
        let system = route_payload
            .system
            .as_ref()
            .expect("profile system prompt");
        let combined_system = system
            .iter()
            .map(|message| message.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(combined_system.contains(
            "You are powered by the model named Claude Opus 5. The exact model ID is \
             claude-opus-5."
        ));
        assert!(!combined_system.contains("Fable 5"));
        assert!(!combined_system.contains("claude-fable-5"));
        assert!(combined_system.contains("client instruction"));
        assert_eq!(system.last().map(|message| message.text.as_str()), Some("managed instruction"));
    }

    #[tokio::test]
    async fn direct_routing_diagnostics_exposes_preflight_summary() {
        let payload = serde_json::json!({
            "model": "public-model",
            "max_tokens": 128,
            "messages": [
                {"role": "user", "content": "Run the tool"},
                {
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "toolu.01:bad",
                            "name": "read_file",
                            "input": {"path": "/tmp/test.txt"}
                        }
                    ]
                },
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "toolu.01:bad",
                            "content": "file content"
                        }
                    ]
                }
            ]
        });
        let prepared = prepare_test_direct_payload(payload.to_string().as_bytes()).await;

        let diagnostics = build_direct_anthropic_routing_diagnostics(
            "channel-a",
            "preferred_before_kiro",
            &prepared.preflight,
            &prepared.original_model,
            &prepared.effective_model,
            prepared.model_profile.as_deref(),
            prepared.model_profile_prompt_sha256.as_deref(),
        );
        let value: serde_json::Value =
            serde_json::from_str(&diagnostics).expect("diagnostics should be JSON");

        assert_eq!(value["upstream_pool"], "direct_anthropic");
        assert_eq!(value["channel_name"], "channel-a");
        assert_eq!(value["pool_mode"], "preferred_before_kiro");
        assert_eq!(value["preflight"]["normalized"], true);
        assert_eq!(value["preflight"]["change_count"], 1);
        assert_eq!(value["preflight"]["tool_use_id_rewrite_count"], 1);
        assert_eq!(value["preflight"]["tool_use_id_rewrites"][0]["assistant_message_index"], 1);
        assert_eq!(value["preflight"]["tool_use_id_rewrites"][0]["rewritten_tool_result_count"], 1);
    }

    #[tokio::test]
    async fn direct_routing_diagnostics_does_not_mark_schema_observations_as_changes() {
        let payload = serde_json::json!({
            "model": "public-model",
            "max_tokens": 128,
            "tools": [
                {
                    "name": "select_value",
                    "description": "Select a value",
                    "input_schema": {
                        "type": "object",
                        "properties": {
                            "value": {
                                "anyOf": [
                                    {"type": "string"},
                                    {"type": "number"}
                                ]
                            }
                        }
                    }
                }
            ],
            "messages": [
                {"role": "user", "content": "Pick one"}
            ]
        });
        let prepared = prepare_test_direct_payload(payload.to_string().as_bytes()).await;

        let diagnostics = build_direct_anthropic_routing_diagnostics(
            "channel-a",
            "only",
            &prepared.preflight,
            &prepared.original_model,
            &prepared.effective_model,
            prepared.model_profile.as_deref(),
            prepared.model_profile_prompt_sha256.as_deref(),
        );
        let value: serde_json::Value =
            serde_json::from_str(&diagnostics).expect("diagnostics should be JSON");

        assert_eq!(value["preflight"]["normalized"], false);
        assert_eq!(value["preflight"]["change_count"], 0);
        assert_eq!(value["preflight"]["tool_schema_keyword_count"], 1);
        assert_eq!(
            value["preflight"]["tool_validation_summary"]["schema_keyword_counts"]["anyOf"],
            1
        );
    }
}
