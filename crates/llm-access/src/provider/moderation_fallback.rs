//! Protocol-preserving fallback after an explicit structured moderation
//! rejection.

mod chain;
mod custom_service;
mod graph;
mod grok_quota;
pub(super) mod priority;
mod protected;
mod review_route;
use std::{io, sync::Arc, time::Duration};

use async_stream::stream;
use axum::{
    body::{Body, Bytes},
    http::{header, HeaderMap, HeaderName, StatusCode},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use llm_access_anthropic_pool::{merge_usage, parse_usage_from_value, AnthropicUsageSummary};
use llm_access_core::{
    provider::{ProtocolFamily, ProviderType},
    store::{
        AdminRuntimeConfig, AuthenticatedKey, ControlStore, KeyReasoningMode,
        ModerationFallbackTarget,
    },
    usage::{
        ModerationFallbackTrace, UsageEvent, MODERATION_FALLBACK_CURSOR_USAGE_HEADER,
        MODERATION_FALLBACK_HOP_HEADER, MODERATION_FALLBACK_INVOCATION_HEADER,
        MODERATION_FALLBACK_REVIEW_HEADER, MODERATION_FALLBACK_SOURCE_KEY_HEADER,
        MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER, MODERATION_FALLBACK_SOURCE_USAGE_HEADER,
    },
};
use llm_access_responses::usage::{extract_usage_from_bytes, UsageBreakdown};
use llm_access_support::sse::SseDecoder;
pub(super) use protected::{is_grok, PublicOutput};
use serde_json::{json, Value};

use super::{
    errors::{anthropic_json_error, openai_surface_error_response},
    liftgate, response_model,
    usage_meta::{
        capture_client_request_body_json, capture_error_bytes, capture_error_message,
        capture_response_body, capture_upstream_request_body_json, captured_body_json,
        merge_routing_diagnostics_json, send_upstream_request, should_capture_request_details,
    },
    util::{clamp_u64_to_i64, now_millis},
    LimitPermit, ProviderUsageMetadata,
};

const MAX_FALLBACK_RESPONSE_BYTES: usize = super::MAX_PROVIDER_PROXY_BODY_BYTES;
const MAX_FALLBACK_USAGE_DETAIL_BYTES: usize = 8 * 1024 * 1024;
const FALLBACK_BODY_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

use crate::fallback_service::CLIENT as FALLBACK_CLIENT;

#[derive(Clone)]
pub(super) struct ModerationFallbackInput {
    /// Issued only by the admitted Kiro operational fallback path.
    pub liftgate: Option<liftgate::Route>,
    pub key: AuthenticatedKey,
    pub provider_type: ProviderType,
    pub endpoint: String,
    pub query: Option<String>,
    pub original_model: Option<String>,
    pub request_headers: HeaderMap,
    pub client_body: Bytes,
    pub body: Bytes,
    pub config: ModerationFallbackConfig,
    /// Resolved key/review policy for retaining successful fallback payloads.
    pub capture_success_details: bool,
    pub permit: Arc<LimitPermit>,
    pub usage_meta: ProviderUsageMetadata,
    pub control_store: Arc<dyn ControlStore>,
    pub review_id: String,
    pub review_diagnostics: Option<String>,
}

#[derive(Clone)]
pub(super) struct ModerationFallbackConfig {
    content_denied: bool,
    pub(super) stopped: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(super) progress: Option<Arc<parking_lot::Mutex<usize>>>,
    graph: Option<Vec<graph::ResolvedTarget>>,
    node: Option<graph::NodeContext>,
    base_url: String,
    api_key: String,
    model: String,
    provider_type: String,
    additional_targets: Vec<ModerationFallbackTarget>,
}

/// A normal operational failure never consults either of these flags.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReviewTrigger {
    Content,
    ThinkingGuard,
}

impl ModerationFallbackConfig {
    // Eligibility is evaluated on the key's resolved, model-specific plan,
    // including managed routes. An old session can never add a destination.
    pub(super) fn includes_grok(&self) -> bool {
        if let Some(graph) = &self.graph {
            return graph.iter().any(|target| {
                if target.managed_routes.is_empty() {
                    protected::is_grok(&target.target.model)
                } else {
                    target
                        .managed_routes
                        .iter()
                        .any(|route| protected::is_grok(&route.target.model))
                }
            });
        }
        protected::is_grok(&self.model)
            || self
                .additional_targets
                .iter()
                .any(|t| protected::is_grok(&t.model))
    }
    /// Explicit opt-in is per receiving node. Filter before any weighted
    /// selection or retries. An empty result preserves the local decision.
    pub(super) fn for_review(
        config: &AdminRuntimeConfig,
        key: &AuthenticatedKey,
        model: &str,
        trigger: ReviewTrigger,
        diagnostics: &mut Value,
    ) -> Option<Self> {
        let content = trigger == ReviewTrigger::Content;
        let label = if content { "content_review" } else { "thinking_guard" };
        let mut report = json!({
            "trigger": label, "original_model": model, "allowed": false,
            "eligible_nodes": [], "excluded_nodes": [],
        });
        if content && !key.moderation_fallback_enabled {
            report["reason"] = json!("key_disabled");
            diagnostics["review_fallback"] = report;
            return None;
        }
        if key.fallback.graph.is_none() {
            let plan = if content {
                Self::legacy_content_plan(config, key, &mut report)
            } else {
                report["reason"] = json!("graph_not_configured");
                None
            };
            diagnostics["review_fallback"] = report;
            return plan;
        }
        let mut resolved = Self::for_key(config, key, model);
        let mut eligible = Vec::new();
        let mut excluded = Vec::new();
        if let Some(nodes) = &mut resolved.graph {
            nodes.retain(|target| {
                let Some(node) = &target.node else { return false };
                let permitted = target.target.provider_type != "kiro"
                    && target.target.provider_type != liftgate::PROVIDER
                    && !liftgate::reserved_url(&target.target.base_url)
                    && match trigger {
                        ReviewTrigger::Content => node.policy.allow_moderation_fallback,
                        ReviewTrigger::ThinkingGuard => node.policy.allow_thinking_guard_fallback,
                    };
                if permitted {
                    eligible.push(node.node_id.clone());
                } else {
                    excluded.push(node.node_id.clone());
                }
                permitted
            });
        }
        let allowed = !eligible.is_empty();
        report["eligible_nodes"] = json!(eligible);
        report["excluded_nodes"] = json!(excluded);
        report["reason"] = json!(if allowed { "node_opt_in" } else { "no_opted_in_node" });
        report["allowed"] = json!(allowed);
        diagnostics["review_fallback"] = report;
        resolved.content_denied = content;
        allowed.then_some(resolved)
    }

    pub(super) fn for_key(
        config: &AdminRuntimeConfig,
        key: &AuthenticatedKey,
        model: &str,
    ) -> Self {
        if key.fallback.graph.is_some() {
            return Self {
                content_denied: false,
                stopped: None,
                progress: None,
                graph: Some(graph::resolve(config, key, model)),
                node: None,
                base_url: String::new(),
                api_key: String::new(),
                model: model.to_string(),
                provider_type: "custom".into(),
                additional_targets: Vec::new(),
            };
        }
        let global = Self::from(config);
        let mut endpoints = vec![ModerationFallbackTarget {
            provider_type: global.provider_type,
            base_url: global.base_url,
            api_key: global.api_key,
            model: global.model,
        }];
        endpoints.extend(global.additional_targets);
        let mut targets = key
            .fallback
            .targets
            .iter()
            .filter(|target| target.provider_type == "cursor")
            .map(|target| {
            let endpoint = endpoints
                .iter()
                .find(|entry| {
                    entry.provider_type == target.provider_type && entry.model == target.model
                })
                .or_else(|| {
                    endpoints
                        .iter()
                        .find(|entry| entry.provider_type == target.provider_type)
                });
            ModerationFallbackTarget {
                provider_type: target.provider_type.clone(),
                model: target.model.clone(),
                base_url: endpoint
                    .map(|entry| entry.base_url.clone())
                    .unwrap_or_default(),
                api_key: endpoint
                    .map(|entry| entry.api_key.clone())
                    .unwrap_or_default(),
            }
        });
        // Stored configs are validated before dispatch.
        let Some(first) = targets.next() else { return Self::from(config) };
        Self {
            content_denied: false,
            stopped: None,
            progress: None,
            graph: None,
            node: None,
            base_url: first.base_url,
            api_key: first.api_key,
            model: first.model,
            provider_type: first.provider_type,
            additional_targets: targets.collect(),
        }
    }
}

impl From<&AdminRuntimeConfig> for ModerationFallbackConfig {
    fn from(config: &AdminRuntimeConfig) -> Self {
        Self {
            content_denied: false,
            stopped: None,
            progress: None,
            graph: None,
            node: None,
            base_url: config.moderation_fallback_base_url.clone(),
            api_key: config.moderation_fallback_api_key.clone(),
            model: config.moderation_fallback_model.clone(),
            provider_type: "cursor".into(),
            additional_targets: config.moderation_fallback_additional_targets.iter().filter(|t| t.provider_type=="cursor").cloned().collect(),
        }
    }
}

pub(super) fn is_moderation_fallback_hop(headers: &HeaderMap) -> bool {
    headers
        .get(MODERATION_FALLBACK_HOP_HEADER)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim() == "1")
}

fn new_moderation_fallback_trace(input: &ModerationFallbackInput) -> ModerationFallbackTrace {
    let diagnostics = input
        .usage_meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_default();
    let request_chain = serde_json::from_value::<llm_access_core::usage::UsageRequestChain>(
        diagnostics["request_chain"].clone(),
    )
    .ok();
    let source_usage_event_id = request_chain
        .as_ref()
        .and_then(|chain| chain.attempt_usage_event_ids.get(chain.attempt))
        .cloned()
        .unwrap_or_else(|| {
            super::request_usage::unrecorded_id()
                .unwrap_or_else(|| format!("llm-usage-{}", uuid::Uuid::new_v4()))
        });
    // The managed peer already understands reviewed hops with a review ID.
    // Preserve the specific review kind in the source diagnostics.
    ModerationFallbackTrace {
        trigger: match diagnostics["kiro_key_route"]["trigger"].as_str() {
            _ if !input.review_id.is_empty() => "moderation",
            Some("kiro_primary_error") => "kiro_primary_error",
            _ if input.key.fallback.enabled => "key_route",
            _ => "moderation",
        }
        .into(),
        source_usage_event_id,
        request_chain,
        invocation_id: uuid::Uuid::new_v4().to_string(),
        cursor_usage_event_id: format!("llm-usage-{}", uuid::Uuid::new_v4()),
        review_id: input.review_id.clone(),
        source_key_id: input.key.key_id.clone(),
        source_provider: input.provider_type.as_storage_str().to_string(),
    }
}

pub(super) async fn dispatch_moderation_fallback(input: ModerationFallbackInput) -> Response {
    Box::pin(chain::dispatch(input)).await
}

pub(super) async fn dispatch_continuation(
    mut input: ModerationFallbackInput,
    link: Option<&liftgate::Continuation>,
) -> Response {
    if let Some(link) = link {
        merge_routing_diagnostics_json(
            &mut input.usage_meta,
            &json!({"liftgate_affinity":link.report()}).to_string(),
        );
    }
    let handoff = if input.config.includes_grok() && link.is_none_or(liftgate::Continuation::eligible) {
        protected::before_grok(&mut input).await
    } else {
        None
    };
    let Some(mut handoff) = handoff.filter(|h| link.is_none_or(|l| l.target() == h.approved.model))
    else {
        input.config.provider_type = liftgate::PROVIDER.into();
        input.config.model = link.map_or_else(
            || input.original_model.clone().unwrap_or_default(),
            |l| l.target().to_owned(),
        );
        input.config.base_url.clear();
        let trace = new_moderation_fallback_trace(&input);
        let protocol = resolved_protocol_family(input.provider_type, &input.endpoint);
        return fallback_preflight_failure(
            &mut input,
            protocol,
            StatusCode::SERVICE_UNAVAILABLE,
            "Protected continuation unavailable before dispatch",
            "liftgate_continuation_skipped",
            &trace,
        )
        .await;
    };
    if let Some(node) = handoff.target.node.as_mut() {
        node.stage_id = if link.is_some() {"tool-continuation"} else {"session-continuation"}.into();
        node.policy.retries = 0;
    }
    // This one physical attempt is an extra segment ahead of the configured
    // order. It cannot accidentally choose Grok or try the tool result twice.
    input.config.graph = Some(vec![handoff.target]);
    Box::pin(chain::run(input, Some(handoff.approved))).await
}

fn invalid_completed_response(body: &[u8]) -> bool {
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(value)) => {
            value.get("error").is_some_and(|error| !error.is_null())
                || value
                    .get("type")
                    .is_some_and(|kind| kind == "error" || kind == "response.failed")
                || value.get("status").is_some_and(|status| status == "failed")
        },
        _ => true,
    }
}

fn fallback_account_label(meta: &ProviderUsageMetadata) -> String {
    let provider = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| {
            value
                .pointer("/moderation_fallback/target_provider")?
                .as_str()
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "cursor".to_string());
    format!("moderation-fallback/{provider}")
}

async fn dispatch_fallback_attempt(
    mut input: ModerationFallbackInput,
    trace: ModerationFallbackTrace,
    handoff: Option<&liftgate::Approved>,
) -> Response {
    let protocol_family = resolved_protocol_family(input.provider_type, &input.endpoint);
    if handoff.is_none()
        && (liftgate::reserved_url(&input.config.base_url)
            || input.config.provider_type == liftgate::PROVIDER)
    {
        return fallback_preflight_failure(
            &mut input,
            protocol_family,
            StatusCode::FORBIDDEN,
            "Reserved Liftgate service endpoint",
            "liftgate_direct_forbidden",
            &trace,
        )
        .await;
    }
    let api_key = input.config.api_key.trim();
    if handoff.is_none() && api_key.is_empty() {
        return fallback_preflight_failure(
            &mut input,
            protocol_family,
            StatusCode::SERVICE_UNAVAILABLE,
            "moderation fallback API key is not configured",
            "moderation_fallback_not_configured",
            &trace,
        )
        .await;
    }

    let target_model = input.config.model.trim().to_string();
    let wire_model = review_route::wire_model(&input, &target_model);
    let mut upstream_body = match rewrite_request_model(
        &input.body,
        &wire_model,
        (input.provider_type == ProviderType::Kiro).then_some(input.key.reasoning_mode),
    ) {
        Ok(body) => body,
        Err(message) => {
            return fallback_preflight_failure(
                &mut input,
                protocol_family,
                StatusCode::BAD_REQUEST,
                message,
                "moderation_fallback_invalid_request",
                &trace,
            )
            .await;
        },
    };
    let buffer_stream = input.config.provider_type == "cursor"
        && matches!(
            input.endpoint.as_str(),
            "/v1/responses" | "/v1/messages"
        )
        && serde_json::from_slice::<Value>(&input.body)
            .ok()
            .is_some_and(|body| body["stream"] != true);
    if buffer_stream {
        let mut body: Value =
            serde_json::from_slice(&upstream_body).expect("validated fallback JSON");
        body["stream"] = json!(true);
        upstream_body = Bytes::from(serde_json::to_vec(&body).expect("JSON serializes"));
        let mut diagnostics = input
            .usage_meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or_else(|| json!({}));
        diagnostics["moderation_fallback_chain"]["internal_stream_for_headers"] = json!(true);
        input.usage_meta.routing_diagnostics_json = Some(diagnostics.to_string());
    }
    let custom = if input
        .config
        .node
        .as_ref()
        .is_some_and(|node| node.protocol.is_some())
    {
        match custom_service::prepare(&input, &upstream_body, handoff) {
            Ok(prepared) => {
                upstream_body = prepared.body.clone();
                Some(prepared)
            },
            Err(message) => {
                return fallback_preflight_failure(
                    &mut input,
                    protocol_family,
                    StatusCode::BAD_REQUEST,
                    &message,
                    "fallback_node_protocol",
                    &trace,
                )
                .await;
            },
        }
    } else {
        None
    };
    let upstream_url = match custom
        .as_ref()
        .map(|prepared| Ok(prepared.url.clone()))
        .unwrap_or_else(|| {
            fallback_url(
                &input.config.base_url,
                input.endpoint.as_str(),
                input.query.as_deref(),
            )
        }) {
        Ok(url) => url,
        Err(message) => {
            return fallback_preflight_failure(
                &mut input,
                protocol_family,
                StatusCode::INTERNAL_SERVER_ERROR,
                message,
                "moderation_fallback_invalid_config",
                &trace,
            )
            .await;
        },
    };

    capture_client_request_body_json(&mut input.usage_meta, &input.client_body);
    merge_fallback_diagnostics(
        &mut input.usage_meta,
        &input.review_id,
        input.review_diagnostics.as_deref(),
        &upstream_url,
        &target_model,
        &input.config.provider_type,
        &trace,
    );

    let messages = input.endpoint.ends_with("/messages");
    let wire_protocol = if messages { "anthropic_messages" } else { "openai_responses" };
    let mut recovery = None;
    let (client, mut request) = if let Some(approved) = handoff {
        let usage_id = trace
            .request_chain
            .as_ref()
            .map_or(trace.source_usage_event_id.as_str(), |c| c.request_usage_event_id.as_str());
        let body = serde_json::from_slice::<Value>(&input.client_body).unwrap_or_default();
        let mut link = approved
            .ledger()
            .link(
                &input.key.key_id,
                &super::request_usage::handoff_headers(&input.request_headers),
                &body,
                usage_id,
                input.original_model.as_deref().unwrap_or(&target_model),
            )
            .await;
        if let Some(native) = link.restore_history(&body, &upstream_body) {
            upstream_body = Bytes::from(native);
        }
        // This snapshot is write-once. Capture the final peer copy, not the
        // original client echo that is retained separately above.
        capture_upstream_request_body_json(&mut input.usage_meta, &upstream_body);
        let mut pending = link.pending(&target_model, wire_protocol);
        let Some(header) = super::request_usage::handoff_header(usage_id,&link) else {
            let reason = link.denial().unwrap_or("invalid_reference");
            pending["failure"] = json!(reason);
            merge_routing_diagnostics_json(&mut input.usage_meta,&json!({
                "liftgate_recovery":pending,"liftgate_admission":{"allowed":false,"reason":reason}
            }).to_string());
            protected::record_failure(&mut input.usage_meta, reason);
            let mut response = fallback_preflight_failure(
                &mut input,
                protocol_family,
                StatusCode::BAD_GATEWAY,
                "Liftgate recovery ownership could not be verified",
                reason,
                &trace,
            )
            .await;
            response
                .headers_mut()
                .insert("x-should-retry", header::HeaderValue::from_static("false"));
            return response;
        };
        match approved.request(&input.key.key_id,messages, header).await {
            Ok(request) => {
                pending["sent_to_liftgate"] = json!(true);
                merge_routing_diagnostics_json(
                    &mut input.usage_meta,
                    &json!({"liftgate_admission":{"allowed":true},"liftgate_recovery":pending})
                        .to_string(),
                );
                recovery = Some(link);
                (approved.client(), request)
            },
            Err((reason,retry_after_ms)) => {
                pending["failure"] = json!(reason);
                let quota=approved.window();
                merge_routing_diagnostics_json(&mut input.usage_meta,
                    &json!({"liftgate_recovery":pending,"liftgate_admission":{"allowed":false,"reason":reason,"retry_after_ms":retry_after_ms,"quota":quota}}).to_string());
                let mut response = fallback_preflight_failure(
                    &mut input,
                    protocol_family,
                    if retry_after_ms.is_some() {
                        StatusCode::TOO_MANY_REQUESTS
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    },
                    "Liftgate request admission declined",
                    reason,
                    &trace,
                )
                .await;
                response
                    .headers_mut()
                    .insert("x-should-retry", header::HeaderValue::from_static("false"));
                return response;
            },
        }
    } else {
        capture_upstream_request_body_json(&mut input.usage_meta, &upstream_body);
        (&*FALLBACK_CLIENT, FALLBACK_CLIENT.post(upstream_url))
    };
    request = request
        .header(header::CONTENT_TYPE, "application/json")
        .body(upstream_body.clone());
    // Never copy client, hop or custom node headers to the protected route.
    if handoff.is_none() {
        if let Some(prepared) = &custom {
            request = crate::fallback_service::authenticate(request, prepared.protocol, api_key);
            if prepared.protocol
                == llm_access_core::store::FallbackServiceProtocol::AnthropicMessages
            {
                if let Some(beta) = input.request_headers.get("anthropic-beta") {
                    request = request.header("anthropic-beta", beta);
                }
            }
        } else {
            request = request
                .headers(forwarded_request_headers(&input.request_headers))
                .header(header::AUTHORIZATION, format!("Bearer {api_key}"))
                .header("x-api-key", api_key)
                .header(MODERATION_FALLBACK_HOP_HEADER, "1")
                .header(llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER, &trace.trigger)
                .header(MODERATION_FALLBACK_INVOCATION_HEADER, &trace.invocation_id)
                .header(MODERATION_FALLBACK_SOURCE_USAGE_HEADER, &trace.source_usage_event_id)
                .header(MODERATION_FALLBACK_CURSOR_USAGE_HEADER, &trace.cursor_usage_event_id)
                .header(MODERATION_FALLBACK_SOURCE_KEY_HEADER, &trace.source_key_id)
                .header(MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER, &trace.source_provider);
            if let Some(chain) = &trace.request_chain {
                request = request.header(
                    llm_access_core::usage::REQUEST_CHAIN_HEADER,
                    serde_json::to_string(&chain.header_view()).expect("request chain serializes"),
                );
            }
            if input.config.provider_type == "cursor" {
                if let Some(seconds) = input.key.fallback.first_output_timeout_seconds {
                    request = request.header(
                        "x-llm-access-upstream-headers-timeout-ms",
                        seconds.saturating_mul(1000),
                    );
                }
                request = request.header(
                    "x-llm-access-cursor-cache-rate-bps",
                    input.key.cursor_cache_hit_rate_bps,
                );
            }
            request = request
                .header("x-llm-access-reasoning-effort", input.key.reasoning_effort.as_str())
                .header("x-llm-access-reasoning-mode", input.key.reasoning_mode.as_str());
            if !trace.review_id.is_empty() {
                request = request.header(MODERATION_FALLBACK_REVIEW_HEADER, &trace.review_id);
            }
            if protocol_family == ProtocolFamily::Anthropic
                && !input.request_headers.contains_key("anthropic-version")
            {
                request = request.header("anthropic-version", "2023-06-01");
            }
        }
    }
    // An explicit graph deadline bounds this node, including managed pool
    // selection. Existing account-level deadlines remain enforced downstream.
    let node = input.config.node.as_ref();
    let headers_deadline = node
        .and_then(|node| node.policy.headers_timeout_seconds)
        .map(|seconds| tokio::time::Instant::now() + Duration::from_secs(seconds));
    let deadline = [headers_deadline, node.and_then(|node| node.deadline)]
        .into_iter()
        .flatten()
        .min();
    review_route::record_send(&mut input, &target_model);
    let account = fallback_account_label(&input.usage_meta);
    let info = super::upstream_protocol::SendInfo {
        protocol: super::upstream_protocol::Wire::fallback(
            custom.as_ref().map(|service| service.protocol),
            &input.endpoint,
        ),
        account: &account,
        model: Some(&target_model),
        scope: if custom.is_some() { "fallback" } else { "managed_hop" },
    };
    let sending = send_upstream_request(client, request, &mut input.usage_meta, None, info);
    let received = if let Some(deadline) = deadline {
        match tokio::time::timeout_at(deadline, sending).await {
            Ok(result) => {
                result.map_err(|error| (StatusCode::BAD_GATEWAY, error.without_url().to_string()))
            },
            Err(_) => {
                input.usage_meta.protocol_trace.timed_out();
                Err((
                    StatusCode::GATEWAY_TIMEOUT,
                    "Fallback node headers or total deadline exceeded".to_string(),
                ))
            },
        }
    } else {
        sending
            .await
            .map_err(|error| (StatusCode::BAD_GATEWAY, error.without_url().to_string()))
    };
    let response = match received {
        Ok(response) => response,
        Err((status, error)) => {
            let message = format!("moderation fallback transport failed: {error}");
            return fallback_preflight_failure(
                &mut input,
                protocol_family,
                status,
                &message,
                "moderation_fallback_transport",
                &trace,
            )
            .await;
        },
    };
    input.usage_meta.mark_upstream_headers();
    let mut response = response;
    let mut protected_veto = false;
    if let Some(window) = handoff.and_then(|approved| approved.observe_headers(&response)) {
        protected_veto = true;
        merge_routing_diagnostics_json(
            &mut input.usage_meta,
            &json!({"liftgate_quota":window}).to_string(),
        );
    }
    if let Some(link) = &recovery {
        use llm_access_handoff::RECEIPT;
        let receipt = if response.headers().get_all(RECEIPT).iter().count() == 1 {
            response
                .headers()
                .get(RECEIPT)
                .and_then(|v| link.receive(v.as_bytes(), &target_model, wire_protocol))
        } else {
            None
        };
        if let Some(receipt) = receipt {
            // A verified receipt owns the submission, even if an SSE error
            // arrives before its first visible output. Never retry it in place.
            protected_veto = true;
            if let Some(reason) = receipt["failure"].as_str() {
                protected::record_failure(&mut input.usage_meta, reason);
            }
            merge_routing_diagnostics_json(
                &mut input.usage_meta,
                &json!({"liftgate_recovery":receipt}).to_string(),
            );
        } else if response.headers().contains_key(RECEIPT) {
            protected_veto = true;
            protected::record_failure(&mut input.usage_meta, "receipt_invalid");
        }
    }
    response.headers_mut().remove(llm_access_handoff::RECEIPT);
    response.headers_mut().remove(llm_access_handoff::HANDOFF);
    let response = custom_service::transport_response(response, input.config.node.as_ref());
    let response = if let Some(prepared) = custom {
        custom_service::adapt(response, prepared, &target_model).await
    } else {
        response
    };

    let mut status = response.status();
    let mut response_headers = response.headers().clone();
    if response_headers
        .get("x-llm-access-context-incomplete")
        .is_some_and(|value| value == "true")
    {
        merge_routing_diagnostics_json(
            &mut input.usage_meta,
            &json!({"responses_adaptation": {
                "context_incomplete": true,
                "reason": "provider_unreadable_encrypted_context_removed",
                "details_usage_event_id": trace.cursor_usage_event_id,
            }})
            .to_string(),
        );
    }
    let upstream_streaming = is_event_stream(&response_headers);
    if upstream_streaming && !buffer_stream {
        let mut downstream = streaming_response(
            response,
            response_headers,
            ModerationFallbackStreamingInput {
                status,
                protocol_family,
                input,
                upstream_body,
                target_model,
                trace,
            },
        );
        if protected_veto {
            downstream.extensions_mut().insert(protected::NoRetry);
        }
        return downstream;
    }

    let response_body = match read_limited_body(response).await {
        Ok(body) => body,
        Err(message) => {
            return fallback_preflight_failure(
                &mut input,
                protocol_family,
                StatusCode::BAD_GATEWAY,
                &message,
                "moderation_fallback_body",
                &trace,
            )
            .await;
        },
    };
    let response_body = if upstream_streaming && buffer_stream {
        match completed_json_from_sse(&response_body, protocol_family) {
            Ok(body) => {
                response_headers.insert(
                    header::CONTENT_TYPE,
                    "application/json".parse().expect("content type"),
                );
                body
            },
            Err(message) => {
                return fallback_preflight_failure(
                    &mut input,
                    protocol_family,
                    StatusCode::BAD_GATEWAY,
                    &message,
                    "moderation_fallback_body",
                    &trace,
                )
                .await;
            },
        }
    } else {
        response_body
    };
    if status.is_success() && invalid_completed_response(&response_body) {
        status = StatusCode::BAD_GATEWAY;
    }
    let usage = NormalizedFallbackUsage::from_body(protocol_family, &response_body);
    let downstream_body = if status.is_success() {
        response_model::restore_json(&response_body, input.original_model.as_deref()).unwrap_or_else(|| response_body.clone())
    } else {
        response_body.clone()
    };
    input.usage_meta.mark_post_headers_body();
    input.usage_meta.mark_stream_finish();
    if should_capture_request_details(status, input.capture_success_details, false) {
        capture_response_body(&mut input.usage_meta, &String::from_utf8_lossy(&downstream_body));
    }
    merge_fallback_usage_diagnostics(
        &mut input.usage_meta,
        fallback_buffered_usage_details(&response_body),
        false,
    );
    if !status.is_success() {
        if protected_veto {
            response_headers.insert("x-should-retry", header::HeaderValue::from_static("false"));
        }
        capture_error_bytes(&mut input.usage_meta, &response_body);
        // Only the managed Grok adapter issues this per-attempt diagnostic.
        // It is descriptive, never authority to change keys or future routes.
        let grok_balance = (status == StatusCode::PAYMENT_REQUIRED
            && input.config.provider_type == "cursor"
            && input.config.node.as_ref().is_none_or(|node| node.protocol.is_none())
            && protected::is_grok(&target_model))
            .then(|| response_headers.get("x-llm-access-grok-balance")?.to_str().ok())
            .flatten()
            .filter(|state| matches!(*state, "exhausted" | "cached" | "checking" | "snapshot"))
            .map(str::to_owned);
        if let Some(state) = grok_balance.as_deref() {
            let retry_after = response_headers.get(header::RETRY_AFTER)
                .and_then(|raw| raw.to_str().ok()?.parse::<u64>().ok())
                .filter(|&seconds| (1..=86_400).contains(&seconds));
            if response_headers.get("x-should-retry").is_some_and(|value| value == "false") {
                grok_quota::remember(&input.config, state, retry_after);
            }
            merge_routing_diagnostics_json(&mut input.usage_meta, &json!({
                "grok_balance":{"state":state,"sent_to_upstream":state == "exhausted",
                    "managed_service_contacted":true,"retry_after_seconds":retry_after}
            }).to_string());
        }
        if let Some(reason) = handoff.and_then(|_| protected::session_failure(status, &response_body)) {
            response_headers.insert("x-should-retry", header::HeaderValue::from_static("false"));
            protected::record_failure(&mut input.usage_meta, reason);
        }
        let unsupported_capability = status == StatusCode::BAD_REQUEST
            && input
                .config
                .node
                .as_ref()
                .is_none_or(|node| node.protocol.is_none())
            && input.config.provider_type=="cursor"
            && response_headers
                .get(llm_access_managed_protocol::anthropic::error::UNSUPPORTED_CAPABILITY_HEADER)
                .is_some_and(|value| value == "tool");
        input
            .usage_meta
            .capture_error_class(if unsupported_capability {
                "fallback_unsupported_capability"
            } else if grok_balance.as_deref() == Some("exhausted") {
                "grok_balance_exhausted"
            } else if grok_balance.is_some() {
                "grok_balance_skipped"
            } else {
                "moderation_fallback_upstream"
            });
        if unsupported_capability {
            merge_routing_diagnostics_json(&mut input.usage_meta, &json!({
                "fallback_compatibility":{"supported":false,"capability":"tool","provider_generation_dispatched":false}
            }).to_string());
        } else {
            response_headers.remove(
                llm_access_managed_protocol::anthropic::error::UNSUPPORTED_CAPABILITY_HEADER,
            );
        }
    }
    record_fallback_usage(
        &input,
        protocol_family,
        status,
        usage,
        &upstream_body,
        &target_model,
        &trace,
    )
    .await;
    if !status.is_success() {
        let mut response = fallback_error_response(
            protocol_family,
            &input.endpoint,
            status,
            &trace.source_usage_event_id,
        );
        response.extensions_mut().insert(
            llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails {
                message: String::from_utf8_lossy(&response_body).into_owned(),
            },
        );
        for name in [
            "retry-after",
            "x-should-retry",
            llm_access_managed_protocol::anthropic::error::UNSUPPORTED_CAPABILITY_HEADER,
        ] {
            if let Some(value) = response_headers.get(name) {
                response.headers_mut().insert(name, value.clone());
            }
        }
        return response;
    }
    build_downstream_response(status, &response_headers, Body::from(downstream_body))
}

struct ModerationFallbackStreamingInput {
    status: StatusCode,
    protocol_family: ProtocolFamily,
    input: ModerationFallbackInput,
    upstream_body: Bytes,
    target_model: String,
    trace: ModerationFallbackTrace,
}

fn streaming_response(
    response: Response,
    response_headers: HeaderMap,
    streaming: ModerationFallbackStreamingInput,
) -> Response {
    passthrough_streaming_response(
        response,
        response_headers,
        streaming.protocol_family,
        ModerationFallbackStreamGuard::new(
            streaming.input,
            streaming.status,
            streaming.upstream_body,
            streaming.target_model,
            streaming.trace,
        ),
    )
}

fn passthrough_streaming_response(
    response: Response,
    response_headers: HeaderMap,
    protocol_family: ProtocolFamily,
    mut guard: ModerationFallbackStreamGuard,
) -> Response {
    let status = guard.status;
    let mut upstream_stream = fallback_body_stream(response);
    let body = stream! {
        let mut observer = FallbackSseObserver::new(protocol_family);
        while let Some(chunk) = upstream_stream.next().await {
            match chunk {
                Ok(chunk) => {
                    observer.observe_chunk(&chunk);
                    guard.observe_downstream_chunk(&chunk, observer.last_event_type());
                    guard.update_observer(&observer);
                    yield Ok::<Bytes, io::Error>(chunk);
                },
                Err(error) => {
                    let message = format!("moderation fallback stream failed: {error}");
                    observer.finish();
                    guard.update_observer(&observer);
                    guard.mark_internal_failure(
                        &message,
                        "moderation_fallback_stream",
                    );
                    guard.finish(StatusCode::BAD_GATEWAY).await;
                    yield Err(io::Error::other(message));
                    return;
                },
            }
        }
        observer.finish();
        guard.update_observer(&observer);
        guard.usage_meta.mark_post_headers_body();
        if observer.completed_cleanly() {
            guard.mark_completed_cleanly();
        } else if !guard.internal_failure {
            guard.mark_internal_failure(
                "moderation fallback stream closed before a terminal event",
                "moderation_fallback_stream",
            );
        }
        let effective_status = if observer.completed_cleanly() {
            status
        } else {
            StatusCode::BAD_GATEWAY
        };
        guard.finish(effective_status).await;
    };
    build_downstream_response(status, &response_headers, Body::from_stream(body))
}

#[derive(Clone, Default)]
struct FallbackResponseCapture {
    bytes: Vec<u8>,
    truncated: bool,
}

impl FallbackResponseCapture {
    fn push(&mut self, chunk: &[u8]) {
        let remaining = MAX_FALLBACK_RESPONSE_BYTES.saturating_sub(self.bytes.len());
        if chunk.len() > remaining {
            self.truncated = true;
        }
        self.bytes
            .extend_from_slice(&chunk[..chunk.len().min(remaining)]);
    }
}

struct ModerationFallbackStreamGuard {
    public_output: protected::PublicOutput,
    protected: bool,
    control_store: Arc<dyn ControlStore>,
    key: AuthenticatedKey,
    provider_type: ProviderType,
    endpoint: String,
    original_model: Option<String>,
    target_model: String,
    status: StatusCode,
    capture_success_details: bool,
    usage: NormalizedFallbackUsage,
    usage_details: Option<Value>,
    usage_meta: ProviderUsageMetadata,
    upstream_body: Bytes,
    response_capture: FallbackResponseCapture,
    trace: ModerationFallbackTrace,
    internal_failure: bool,
    terminal_observed: bool,
    record_committed: bool,
    _permit: Arc<LimitPermit>,
}

impl ModerationFallbackStreamGuard {
    fn new(
        input: ModerationFallbackInput,
        status: StatusCode,
        upstream_body: Bytes,
        target_model: String,
        trace: ModerationFallbackTrace,
    ) -> Self {
        Self {
            public_output:Default::default(),
            protected: input.config.provider_type == liftgate::PROVIDER,
            control_store: input.control_store,
            key: input.key,
            provider_type: input.provider_type,
            endpoint: input.endpoint,
            original_model: input.original_model,
            target_model,
            status,
            capture_success_details: input.capture_success_details,
            usage: NormalizedFallbackUsage::missing(),
            usage_details: None,
            usage_meta: input.usage_meta,
            upstream_body,
            response_capture: FallbackResponseCapture::default(),
            trace,
            internal_failure: false,
            terminal_observed: false,
            record_committed: false,
            _permit: input.permit,
        }
    }

    fn observe_downstream_chunk(&mut self, chunk: &Bytes, event_type: Option<&str>) {
        self.response_capture.push(chunk);
        self.usage_meta
            .observe_stream_write(chunk.len(), event_type);
    }

    fn update_observer(&mut self, observer: &FallbackSseObserver) {
        self.public_output = observer.public_output;
        self.usage = observer.usage();
        self.usage_details = observer.provider_usage_details();
        if let Some(error) = observer.terminal_error.as_deref() {
            if self.protected && !self.internal_failure {
                if let Some(reason) = protected::session_reason(error) {
                    protected::record_failure(&mut self.usage_meta, reason);
                }
            }
            self.mark_internal_failure(error, "moderation_fallback_upstream_error");
        } else if observer.completed_cleanly() {
            self.mark_completed_cleanly();
        }
    }

    fn mark_internal_failure(&mut self, message: &str, error_class: &str) {
        capture_error_message(&mut self.usage_meta, message);
        self.usage_meta.capture_error_class(error_class);
        self.usage_meta.mark_stream_internal_incomplete();
        self.internal_failure = true;
    }

    fn mark_completed_cleanly(&mut self) {
        self.usage_meta.mark_stream_completed_cleanly();
        self.terminal_observed = true;
    }

    fn finalize_diagnostics(&mut self) {
        if self.protected {
            self.public_output.save(&mut self.usage_meta);
        }
        if should_capture_request_details(self.status, self.capture_success_details, false)
            && !self.response_capture.bytes.is_empty()
        {
            capture_response_body(
                &mut self.usage_meta,
                &String::from_utf8_lossy(&self.response_capture.bytes),
            );
        }
        merge_fallback_usage_diagnostics(
            &mut self.usage_meta,
            self.usage_details.take(),
            self.response_capture.truncated,
        );
    }

    fn usage_event(&self) -> UsageEvent {
        build_fallback_usage_event(ModerationFallbackUsageRecord {
            key: &self.key,
            protected: self.protected,
            provider_type: self.provider_type,
            endpoint: &self.endpoint,
            original_model: self.original_model.as_deref(),
            target_model: &self.target_model,
            status: self.status,
            capture_success_details: self.capture_success_details,
            usage: self.usage,
            meta: &self.usage_meta,
            upstream_body: &self.upstream_body,
            trace: &self.trace,
        })
    }

    async fn finish(mut self, status: StatusCode) {
        self.status = status;
        self.finalize_diagnostics();
        let event = self.usage_event();
        persist_fallback_usage_event(
            self.control_store.as_ref(),
            event,
            &self.key.key_id,
            &self.endpoint,
        )
        .await;
        self.record_committed = true;
    }
}

impl Drop for ModerationFallbackStreamGuard {
    fn drop(&mut self) {
        if self.record_committed {
            return;
        }
        if self.internal_failure {
            self.status = StatusCode::BAD_GATEWAY;
            self.usage_meta.mark_stream_internal_incomplete();
        } else if !self.terminal_observed {
            self.status = StatusCode::from_u16(499).expect("client closed request status");
            capture_error_message(
                &mut self.usage_meta,
                "Client response stream disconnected before fallback completion",
            );
            self.usage_meta
                .capture_error_class("moderation_fallback_client_disconnect");
            self.usage_meta.mark_downstream_disconnect();
        }
        self.finalize_diagnostics();
        let event = self.usage_event();
        let control_store = self.control_store.clone();
        let key_id = self.key.key_id.clone();
        let endpoint = self.endpoint.clone();
        tokio::spawn(async move {
            persist_fallback_usage_event(control_store.as_ref(), event, &key_id, &endpoint).await;
        });
        self.record_committed = true;
    }
}

async fn fallback_preflight_failure(
    input: &mut ModerationFallbackInput,
    protocol_family: ProtocolFamily,
    status: StatusCode,
    message: &str,
    error_class: &str,
    trace: &ModerationFallbackTrace,
) -> Response {
    capture_client_request_body_json(&mut input.usage_meta, &input.client_body);
    capture_error_message(&mut input.usage_meta, message);
    input.usage_meta.capture_error_class(error_class);
    input.usage_meta.mark_stream_finish();
    // A timeout or broken response does not prove that the local CLI never
    // received the request. A second start could replay an accepted turn.
    let ambiguous = input.config.provider_type == liftgate::PROVIDER
        && matches!(error_class, "moderation_fallback_transport" | "moderation_fallback_body");
    if ambiguous {
        protected::record_failure(
            &mut input.usage_meta,
            if status == StatusCode::GATEWAY_TIMEOUT {
                "headers_timeout"
            } else if error_class == "moderation_fallback_transport" {
                "transport_uncertain"
            } else {
                "incomplete_body"
            },
        );
    }
    merge_fallback_diagnostics(
        &mut input.usage_meta,
        &input.review_id,
        input.review_diagnostics.as_deref(),
        &input.config.base_url,
        input.config.model.trim(),
        &input.config.provider_type,
        trace,
    );
    if error_class == "grok_balance_skipped" {
        merge_routing_diagnostics_json(
            &mut input.usage_meta,
            &json!({"moderation_fallback":{"attempted":false}}).to_string(),
        );
    }
    record_fallback_usage(
        input,
        protocol_family,
        status,
        NormalizedFallbackUsage::missing(),
        &Bytes::new(),
        input.config.model.trim(),
        trace,
    )
    .await;
    let mut response = fallback_error_response(
        protocol_family,
        &input.endpoint,
        status,
        &trace.source_usage_event_id,
    );
    if ambiguous {
        response.extensions_mut().insert(protected::NoRetry);
    }
    response
}

fn merge_fallback_diagnostics(
    meta: &mut ProviderUsageMetadata,
    review_id: &str,
    review_diagnostics: Option<&str>,
    upstream_url: &str,
    target_model: &str,
    target_provider: &str,
    trace: &ModerationFallbackTrace,
) {
    if let Some(diagnostics) = review_diagnostics {
        merge_routing_diagnostics_json(meta, diagnostics);
    }
    merge_routing_diagnostics_json(
        meta,
        &json!({
            "special_request_type": if trace.trigger == "moderation" { "moderation_fallback" } else { "kiro_key_fallback" },
            "billing_scope": "source_key_fallback",
            "moderation_fallback": {
                "attempted": true,
                "trigger": trace.trigger,
                "review_id": review_id,
                "target_origin": redact_url_to_origin(upstream_url),
                "target_model": target_model,
                "target_provider": target_provider,
                "trace": trace,
            }
        })
        .to_string(),
    );
}

fn merge_fallback_usage_diagnostics(
    meta: &mut ProviderUsageMetadata,
    provider_usage_body: Option<Value>,
    response_body_truncated: bool,
) {
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut fallback = diagnostics
        .remove("moderation_fallback")
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    if let Some(provider_usage_body) = provider_usage_body {
        if let Some(model) = provider_usage_body
            .get("effective_model")
            .and_then(Value::as_str)
        {
            if let Some(configured) = fallback.get("target_model").cloned() {
                fallback.entry("configured_model").or_insert(configured);
            }
            fallback.insert("target_model".into(), json!(model));
            fallback.insert("effective_model".into(), json!(model));
        }
        if let Some(usage) = provider_usage_body["samples"]
            .as_array()
            .and_then(|samples| samples.last())
            .map(|sample| &sample["usage"])
            .filter(|usage| usage["estimation"].is_object())
        {
            fallback.insert("usage_estimation".into(), usage["estimation"].clone());
        }
        fallback.insert("provider_usage_body".to_string(), provider_usage_body);
    }
    fallback.insert("response_body_truncated".to_string(), Value::Bool(response_body_truncated));
    diagnostics.insert("moderation_fallback".to_string(), Value::Object(fallback));
    meta.routing_diagnostics_json = Some(Value::Object(diagnostics).to_string());
}

fn resolved_protocol_family(provider_type: ProviderType, endpoint: &str) -> ProtocolFamily {
    if provider_type == ProviderType::Opencode || endpoint == "/v1/responses" {
        ProtocolFamily::OpenAi
    } else {
        ProtocolFamily::Anthropic
    }
}

fn rewrite_request_model(
    body: &Bytes,
    target_model: &str,
    kiro_reasoning_mode: Option<KeyReasoningMode>,
) -> Result<Bytes, &'static str> {
    let mut value = serde_json::from_slice::<Value>(body)
        .map_err(|_| "moderation fallback request body is not valid JSON")?;
    if let Some(mode) = kiro_reasoning_mode.filter(|_| {
        ["thinking", "output_config"].iter().all(|&field| {
            value
                .get(field)
                .is_none_or(|value| value.is_null() || value.is_object())
        })
    }) {
        // Read the caller's alias before replacing it with the fallback target.
        let model = value["model"].as_str().unwrap_or_default();
        let thinking = value["thinking"]["type"].as_str();
        let explicit_effort = value["output_config"]["effort"].as_str();
        if let Some(effort) =
            super::kiro_model::selected_kiro_effort(thinking, explicit_effort, model)
        {
            value["output_config"]["effort"] = json!(effort);
            if let Some(thinking) = value["thinking"]
                .as_object_mut()
                .filter(|thinking| thinking.get("type").and_then(Value::as_str) == Some("enabled"))
            {
                thinking.insert("type".into(), json!("adaptive"));
                thinking.remove("budget_tokens");
            }
        } else if mode == KeyReasoningMode::Cap && KeyReasoningMode::Default.should_apply(&value) {
            // The destination applies the Key's ceiling to this default.
            llm_access_kiro::anthropic::DEFAULT_KIRO_REASONING_EFFORT.apply(&mut value, true);
        }
    }
    let Some(object) = value.as_object_mut() else {
        return Err("moderation fallback request body must be a JSON object");
    };
    object.insert("model".to_string(), Value::String(target_model.to_string()));
    serde_json::to_vec(&value)
        .map(Bytes::from)
        .map_err(|_| "moderation fallback request body serialization failed")
}

fn fallback_url(
    base_url: &str,
    endpoint: &str,
    query: Option<&str>,
) -> Result<String, &'static str> {
    let target_path = match endpoint {
        "/v1/responses"
        | "/v1/responses/compact"
        | "/v1/guardian"
        | "/v1/guardian-classifier"
        | "/v1/chat/completions"
        | "/v1/messages" => endpoint,
        "/cc/v1/messages" => "/v1/messages",
        _ => return Err("moderation fallback does not support this endpoint"),
    };
    let mut url =
        url::Url::parse(base_url.trim()).map_err(|_| "moderation fallback base URL is invalid")?;
    url.set_path(target_path);
    url.set_query(query.filter(|value| !value.trim().is_empty()));
    Ok(url.to_string())
}

fn redact_url_to_origin(raw: &str) -> String {
    url::Url::parse(raw)
        .ok()
        .and_then(|url| {
            let host = url.host_str()?;
            let mut origin = format!("{}://{host}", url.scheme());
            if let Some(port) = url.port() {
                origin.push(':');
                origin.push_str(&port.to_string());
            }
            Some(origin)
        })
        .unwrap_or_else(|| "invalid".to_string())
}

fn forwarded_request_headers(headers: &HeaderMap) -> HeaderMap {
    let mut forwarded = HeaderMap::new();
    for (name, value) in headers {
        if should_forward_request_header(name) {
            forwarded.append(name, value.clone());
        }
    }
    forwarded
}

fn should_forward_request_header(name: &HeaderName) -> bool {
    !name.as_str().starts_with("x-lg-")
        && !matches!(
        name.as_str(),
        "authorization"
            | "accept-encoding"
            | "content-type"
            | "cookie"
            | "host"
            | "content-length"
            | "content-encoding"
            | "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "x-api-key"
            | "x-llm-access-cursor-cache-rate-bps"
            | "x-llm-access-reasoning-effort"
            | "x-llm-access-reasoning-mode"
            | "x-llm-access-account-models"
            | MODERATION_FALLBACK_HOP_HEADER
            | MODERATION_FALLBACK_INVOCATION_HEADER
            | MODERATION_FALLBACK_SOURCE_USAGE_HEADER
            | MODERATION_FALLBACK_CURSOR_USAGE_HEADER
            | llm_access_core::usage::REQUEST_CHAIN_HEADER
            | llm_access_core::usage::MODERATION_FALLBACK_TRIGGER_HEADER
            | MODERATION_FALLBACK_REVIEW_HEADER
            | MODERATION_FALLBACK_SOURCE_KEY_HEADER
            | MODERATION_FALLBACK_SOURCE_PROVIDER_HEADER
    )
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("text/event-stream"))
}

fn fallback_body_stream(
    response: Response,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, io::Error>> + Send>> {
    // Raw transport enforces each node's deadlines before protocol conversion.
    Box::pin(
        response
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(io::Error::other)),
    )
}

async fn read_limited_body(response: Response) -> Result<Bytes, String> {
    axum::body::to_bytes(response.into_body(), MAX_FALLBACK_RESPONSE_BYTES)
        .await
        .map_err(|error| format!("fallback body incomplete or too large: {error}"))
}

fn completed_json_from_sse(bytes: &[u8], protocol: ProtocolFamily) -> Result<Bytes, String> {
    let value = match protocol {
        ProtocolFamily::Anthropic => {
            llm_access_managed_protocol::anthropic::accumulate::message_from_sse(bytes)
                .map_err(|error| error.to_string())?
        },
        ProtocolFamily::OpenAi => {
            let mut decoder = SseDecoder::new(MAX_FALLBACK_RESPONSE_BYTES);
            let mut response = None;
            for event in decoder.push(bytes).map_err(|error| error.to_string())? {
                if event.data.trim() == "[DONE]" {
                    continue;
                }
                let value: Value =
                    serde_json::from_str(&event.data).map_err(|error| error.to_string())?;
                match value["type"].as_str() {
                    Some("response.completed") => response = value.get("response").cloned(),
                    Some("response.failed" | "error") => {
                        return Err("Fallback stream failed before completion".into());
                    },
                    _ => {},
                }
            }
            decoder.finish().map_err(|error| error.to_string())?;
            response.ok_or_else(|| "Fallback stream ended before completion".to_string())?
        },
    };
    serde_json::to_vec(&value)
        .map(Bytes::from)
        .map_err(|error| error.to_string())
}

fn build_downstream_response(status: StatusCode, headers: &HeaderMap, body: Body) -> Response {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        if should_forward_response_header(name) {
            builder = builder.header(name, value);
        }
    }
    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn should_forward_response_header(name: &HeaderName) -> bool {
    !name.as_str().starts_with("x-lg-")
        && !matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

fn fallback_error_response(
    protocol_family: ProtocolFamily,
    endpoint: &str,
    status: StatusCode,
    usage_id: &str,
) -> Response {
    let message = fallback_public_error(status, usage_id);
    let mut response = match protocol_family {
        ProtocolFamily::OpenAi => openai_surface_error_response(endpoint, status, &message),
        // `kiro_json_error` intentionally normalizes some statuses to a
        // legacy user-facing phrase (for example, 402 -> "Quota exceeded.").
        // Fallback errors need the stable correlation id in the public body,
        // so build the already-sanitized envelope directly here.
        ProtocolFamily::Anthropic => anthropic_json_error(
            status,
            if status == StatusCode::PAYLOAD_TOO_LARGE {
                "invalid_request_error"
            } else {
                "api_error"
            },
            &message,
        ),
    };
    if let Ok(value) = header::HeaderValue::from_str(usage_id) {
        response.headers_mut().insert("x-llm-usage-id", value);
    }
    response
}

fn fallback_public_error(status: StatusCode, usage_id: &str) -> String {
    format!(
        "{} (usage id: {usage_id})",
        if status == StatusCode::PAYLOAD_TOO_LARGE {
            "Prompt is too long: request exceeds the selected model context window or size limit."
        } else {
            llm_access_managed_protocol::anthropic::error::public_upstream_error_message(status)
        },
    )
}

#[derive(Clone, Copy)]
struct NormalizedFallbackUsage {
    input_uncached_tokens: i64,
    input_cached_tokens: i64,
    output_tokens: i64,
    usage_missing: bool,
}

impl NormalizedFallbackUsage {
    fn missing() -> Self {
        Self {
            input_uncached_tokens: 0,
            input_cached_tokens: 0,
            output_tokens: 0,
            usage_missing: true,
        }
    }

    fn from_body(protocol_family: ProtocolFamily, body: &[u8]) -> Self {
        let mut usage = match protocol_family {
            ProtocolFamily::OpenAi => extract_usage_from_bytes(body)
                .map(Self::from_openai)
                .unwrap_or_else(Self::missing),
            ProtocolFamily::Anthropic => serde_json::from_slice::<Value>(body)
                .ok()
                .map(|value| Self::from_anthropic(parse_usage_from_value(&value)))
                .unwrap_or_else(Self::missing),
        };
        if let Ok(value) = serde_json::from_slice::<Value>(body) {
            usage.usage_missing |=
                fallback_provider_usage_value(&value).is_some_and(has_estimated_accounting);
        }
        usage
    }

    fn from_openai(usage: UsageBreakdown) -> Self {
        Self {
            input_uncached_tokens: clamp_u64_to_i64(usage.input_uncached_tokens),
            input_cached_tokens: clamp_u64_to_i64(usage.input_cached_tokens),
            output_tokens: clamp_u64_to_i64(usage.output_tokens),
            usage_missing: false,
        }
    }

    fn from_anthropic(usage: AnthropicUsageSummary) -> Self {
        Self {
            input_uncached_tokens: usage.input_uncached_tokens.max(0),
            input_cached_tokens: usage.input_cached_tokens.max(0),
            output_tokens: usage.output_tokens.max(0),
            usage_missing: usage.usage_missing,
        }
    }

    // The Claude Code wire adapters must emit a usage shape even when
    // a suspended tool shares a receipt that is not yet in the transcript.
    fn missing_receipt(self, protected: bool) -> bool {
        self.usage_missing
            || (protected
                && self.input_uncached_tokens == 0
                && self.input_cached_tokens == 0
                && self.output_tokens == 0)
    }

    fn billable_tokens(self) -> i64 {
        self.input_uncached_tokens
            .saturating_add(self.input_cached_tokens / 10)
            .saturating_add(self.output_tokens.saturating_mul(5))
    }
}

struct ModerationFallbackUsageRecord<'a> {
    key: &'a AuthenticatedKey,
    protected: bool,
    provider_type: ProviderType,
    endpoint: &'a str,
    original_model: Option<&'a str>,
    target_model: &'a str,
    status: StatusCode,
    capture_success_details: bool,
    usage: NormalizedFallbackUsage,
    meta: &'a ProviderUsageMetadata,
    upstream_body: &'a Bytes,
    trace: &'a ModerationFallbackTrace,
}

async fn record_fallback_usage(
    input: &ModerationFallbackInput,
    protocol_family: ProtocolFamily,
    status: StatusCode,
    usage: NormalizedFallbackUsage,
    upstream_body: &Bytes,
    target_model: &str,
    trace: &ModerationFallbackTrace,
) {
    debug_assert_eq!(
        protocol_family,
        resolved_protocol_family(input.provider_type, &input.endpoint)
    );
    persist_fallback_usage(input.control_store.as_ref(), ModerationFallbackUsageRecord {
        key: &input.key,
        protected: input.config.provider_type == liftgate::PROVIDER,
        provider_type: input.provider_type,
        endpoint: &input.endpoint,
        original_model: input.original_model.as_deref(),
        target_model,
        status,
        capture_success_details: input.capture_success_details,
        usage,
        meta: &input.usage_meta,
        upstream_body,
        trace,
    })
    .await;
}

async fn persist_fallback_usage(
    control_store: &dyn ControlStore,
    record: ModerationFallbackUsageRecord<'_>,
) {
    let key_id = record.key.key_id.as_str();
    let endpoint = record.endpoint;
    let event = build_fallback_usage_event(record);
    persist_fallback_usage_event(control_store, event, key_id, endpoint).await;
}

fn build_fallback_usage_event(record: ModerationFallbackUsageRecord<'_>) -> UsageEvent {
    let capture_request_details =
        should_capture_request_details(record.status, record.capture_success_details, false);
    let client_request_body_json = capture_request_details
        .then(|| captured_body_json(&record.meta.client_request_body_json))
        .flatten();
    let upstream_request_body_json = capture_request_details
        .then(|| captured_body_json(&Some(record.upstream_body.clone())))
        .flatten();
    UsageEvent {
        event_id: record.trace.source_usage_event_id.clone(),
        created_at_ms: now_millis(),
        provider_type: record.provider_type,
        protocol_family: resolved_protocol_family(record.provider_type, record.endpoint),
        key_id: record.key.key_id.clone(),
        key_name: record.key.key_name.clone(),
        account_name: Some(fallback_account_label(record.meta)),
        account_group_id_at_event: None,
        route_strategy_at_event: None,
        request_method: record.meta.request_method.clone(),
        request_url: record.meta.request_url.clone(),
        endpoint: record.endpoint.to_string(),
        model: record.original_model.map(ToString::to_string),
        mapped_model: record
            .meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|value| {
                value
                    .pointer("/moderation_fallback/provider_usage_body/effective_model")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .or_else(|| Some(record.target_model.to_string())),
        status_code: i64::from(record.status.as_u16()),
        request_body_bytes: record.meta.request_body_bytes,
        quota_failover_count: record.meta.quota_failover_count,
        retry: record.meta.retry.clone(),
        routing_diagnostics_json: protected::final_diagnostics(
            record.meta.protocol_diagnostics(),
            record.status,
        ),
        input_uncached_tokens: record.usage.input_uncached_tokens,
        input_cached_tokens: record.usage.input_cached_tokens,
        output_tokens: record.usage.output_tokens,
        billable_tokens: record.usage.billable_tokens(),
        credit_usage: None,
        usage_missing: record.usage.missing_receipt(record.protected),
        credit_usage_missing: record.provider_type == ProviderType::Kiro,
        client_ip: record.meta.client_ip.clone(),
        ip_region: record.meta.ip_region.clone(),
        request_headers_json: record.meta.request_headers_json.clone(),
        upstream_request: record.meta.upstream_request.clone(),
        last_message_content: record.meta.last_message_content.clone(),
        client_request_body_json: client_request_body_json.clone(),
        upstream_request_body_json,
        full_request_json: client_request_body_json,
        error_message: record.meta.error_message.clone(),
        error_class: record.meta.error_class.clone(),
        session_blocked: false,
        response_image_count: None,
        error_body: record.meta.error_body.clone(),
        response_body: capture_request_details
            .then(|| record.meta.response_body.clone())
            .flatten(),
        timing: record.meta.to_timing(),
        stream: record.meta.to_stream_details(),
    }
}

async fn persist_fallback_usage_event(
    control_store: &dyn ControlStore,
    event: UsageEvent,
    key_id: &str,
    endpoint: &str,
) {
    if let Err(error) = control_store.apply_usage_rollup_owned(event).await {
        tracing::warn!(
            key_id,
            endpoint,
            error = %error,
            "failed to record moderation fallback usage"
        );
    }
}

struct FallbackSseObserver {
    public_output: protected::PublicOutput,
    effective_model: Option<String>,
    protocol_family: ProtocolFamily,
    decoder: SseDecoder,
    decoder_disabled: bool,
    last_event_type: Option<String>,
    openai_usage: Option<UsageBreakdown>,
    anthropic_usage: AnthropicUsageSummary,
    provider_usage_samples: Vec<Value>,
    provider_usage_sample_bytes: usize,
    provider_usage_truncated: bool,
    estimated_accounting: bool,
    terminal: bool,
    terminal_error: Option<String>,
}

impl FallbackSseObserver {
    fn new(protocol_family: ProtocolFamily) -> Self {
        Self {
            public_output:Default::default(),
            effective_model: None,
            protocol_family,
            decoder: SseDecoder::new(MAX_FALLBACK_RESPONSE_BYTES),
            decoder_disabled: false,
            last_event_type: None,
            openai_usage: None,
            anthropic_usage: AnthropicUsageSummary::missing(),
            provider_usage_samples: Vec::new(),
            provider_usage_sample_bytes: 0,
            provider_usage_truncated: false,
            estimated_accounting: false,
            terminal: false,
            terminal_error: None,
        }
    }

    fn observe_chunk(&mut self, chunk: &Bytes) {
        if self.decoder_disabled {
            return;
        }
        match self.decoder.push(chunk) {
            Ok(events) => {
                for event in events {
                    self.observe_parsed_event(event.event.as_deref(), &event.data);
                }
            },
            Err(_) => {
                self.decoder_disabled = true;
                self.provider_usage_truncated = true;
            },
        }
    }

    #[cfg(test)]
    fn observe_event(&mut self, event_type: &str, data: &str) {
        self.observe_parsed_event(Some(event_type), data);
    }

    fn finish(&mut self) {
        if self.decoder_disabled {
            return;
        }
        match self.decoder.finish_event() {
            Ok(Some(event)) => self.observe_parsed_event(event.event.as_deref(), &event.data),
            Ok(None) => {},
            Err(_) => {
                self.decoder_disabled = true;
                self.provider_usage_truncated = true;
            },
        }
    }

    fn observe_parsed_event(&mut self, event_type: Option<&str>, data: &str) {
        // A transport sentinel must not erase the last protocol event, including
        // when response.completed and [DONE] arrive in the same network chunk.
        if data.trim() == "[DONE]" {
            self.terminal = true;
            return;
        }
        let event_type = event_type
            .map(str::trim)
            .filter(|event_type| !event_type.is_empty() && *event_type != "message")
            .map(ToString::to_string);
        self.last_event_type = event_type.clone().or_else(|| {
            serde_json::from_str::<Value>(data).ok().and_then(|value| {
                value
                    .get("type")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
            })
        });
        let Ok(value) = serde_json::from_str::<Value>(data) else {
            return;
        };
        if let Some(model) = fallback_effective_model(&value) {
            self.effective_model = Some(model.to_owned());
        }
        let value_type = value.get("type").and_then(Value::as_str);
        self.public_output
            .observe(event_type.as_deref().or(value_type), &value);
        self.terminal |= matches!(
            event_type.as_deref().or(value_type),
            Some("response.completed" | "response.incomplete" | "message_stop")
        );
        if matches!(event_type.as_deref().or(value_type), Some("response.failed" | "error")) {
            self.terminal_error = Some(
                value
                    .pointer("/response/error/message")
                    .or_else(|| value.pointer("/error/message"))
                    .and_then(Value::as_str)
                    .unwrap_or("moderation fallback upstream returned an error event")
                    .to_string(),
            );
        }
        if let Some(usage) = fallback_provider_usage_value(&value) {
            self.estimated_accounting = has_estimated_accounting(usage);
            let sample = json!({
                "event_type": event_type.as_deref().or(value_type),
                "usage": usage,
            });
            if self.provider_usage_samples.last() != Some(&sample) {
                let usage_bytes = serde_json::to_vec(usage).map_or(usize::MAX, |bytes| bytes.len());
                if self.provider_usage_samples.len() == 64
                    || self.provider_usage_sample_bytes.saturating_add(usage_bytes)
                        > MAX_FALLBACK_USAGE_DETAIL_BYTES
                {
                    self.provider_usage_truncated = true;
                } else {
                    self.provider_usage_sample_bytes =
                        self.provider_usage_sample_bytes.saturating_add(usage_bytes);
                    self.provider_usage_samples.push(sample);
                }
            }
        }
        match self.protocol_family {
            ProtocolFamily::OpenAi => {
                if let Some(usage) = extract_usage_from_bytes(data.as_bytes()) {
                    self.openai_usage = Some(usage);
                }
            },
            ProtocolFamily::Anthropic => {
                self.anthropic_usage =
                    merge_usage(self.anthropic_usage, parse_usage_from_value(&value));
            },
        }
    }

    fn last_event_type(&self) -> Option<&str> {
        self.last_event_type.as_deref()
    }

    fn completed_cleanly(&self) -> bool {
        self.terminal && self.terminal_error.is_none()
    }

    fn usage(&self) -> NormalizedFallbackUsage {
        let mut usage = match self.protocol_family {
            ProtocolFamily::OpenAi => self
                .openai_usage
                .map(NormalizedFallbackUsage::from_openai)
                .unwrap_or_else(NormalizedFallbackUsage::missing),
            ProtocolFamily::Anthropic => {
                NormalizedFallbackUsage::from_anthropic(self.anthropic_usage)
            },
        };
        usage.usage_missing |= self.estimated_accounting;
        usage
    }

    fn provider_usage_details(&self) -> Option<Value> {
        (!self.provider_usage_samples.is_empty() || self.effective_model.is_some()).then(|| {
            json!({
                "effective_model": self.effective_model,
                "wire_format": "sse",
                "samples": self.provider_usage_samples,
                "truncated": self.provider_usage_truncated,
            })
        })
    }
}

fn fallback_effective_model(value: &Value) -> Option<&str> {
    value
        .pointer("/response/model")
        .or_else(|| value.pointer("/message/model"))
        .or_else(|| value.get("model"))
        .and_then(Value::as_str)
}

fn fallback_buffered_usage_details(body: &[u8]) -> Option<Value> {
    let value: Value = serde_json::from_slice(body).ok()?;
    let mut details = llm_access_managed_protocol::monitor::provider_usage_details(body)
        .unwrap_or_else(|| json!({}));
    if let Some(model) = fallback_effective_model(&value) {
        details["effective_model"] = json!(model);
    }
    Some(details)
}

fn has_estimated_accounting(usage: &Value) -> bool {
    ["input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"]
        .iter()
        .any(|field| usage["estimation"][field] == true)
}

fn fallback_provider_usage_value(value: &Value) -> Option<&Value> {
    value
        .pointer("/response/usage")
        .or_else(|| value.pointer("/message/usage"))
        .or_else(|| value.get("usage"))
        .or_else(|| {
            (value.get("input_tokens").is_some() || value.get("output_tokens").is_some())
                .then_some(value)
        })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::{body::to_bytes, extract::State, http::HeaderValue, routing::post, Router};
    use llm_access_core::store::AnthropicUpstreamChannelUsageDelta;

    use super::*;

    #[test]
    fn client_cannot_override_cursor_cache_policy_through_fallback_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-llm-access-account-models",
            "[\"untrusted\"]".parse().expect("test fixture"),
        );
        headers
            .append("x-llm-access-cursor-cache-rate-bps", "10000".parse().expect("test fixture"));
        headers.append("x-llm-access-cursor-cache-rate-bps", "0".parse().expect("test fixture"));
        headers.insert("session-id", "preserved".parse().expect("test fixture"));
        headers.append("x-llm-access-reasoning-mode", "force".parse().expect("test fixture"));
        headers.append("x-llm-access-reasoning-mode", "passthrough".parse().expect("test fixture"));
        let forwarded = forwarded_request_headers(&headers);
        assert!(!forwarded.contains_key("x-llm-access-reasoning-mode"));
        assert!(!forwarded.contains_key("x-llm-access-cursor-cache-rate-bps"));
        assert!(!forwarded.contains_key("x-llm-access-account-models"));
        assert_eq!(forwarded["session-id"], "preserved");
    }

    #[test]
    fn quota_selected_model_is_preserved_in_streaming_and_buffered_usage() {
        let value = json!({"type":"response.completed","response":{"model":"claude-sonnet-4-6","usage":{"input_tokens":7,"output_tokens":2}}});
        let raw = serde_json::to_vec(&value).expect("fixture");
        let mut observer = FallbackSseObserver::new(ProtocolFamily::OpenAi);
        observer.observe_event("response.completed", std::str::from_utf8(&raw).expect("fixture"));
        for details in [fallback_buffered_usage_details(&raw), observer.provider_usage_details()] {
            let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
            meta.routing_diagnostics_json = Some(
                json!({"moderation_fallback":{"target_model":"gemini-3.8-flash-tiered"}})
                    .to_string(),
            );
            merge_fallback_usage_diagnostics(&mut meta, details, false);
            let value: Value = serde_json::from_str(
                meta.routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            assert_eq!(value["moderation_fallback"]["configured_model"], "gemini-3.8-flash-tiered");
            assert_eq!(value["moderation_fallback"]["target_model"], "claude-sonnet-4-6");
            assert_eq!(
                value["moderation_fallback"]["provider_usage_body"]["effective_model"],
                "claude-sonnet-4-6"
            );
        }
    }

    #[test]
    fn estimated_cursor_usage_retains_counts_and_provenance_on_source_key() {
        let value = json!({"type":"response.completed","response":{"usage":{
            "input_tokens":1000,"input_tokens_details":{"cached_tokens":750},"output_tokens":37,
            "estimation":{"input_tokens":true,"output_tokens":true,"cache_read_tokens":true,"cache_hit_rate_bps":7500}
        }}});
        let raw = serde_json::to_vec(&value).expect("test fixture");
        let buffered = NormalizedFallbackUsage::from_body(ProtocolFamily::OpenAi, &raw);
        assert_eq!(
            (buffered.input_uncached_tokens, buffered.input_cached_tokens, buffered.output_tokens),
            (250, 750, 37)
        );
        assert!(buffered.usage_missing);
        let mut observer = FallbackSseObserver::new(ProtocolFamily::OpenAi);
        observer
            .observe_chunk(&Bytes::from(format!("event: response.completed\ndata: {}\n\n", value)));
        let streamed = observer.usage();
        assert_eq!(
            (streamed.input_uncached_tokens, streamed.input_cached_tokens, streamed.output_tokens),
            (250, 750, 37)
        );
        assert!(streamed.usage_missing);
    }

    #[derive(Default)]
    pub(super) struct RecordingStore {
        pub(super) events: Mutex<Vec<UsageEvent>>,
    }

    impl llm_access_core::store::native::ControlStore for RecordingStore {
        async fn authenticate_bearer_secret(
            &self,
            _secret: &str,
        ) -> anyhow::Result<Option<AuthenticatedKey>> {
            Ok(None)
        }

        async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
            self.events.lock().expect("events lock").push(event.clone());
            Ok(())
        }


        async fn record_anthropic_upstream_channel_usage(
            &self,
            _channel_name: &str,
            _delta: AnthropicUpstreamChannelUsageDelta,
        ) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone, Default)]
    struct SeenRequest {
        headers: Arc<Mutex<Option<HeaderMap>>>,
        body: Arc<Mutex<Option<Value>>>,
    }

    async fn fallback_messages_handler(
        State(seen): State<SeenRequest>,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        *seen.headers.lock().expect("headers lock") = Some(headers);
        *seen.body.lock().expect("body lock") =
            Some(serde_json::from_slice(&body).expect("request json"));
        let sse = concat!(
            "event: message_start\n",
            r#"data: {"type":"message_start","message":{"usage":{"input_tokens":7}}}"#,
            "\n\n",
            "event: content_block_delta\n",
            r#"data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}"#,
            "\n\n",
            "event: message_delta\n",
            r#"data: {"type":"message_delta","usage":{"output_tokens":5,"server_side_tool_usage_details":{"web_search_calls":1},"cost_in_usd_ticks":42}}"#,
            "\n\n",
            "event: message_stop\n",
            r#"data: {"type":"message_stop"}"#,
            "\n\n"
        );
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header("x-llm-access-context-incomplete", "true")
            .body(Body::from(sse))
            .expect("response")
    }


    pub(super) fn test_key() -> AuthenticatedKey {
        AuthenticatedKey {
            request_max_concurrency: None,
            request_min_start_interval_ms: None,
            key_id: "kiro-key".to_string(),
            key_name: "Kiro key".to_string(),
            provider_type: "kiro".to_string(),
            protocol_family: "anthropic".to_string(),
            status: "active".to_string(),
            quota_billable_limit: 10_000,
            billable_tokens_used: 0,
            moderation_fallback_enabled: true,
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
        }
    }

    #[test]
    fn fallback_request_details_follow_resolved_policy() {
        assert!(!should_capture_request_details(StatusCode::OK, false, false));
        assert!(should_capture_request_details(StatusCode::BAD_GATEWAY, false, false,));
        assert!(should_capture_request_details(StatusCode::OK, true, false));
    }

    #[test]
    fn rewrite_preserves_request_and_changes_only_model() {
        let body =
            Bytes::from_static(br#"{"model":"old","stream":true,"tools":[{"name":"web_search"}]}"#);
        let rewritten = rewrite_request_model(&body, "grok-4.7", None).expect("rewrite");
        let value: Value = serde_json::from_slice(&rewritten).expect("json");
        assert_eq!(value["model"], "grok-4.7");
        assert_eq!(value["stream"], true);
        assert_eq!(value["tools"][0]["name"], "web_search");
    }

    #[test]
    fn kiro_fallback_preserves_the_alias_effort_when_replacing_the_model() {
        let body = Bytes::from_static(
            br#"{
            "model":"claude-opus-5-5-max",
            "thinking":{"type":"enabled","budget_tokens":8192,"display":"omitted"}
        }"#,
        );
        let rewritten =
            rewrite_request_model(&body, "grok-4.7", Some(KeyReasoningMode::Default))
                .expect("rewrite");
        let value: Value = serde_json::from_slice(&rewritten).expect("json");
        assert_eq!(value["model"], "grok-4.7");
        assert_eq!(value["thinking"], json!({"type":"adaptive","display":"omitted"}));
        assert_eq!(value["output_config"]["effort"], "max");
    }

    #[test]
    fn observer_tracks_anthropic_usage_and_terminal_event() {
        let mut observer = FallbackSseObserver::new(ProtocolFamily::Anthropic);
        observer.observe_chunk(&Bytes::from_static(
            b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":7}}}\n\n",
        ));
        observer.observe_chunk(&Bytes::from_static(
            b"event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ));
        observer.finish();
        let usage = observer.usage();
        assert!(observer.completed_cleanly());
        assert_eq!(usage.input_uncached_tokens, 7);
        assert_eq!(usage.output_tokens, 5);
        assert!(!usage.usage_missing);
        assert!(!usage.missing_receipt(true));

        let buffered = NormalizedFallbackUsage::from_body(
            ProtocolFamily::Anthropic,
            br#"{"usage":{"input_tokens":0,"output_tokens":0}}"#,
        );
        let mut suspended = FallbackSseObserver::new(ProtocolFamily::Anthropic);
        suspended.observe_chunk(&Bytes::from_static(
            b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":0}}}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":0}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        ));
        suspended.finish();
        for empty in [buffered, suspended.usage()] {
            assert!(empty.missing_receipt(true));
            assert!(!empty.missing_receipt(false));
            assert_eq!(empty.billable_tokens(), 0);
        }
    }

    #[test]
    fn observer_tracks_openai_usage_and_done() {
        let stream = b"data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":9,\"output_tokens\":4}}}\n\ndata: [DONE]\n\n";
        for split in 0..=stream.len() {
            let mut observer = FallbackSseObserver::new(ProtocolFamily::OpenAi);
            observer.observe_chunk(&Bytes::copy_from_slice(&stream[..split]));
            observer.observe_chunk(&Bytes::copy_from_slice(&stream[split..]));
            observer.finish();
            let usage = observer.usage();
            assert!(observer.completed_cleanly());
            assert_eq!(observer.last_event_type(), Some("response.completed"));
            assert_eq!(usage.input_uncached_tokens, 9);
            assert_eq!(usage.output_tokens, 4);
        }
    }

    async fn assert_dropped_fallback_status(
        terminal_observed: bool,
        internal_failure: bool,
        upstream_error: bool,
    ) {
        let store = Arc::new(RecordingStore::default());
        let limiter = Arc::new(super::super::RequestLimiter::default());
        let permit = limiter
            .try_acquire("fallback-drop-test".to_string(), None, None)
            .expect("permit");
        let input = ModerationFallbackInput {
            liftgate: None,
            key: test_key(),
            provider_type: ProviderType::Kiro,
            endpoint: "/v1/messages".into(),
            query: None,
            original_model: Some("claude-sonnet-4-6".into()),
            request_headers: HeaderMap::new(),
            client_body: Bytes::from_static(br#"{"model":"claude-sonnet-4-6"}"#),
            body: Bytes::from_static(br#"{"model":"grok-4.7"}"#),
            config: ModerationFallbackConfig {
                content_denied: false,
                stopped: None,
                progress: None,
                graph: None,
                node: None,
                base_url: "http://127.0.0.1:19090".into(),
                api_key: "test".into(),
                model: "grok-4.7".into(),
                provider_type: "cursor".into(),
                additional_targets: Vec::new(),
            },
            capture_success_details: false,
            permit: Arc::new(permit),
            usage_meta: ProviderUsageMetadata::synthetic_request("POST", "/v1/messages"),
            control_store: store.clone(),
            review_id: "review-drop".into(),
            review_diagnostics: None,
        };
        let trace = new_moderation_fallback_trace(&input);
        let expected_event_id = trace.source_usage_event_id.clone();
        let mut guard = ModerationFallbackStreamGuard::new(
            input,
            StatusCode::OK,
            Bytes::from_static(br#"{"model":"grok-4.7"}"#),
            "grok-4.7".into(),
            trace,
        );

        if terminal_observed {
            let mut observer = FallbackSseObserver::new(ProtocolFamily::Anthropic);
            observer.observe_chunk(&Bytes::from_static(
                b"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ));
            guard.update_observer(&observer);
        }
        if internal_failure {
            guard.mark_internal_failure("upstream body failed", "moderation_fallback_stream");
        }
        if upstream_error {
            let mut observer = FallbackSseObserver::new(ProtocolFamily::OpenAi);
            observer.observe_event(
                "response.failed",
                r#"{"type":"response.failed","response":{"error":{"message":"provider failure"}}}"#,
            );
            observer.observe_event("", "[DONE]");
            guard.update_observer(&observer);
        }
        drop(guard);
        for _ in 0..10 {
            if !store.events.lock().expect("events lock").is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }

        let events = store.events.lock().expect("events lock");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id, expected_event_id);
        let failed = internal_failure || upstream_error;
        let expected_status = if failed {
            502
        } else if terminal_observed {
            200
        } else {
            499
        };
        assert_eq!(events[0].status_code, expected_status);
        assert_eq!(events[0].stream.stream_completed_cleanly, Some(terminal_observed && !failed));
        assert_eq!(events[0].stream.downstream_disconnect, Some(!terminal_observed && !failed));
        if expected_status != 200 {
            assert!(events[0].error_message.is_some());
        }
    }

    #[tokio::test]
    async fn dropped_fallback_stream_records_499_not_success() {
        assert_dropped_fallback_status(false, false, false).await;
    }

    #[tokio::test]
    async fn dropped_fallback_after_terminal_event_preserves_success() {
        assert_dropped_fallback_status(true, false, false).await;
    }

    #[tokio::test]
    async fn dropped_fallback_with_internal_failure_records_502() {
        assert_dropped_fallback_status(false, true, false).await;
    }

    #[tokio::test]
    async fn dropped_fallback_after_upstream_error_and_done_records_502() {
        assert_dropped_fallback_status(false, false, true).await;
    }

    #[test]
    fn url_keeps_protocol_path_and_query() {
        assert_eq!(
            fallback_url("http://127.0.0.1:19090", "/v1/messages", Some("beta=1")).expect("url"),
            "http://127.0.0.1:19090/v1/messages?beta=1"
        );
        assert_eq!(
            fallback_url("http://127.0.0.1:19090", "/cc/v1/messages", None).expect("url"),
            "http://127.0.0.1:19090/v1/messages"
        );
        assert!(fallback_url("http://127.0.0.1:19090", "/v1/models", None).is_err());
    }

    #[tokio::test]
    async fn dispatch_preserves_messages_stream_and_records_usage() {
        let seen = SeenRequest::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fallback server");
        let base_url = format!("http://{}", listener.local_addr().expect("local addr"));
        let app = Router::new()
            .route("/v1/messages", post(fallback_messages_handler))
            .with_state(seen.clone());
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve fallback test");
        });

        let store = Arc::new(RecordingStore::default());
        let limiter = Arc::new(super::super::RequestLimiter::default());
        let permit = limiter
            .try_acquire("fallback-test".to_string(), None, None)
            .expect("permit");
        let original_body = Bytes::from_static(
            br#"{"model":"claude-sonnet-4-6","stream":true,"messages":[{"role":"user","content":"hello"}],"tools":[{"name":"web_search","description":"search","input_schema":{"type":"object"}}]}"#,
        );
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer caller-secret"));
        headers.insert(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/custom"));
        headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
        let runtime_config = AdminRuntimeConfig {
            moderation_fallback_base_url: base_url,
            moderation_fallback_api_key: "cursor-secret".to_string(),
            moderation_fallback_api_key_configured: true,
            moderation_fallback_model: "grok-4.7".to_string(),
            ..Default::default()
        };
        let usage_meta = ProviderUsageMetadata::synthetic_request("POST", "/v1/messages")
            .with_request_body(&original_body, 1);

        let response = dispatch_moderation_fallback(ModerationFallbackInput {
            liftgate: None,
            key: test_key(),
            provider_type: ProviderType::Kiro,
            endpoint: "/v1/messages".to_string(),
            query: None,
            original_model: Some("claude-sonnet-4-6".to_string()),
            request_headers: headers,
            client_body: original_body.clone(),
            body: original_body.clone(),
            config: ModerationFallbackConfig::from(&runtime_config),
            capture_success_details: true,
            permit: Arc::new(permit),
            usage_meta,
            control_store: store.clone(),
            review_id: "review-1".to_string(),
            review_diagnostics: Some(
                r#"{"content_review":{"review_action":"block"}}"#.to_string(),
            ),
        })
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-llm-access-context-incomplete"], "true");
        let response_body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("stream body");
        assert!(String::from_utf8_lossy(&response_body).contains("message_stop"));

        let sent_headers = seen
            .headers
            .lock()
            .expect("headers lock")
            .clone()
            .expect("captured headers");
        assert_eq!(
            sent_headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok()),
            Some("Bearer cursor-secret")
        );
        assert_eq!(
            sent_headers
                .get(MODERATION_FALLBACK_HOP_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("1")
        );
        let source_usage_event_id = sent_headers
            .get(MODERATION_FALLBACK_SOURCE_USAGE_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("source usage id");
        let cursor_usage_event_id = sent_headers
            .get(MODERATION_FALLBACK_CURSOR_USAGE_HEADER)
            .and_then(|value| value.to_str().ok())
            .expect("cursor usage id");
        assert_ne!(source_usage_event_id, cursor_usage_event_id);
        assert!(sent_headers.contains_key(MODERATION_FALLBACK_INVOCATION_HEADER));
        assert_eq!(
            sent_headers
                .get(MODERATION_FALLBACK_REVIEW_HEADER)
                .and_then(|value| value.to_str().ok()),
            Some("review-1")
        );
        assert!(!sent_headers.contains_key(header::ACCEPT_ENCODING));
        assert_eq!(
            sent_headers
                .get_all(header::CONTENT_TYPE)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .collect::<Vec<_>>(),
            vec!["application/json"]
        );
        let sent_body = seen
            .body
            .lock()
            .expect("body lock")
            .clone()
            .expect("captured body");
        assert_eq!(sent_body["model"], "grok-4.7");
        assert_eq!(sent_body["tools"][0]["name"], "web_search");

        let events = store.events.lock().expect("events lock");
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.provider_type, ProviderType::Kiro);
        assert_eq!(event.protocol_family, ProtocolFamily::Anthropic);
        assert_eq!(event.model.as_deref(), Some("claude-sonnet-4-6"));
        assert_eq!(event.mapped_model.as_deref(), Some("grok-4.7"));
        assert_eq!(event.event_id, source_usage_event_id);
        assert_eq!(event.input_uncached_tokens, 7);
        assert_eq!(event.output_tokens, 5);
        assert!(!event.usage_missing);
        assert_eq!(
            event.client_request_body_json.as_deref(),
            Some(String::from_utf8_lossy(&original_body).as_ref())
        );
        assert!(event
            .upstream_request_body_json
            .as_deref()
            .is_some_and(|body| body.contains(r#""model":"grok-4.7""#)));
        assert!(event
            .routing_diagnostics_json
            .as_deref()
            .is_some_and(|diagnostics| diagnostics.contains("moderation_fallback")));
        let diagnostics: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("fallback diagnostics"),
        )
        .expect("diagnostics json");
        assert_eq!(diagnostics["special_request_type"], "moderation_fallback");
        assert_eq!(diagnostics["responses_adaptation"]["context_incomplete"], true);
        assert_eq!(
            diagnostics["responses_adaptation"]["details_usage_event_id"],
            cursor_usage_event_id
        );
        assert_eq!(
            diagnostics["moderation_fallback"]["trace"]["cursor_usage_event_id"],
            cursor_usage_event_id
        );
        assert_eq!(
            diagnostics["moderation_fallback"]["provider_usage_body"]["samples"][1]["usage"]
                ["server_side_tool_usage_details"]["web_search_calls"],
            1
        );
        assert_eq!(
            diagnostics["moderation_fallback"]["provider_usage_body"]["samples"][1]["usage"]
                ["cost_in_usd_ticks"],
            42
        );
        assert!(event
            .response_body
            .as_deref()
            .is_some_and(|body| body.contains("message_stop")));
        assert_eq!(event.stream.stream_completed_cleanly, Some(true));
        assert_eq!(event.stream.downstream_disconnect, Some(false));
        let upstream_headers = event
            .upstream_request
            .headers_json
            .as_deref()
            .expect("captured upstream headers");
        assert!(!upstream_headers.contains("cursor-secret"));
        assert!(!upstream_headers.contains("caller-secret"));
    }
}
