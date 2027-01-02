//! Shared owner for native-provider failures, model fallback and request-log
//! identity.
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    io,
    sync::{atomic::AtomicBool, Arc},
    time::{Duration, Instant},
};

use axum::{
    body::{to_bytes, Body, Bytes},
    http::{Request, StatusCode},
    response::Response,
};
use futures_util::StreamExt;
use llm_access_core::{
    provider::ProviderType,
    store::{AdminRuntimeConfig, AuthenticatedKey, ControlStore},
    usage::{UsageEvent, UsageRequestChain},
};
use parking_lot::Mutex;
use serde_json::{json, Value};

use super::{
    errors::summarize_error_bytes,
    kiro_policy::{KiroTurnRefused, KIRO_TURN_REFUSED},
    kiro_timeout::{
        append_kiro_timeout, KiroTimeoutDiagnostic, KIRO_FIRST_OUTPUT_TIMEOUT_MESSAGE,
        KIRO_FIRST_OUTPUT_TIMEOUT_REASON, KIRO_NATIVE_FIRST_OUTPUT_BUDGET,
    },
    ProviderDispatchDeps,
};

mod affinity;
pub(super) use affinity::Hint;
mod graph_plan;
mod sol;
use graph_plan::Segment;
pub(super) mod kiro;
mod tool_prelude;
mod usage;

#[derive(Clone)]
pub(crate) struct AutomaticRequest {
    pub(super) liftgate: super::liftgate::Turn,
    pub(super) protocol_trace: super::upstream_protocol::Trace,
    pub(super) sol: Option<Arc<super::review_pool::SolPool>>,
    pub chain: UsageRequestChain,
    pub trigger: &'static str,
    pub diagnostics: Value,
    pub pool: Arc<PrimaryPool>,
    pub planned_ids: Arc<Mutex<Vec<String>>>,
    pub progress: Arc<Mutex<usize>>,
    pub stopped: Arc<AtomicBool>,
    pub next_layer_available: bool,
    pub kiro_level_retries: Arc<super::kiro_dispatch::KiroLevelRetries>,
    pub kiro_session: Arc<Mutex<Option<KiroRequestSession>>>,
    pub kiro_permit: Arc<Mutex<Option<Arc<super::LimitPermit>>>>,
    pub kiro_thinking_guard: Arc<Mutex<Option<super::KiroThinkingGuardDiagnostics>>>,
    pub kiro_refusals: Arc<Mutex<HashSet<String>>>,
}

#[derive(Clone)]
pub(crate) struct KiroRequestSession {
    pub identity: llm_access_kiro::anthropic::converter::ResolvedConversationId,
    pub diagnostics: Value,
}

impl AutomaticRequest {
    /// Allocate a distinct observation when a native pool changes upstreams.
    pub fn advance_primary(&mut self) {
        let previous = self.planned_ids.lock()[self.chain.attempt].clone();
        self.chain.attempt += 1;
        let id = format!("llm-usage-{}-primary-{}", self.chain.chain_id, self.chain.attempt);
        let mut ids = self.planned_ids.lock();
        if ids.get(self.chain.attempt) != Some(&id) {
            ids.insert(self.chain.attempt, id);
        }
        self.chain.attempt_usage_event_ids = ids.clone();
        self.chain.previous_usage_event_id = Some(previous);
        *self.progress.lock() = self.chain.attempt;
    }

    pub fn acquire_kiro_permit(
        &self,
        limiter: &Arc<super::RequestLimiter>,
        key: &AuthenticatedKey,
        concurrency: Option<u64>,
        interval: Option<u64>,
    ) -> Result<Arc<super::LimitPermit>, super::LimitRejection> {
        let mut permit = self.kiro_permit.lock();
        if let Some(held) = permit.as_ref() {
            return Ok(held.clone());
        }
        let acquired =
            Arc::new(super::limiter::try_acquire_key_permit(limiter, key, concurrency, interval)?);
        *permit = Some(acquired.clone());
        Ok(acquired)
    }

    pub fn admit_kiro(&self, permit: Arc<super::LimitPermit>) {
        *self.kiro_permit.lock() = Some(permit);
        self.stopped
            .store(false, std::sync::atomic::Ordering::Release);
    }

    pub fn reserve_primary_successor(&self) {
        let index = self.chain.attempt + 1;
        let id = format!("llm-usage-{}-primary-{index}", self.chain.chain_id);
        let mut plan = self.planned_ids.lock();
        let reserved = plan.get(index) == Some(&id);
        if self.pool.has_remaining() {
            if !reserved {
                plan.insert(index, id);
            }
        } else if reserved {
            plan.remove(index);
        }
    }
}

#[derive(Default)]
pub(crate) struct PrimaryPool {
    pub candidates: Mutex<HashSet<String>>,
    pub visited: Mutex<HashSet<String>>,
}

impl PrimaryPool {
    fn has_remaining(&self) -> bool {
        let candidates = self.candidates.lock();
        let visited = self.visited.lock();
        candidates.iter().any(|name| !visited.contains(name))
    }
}

pub(crate) fn configured(config: &AdminRuntimeConfig, key: &AuthenticatedKey) -> bool {
    if let Some(graph) = &key.fallback.graph {
        if graph.start_from_graph {
            return true;
        }
        return graph
            .stages
            .iter()
            .flat_map(|stage| &stage.nodes)
            .any(|node| node.enabled);
    }

    key.fallback.targets.iter().any(|target| {
        (target.provider_type == "cursor" && !config.moderation_fallback_api_key.is_empty())
            || config
                .moderation_fallback_additional_targets
                .iter()
                .any(|endpoint| {
                    endpoint.provider_type == target.provider_type && !endpoint.api_key.is_empty()
                })
    })
}

pub async fn dispatch_kiro_proxy(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
    if !super::instructions::supports(&request) {
        return native_dispatch(key, request, deps).await;
    }
    dispatch_proxy(key, request, deps).await
}

fn endpoint(path: &str) -> String {
    super::kiro_protocol::normalized_kiro_messages_path(path)
        .unwrap_or(path)
        .to_owned()
}

fn request_error(status: StatusCode, message: &str) -> Response {
    super::errors::anthropic_json_error(
            status,
            if status.is_client_error() { "invalid_request_error" } else { "api_error" },
            if status == StatusCode::PAYLOAD_TOO_LARGE {
                "Prompt is too long: request exceeds the gateway size limit. Reduce the \
                 conversation to fit the context window."
            } else {
                message
            },
    )
}

// A Kiro graph can re-enter the native executor after admission. Box just
// this recursive edge, keeping the per-account request loop statically typed.
async fn native_dispatch(
    key: AuthenticatedKey,
    request: Request<Body>,
    deps: ProviderDispatchDeps,
) -> Response {
    Box::pin(super::kiro_dispatch::dispatch_kiro_proxy(key, request, deps)).await
}

async fn dispatch_proxy(
    key: AuthenticatedKey,
    request: Request<Body>,
    mut deps: ProviderDispatchDeps,
) -> Response {
    let config = match deps.admin_config_store.get_admin_runtime_config().await {
        Ok(config) => config,
        Err(_) => {
            return request_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Runtime configuration is unavailable",
            );
        },
    };
    let model_fallback_configured = configured(&config, &key) || key.fallback.enabled;
    let sol_enabled = sol::enabled(&config, &key, &request);
    if request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length > config.max_request_body_bytes)
    {
        return request_error(StatusCode::PAYLOAD_TOO_LARGE, "request body is too large");
    }
    if model_fallback_configured || sol_enabled {
        if let Err(message) = key.fallback.clone().normalize() {
            return super::kiro_error::kiro_json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                message,
            );
        }
    }
    if key
            .fallback
            .graph
            .as_ref()
            .is_some_and(|graph| graph.start_from_graph)
        && request.extensions().get::<kiro::GraphAdmitted>().is_none()
    {
        let mut request = request;
        request.extensions_mut().insert(kiro::GraphEntry);
        return native_dispatch(key, request, deps).await;
    }
    let explicit = key
        .fallback
        .graph
        .as_ref()
        .is_some_and(|graph| graph.start_from_graph);
    let mut segments = if model_fallback_configured {
        match graph_plan::plan(&key) {
            Ok(plan) => plan,
            Err(message) => return request_error(StatusCode::BAD_REQUEST, message),
        }
    } else {
        VecDeque::from([Segment::Native(None)])
    };
    let Some(mut segment) = segments.pop_front() else {
        return request_error(StatusCode::SERVICE_UNAVAILABLE, "No enabled route in graph");
    };
    let (mut parts, body) = request.into_parts();
    let body =
        match to_bytes(body, usize::try_from(config.max_request_body_bytes).unwrap_or(usize::MAX))
            .await
        {
            Ok(body) => body,
            Err(_) => {
                return request_error(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request body is too large",
                );
            },
        };
    if !explicit {
        // Inspect routing fields without allocating the entire conversation.
        #[derive(Default, serde::Deserialize)]
        struct RoutingFields {
            model: Option<String>,
            #[serde(default)]
            stream: bool,
        }
        let routing = serde_json::from_slice::<RoutingFields>(&body).unwrap_or_default();
        let model = routing.model.as_deref().unwrap_or_default();
        if key.fallback.graph.as_ref().is_some_and(|graph| {
            !graph
                .stages
                .iter()
                .flat_map(|stage| &stage.nodes)
                .any(|node| node.matching_model(model).is_some())
        }) {
            // Model eligibility controls the external chain, not retries in
            // the native account pool.
            segments.clear();
        }
        // Buffered native responses already rotate accounts inside dispatch.
        // Only install the stream retry owner where that extra boundary exists.
        if !sol_enabled && segments.is_empty() && !routing.stream && super::liftgate::ledger().is_none() {
            return native_dispatch(key, Request::from_parts(parts, Body::from(body)), deps).await;
        }
    }
    if sol_enabled {
        segments.push_back(Segment::Sol);
    }
    let id = uuid::Uuid::new_v4().to_string();
    let capacity = key.fallback.graph.as_ref().map_or_else(
        || key.fallback.targets.len().clamp(1, 8),
        |graph| graph.attempt_capacity(),
    ) + super::liftgate::extra_attempts() + usize::from(sol_enabled);
    let mut ids: Vec<_> = (0..=capacity)
        .map(|index| format!("llm-usage-{id}-{index}"))
        .collect();
    if let Some(root) = super::request_usage::current_id() {
        ids[0] = root;
    }
    let chain = UsageRequestChain {
        chain_id: id,
        request_usage_event_id: ids[0].clone(),
        attempt_usage_event_ids: ids,
        attempt: 0,
        attempt_offset: 0,
        previous_usage_event_id: None,
    };
    let planned_ids = Arc::new(Mutex::new(chain.attempt_usage_event_ids.clone()));
    let progress = Arc::new(Mutex::new(0));
    let endpoint = endpoint(parts.uri.path());
    let (model, observed_tools, affinity) = {
        let value = serde_json::from_slice::<Value>(&body).ok();
        let mut priority = parts.extensions.remove::<super::liftgate::Continuation>();
        if priority.is_none()
            && model_fallback_configured
            && endpoint.ends_with("/messages")
            && (explicit || segments.iter().any(|s| matches!(s, Segment::External(_))))
        {
            if let Some(wire) = value.as_ref() {
                priority = super::liftgate::Continuation::claim(
                    &key.key_id,
                    &parts.headers,
                    wire,
                    &config.fallback_model_mappings,
                )
                .await;
            }
        }
        priority = priority.filter(|c| {
            c.eligible()
                && super::moderation_fallback::ModerationFallbackConfig::for_key(
                    &config,
                    &key,
                    value
                        .as_ref()
                        .and_then(|v| v["model"].as_str())
                        .unwrap_or_default(),
                )
                .includes_grok()
        });
        let model = value
            .as_ref()
            .and_then(|v| v["model"].as_str())
            .map(str::to_owned);
        let scope_headers = super::request_usage::handoff_headers(&parts.headers);
        let ledger = super::liftgate::ledger()
            .unwrap_or_else(|| deps.kiro_session_affinity.tool_ledger.clone());
        let track = (model_fallback_configured || sol_enabled)
            && endpoint.ends_with("/messages")
            && key.fallback.review_pool.is_none()
            && config.kiro_review_key_id.as_deref().map(str::trim) != Some(key.key_id.as_str())
            && !super::moderation_fallback::is_moderation_fallback_hop(&parts.headers);
        let mut affinity = parts.extensions.remove::<Hint>();
        if affinity.is_none() && track {
            if let Some(wire) = value.as_ref() {
                affinity = Some(
                    Hint::lookup(
                        &deps.kiro_session_affinity,
                        &ledger,
                        &key.key_id,
                        &scope_headers,
                        wire,
                        &chain.request_usage_event_id,
                        priority.as_ref(),
                    )
                    .await,
                );
            }
        }
        let mut ordered = segments;
        ordered.push_front(segment);
        let promoted = if let Some(link) = priority.as_ref() {
            ordered.push_front(Segment::Continuation(link.clone()));
            true
        } else {
            affinity.as_mut().is_some_and(|hint| {
                hint.prioritize(&config, &key, model.as_deref().unwrap_or_default(), &mut ordered)
            })
        };
        if promoted && parts.extensions.get::<kiro::GraphAdmitted>().is_none() {
            // Re-enter only through ordinary admission. These extensions
            // originate here, never in headers or caller-provided JSON.
            if let Some(link) = priority {
                parts.extensions.insert(link);
            }
            if let Some(hint) = affinity {
                parts.extensions.insert(hint);
            }
            parts.extensions.insert(kiro::GraphEntry);
            return native_dispatch(key, Request::from_parts(parts, Body::from(body)), deps).await;
        }
        segment = ordered.pop_front().expect("a resolved primary");
        segments = ordered;
        let observed = if let Some(wire) = value
            .as_ref()
            .filter(|_| track || super::liftgate::ledger().is_some())
        {
            Some((ledger.issuer(&key.key_id, &scope_headers, wire).await, Default::default()))
        } else {
            None
        };
        (model, observed, affinity)
    };
    let journal = Arc::new(ChainStore {
        affinity,
        liftgate: parts.extensions.get::<kiro::GraphAdmitted>().map(|entry| entry.liftgate.clone()).unwrap_or_default(),
        observed_tools: Mutex::new(observed_tools),
        protocol_trace: Default::default(),
        inner: deps.control_store.clone(),
        original: body.clone(),
        key_id: key.key_id.clone(),
        root: chain.clone(),
        observed: Mutex::new(HashMap::new()),
        planned_ids: planned_ids.clone(),
        observed_notify: tokio::sync::Notify::new(),
        relay_failure: Mutex::new(HashMap::new()),
        summary_windows: Mutex::default(),
        progress: progress.clone(),
        events: Mutex::new(BTreeMap::new()),
        outcome: Mutex::new(usage::Outcome::default()),
        started: Instant::now(),
        base: UsageEvent {
            event_id: chain.request_usage_event_id.clone(),
            created_at_ms: chrono::Utc::now().timestamp_millis(),
            provider_type: ProviderType::Kiro,
            key_id: key.key_id.clone(),
            key_name: key.key_name.clone(),
            request_method: parts.method.to_string(),
            request_url: parts.uri.to_string(),
            protocol_family: llm_access_core::provider::ProtocolFamily::Anthropic,
            endpoint,
            request_body_bytes: Some(body.len().min(i64::MAX as usize) as i64),
            request_headers_json: llm_access_core::headers::serialize_headers_json(&parts.headers),
            model,
            ..Default::default()
        },
    });
    let completion = usage::Completion::new(journal.clone());
    deps.control_store = journal.clone();
    let mut automatic = AutomaticRequest {
        sol: None,
        liftgate: journal.liftgate.clone(),
        protocol_trace: journal.protocol_trace.clone(),
        chain,
        trigger: "kiro_primary_error",
        diagnostics: json!({}),
        pool: Arc::default(),
        planned_ids,
        progress,
        // Kiro admission must finish before an infrastructure failure can route
        // to another provider. Local validation/review failures remain terminal.
        stopped: Arc::new(AtomicBool::new(
            parts.extensions.get::<kiro::GraphAdmitted>().is_none(),
        )),
        next_layer_available: !segments.is_empty(),
        kiro_level_retries: Arc::default(),
        kiro_session: Arc::default(),
        kiro_thinking_guard: Arc::default(),
        kiro_refusals: Arc::default(),
        kiro_permit: Arc::new(Mutex::new(
            parts
                .extensions
                .get::<kiro::GraphAdmitted>()
                .map(|admitted| admitted.permit.clone()),
        )),
    };
    if let Some(admitted) = parts.extensions.get::<kiro::GraphAdmitted>() {
        automatic.diagnostics = admitted.diagnostics.clone();
        *automatic.kiro_session.lock() = Some(admitted.session.clone());
    }
    if explicit {
        automatic.trigger = "graph_entry";
    }
    let response = dispatch_segment(&segment, &key, &parts, &body, &deps, &mut automatic).await;
    let pending = PendingFallback {
        key,
        parts,
        body,
        deps,
        journal,
        automatic,
        config,
        segment,
        segments,
    };
    completion.respond(resolve_initial_response(response, pending).await)
}

async fn resolve_initial_response(response: Response, pending: PendingFallback) -> Response {
    if pending
        .automatic
        .stopped
        .load(std::sync::atomic::Ordering::Acquire)
        || (!pending.segment.is_native() && pending.segments.is_empty())
    {
        return response;
    }
    if response.extensions().get::<KiroTurnRefused>().is_some() {
        if pending.segments.is_empty() || !pending.upstream_refusal() || !pending.allows_failure(403, KIRO_TURN_REFUSED) {
            return response;
        }
        return pending
            .dispatch(StatusCode::FORBIDDEN, KIRO_TURN_REFUSED.into())
            .await;
    }
    if response.status().is_success() {
        if response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"))
        {
            return streaming_primary(response, pending);
        }
        return response;
    }
    if response.status().as_u16() == 499
        || pending.segments.is_empty()
    {
        return response;
    }
    let status = response.status();
    let (parts, body) = response.into_parts();
    let error = match to_bytes(body, 64 * 1024).await {
        Ok(bytes) => {
            if pending
                    .automatic
                    .stopped
                    .load(std::sync::atomic::Ordering::Acquire)
                    || !pending.allows_failure(status.as_u16(), parts.extensions
                        .get::<llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails>()
                        .map(|details| details.message.as_str())
                .unwrap_or(&String::from_utf8_lossy(&bytes)))
            {
                return Response::from_parts(parts, Body::from(bytes));
            }
            summarize_error_bytes(&bytes)
        },
        Err(_) => {
                return Response::from_parts(
                    parts,
                    Body::from("Upstream error body could not be read"),
                );
        },
    };
    pending.dispatch(status, error).await
}

async fn dispatch_segment(
    segment: &Segment,
    key: &AuthenticatedKey,
    parts: &axum::http::request::Parts,
    body: &Bytes,
    deps: &ProviderDispatchDeps,
    automatic: &mut AutomaticRequest,
) -> Response {
    let mut parts = parts.clone();
    let mut key = key.clone();
    match segment {
        Segment::Continuation(link) => {
            kiro::dispatch(key,Request::from_parts(parts,Body::from(body.clone())),
                deps.clone(),automatic.clone(),Some(link)).await
        },
        Segment::Sol | Segment::PreferredSol =>
            sol::dispatch(key, parts, body.clone(), deps.clone(), automatic,matches!(segment,Segment::PreferredSol)).await,
        Segment::Native(node) => {
            automatic.kiro_level_retries = Arc::default();
            if let Some(node) = node {
                // An external observation's billing/provider metadata must not
                // be inherited by the real native account attempt.
                automatic.diagnostics = json!({
                    "graph_previous_failure": automatic.diagnostics["graph_previous_failure"],
                    "fallback_graph": node,
                    "key_route": {"mode":"native_pool", "trigger":"graph_node"},
                });
            }
            parts.extensions.insert(automatic.clone());
            native_dispatch(key, Request::from_parts(parts, Body::from(body.clone())), deps.clone())
                .await
        },
        Segment::External(graph) | Segment::Selected(graph,_) => {
            if let Segment::Selected(_,selection) = segment {
                parts.extensions.insert(selection.clone());
            }
            key.fallback.graph = graph.clone();
            kiro::dispatch(
                    key,
                    Request::from_parts(parts, Body::from(body.clone())),
                    deps.clone(),
                    automatic.clone(),
                    None,
                )
            .await
        },
    }
}

struct PendingFallback {
    key: AuthenticatedKey,
    parts: axum::http::request::Parts,
    body: Bytes,
    deps: ProviderDispatchDeps,
    journal: Arc<ChainStore>,
    automatic: AutomaticRequest,
    config: AdminRuntimeConfig,
    segment: Segment,
    segments: VecDeque<Segment>,
}

impl PendingFallback {
    fn upstream_refusal(&self) -> bool {
        self.segment.is_native()
            && self
                .automatic
                .kiro_refusals
                .lock()
                .contains(&self.current_id())
    }

    fn allows_failure(&self, status: u16, message: &str) -> bool {
        // Only a typed refusal from this exact native attempt may advance.
        // Local moderation, existing session bans and unclassified 403s keep
        // their terminal semantics.
        if matches!(self.segments.front(), Some(Segment::Sol))
            && !self.automatic.kiro_refusals.lock().is_empty()
        {
            return false;
        }
        (status == 403 && self.upstream_refusal()) || kiro::allows_failure(status, message)
    }

    fn current_id(&self) -> String {
        self.automatic.planned_ids.lock()[*self.automatic.progress.lock()].clone()
    }

    fn prepare_primary_retry(&mut self) {
        self.automatic.chain.attempt = *self.automatic.progress.lock();
        self.automatic.advance_primary();
        self.parts.extensions.insert(self.automatic.clone());
    }

    async fn dispatch(self, status: StatusCode, error: String) -> Response {
        self.dispatch_next(status, error).await
    }

    fn dispatch_next(
        self,
        status: StatusCode,
        error: String,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Response> + Send>> {
        Box::pin(async move {
            let allows_failure = self.allows_failure(status.as_u16(), &error);
            let Self {
                key,
                mut parts,
                body,
                deps,
                journal,
                mut automatic,
                config,
                segment,
                mut segments,
            } = self;
            automatic.chain.attempt = *automatic.progress.lock();
            automatic.chain.attempt_usage_event_ids = journal.planned_ids.lock().clone();
            let current_id =
                automatic.chain.attempt_usage_event_ids[automatic.chain.attempt].clone();
            if !journal.observed.lock().contains_key(&current_id) {
                let endpoint = endpoint(parts.uri.path());
                let mut rejected_diagnostics = automatic.diagnostics.clone();
                rejected_diagnostics["request_chain"] = json!(automatic.chain);
                rejected_diagnostics["chain_synthetic"] = json!(true);
                journal
                    .apply_usage_rollup_owned(UsageEvent {
                        event_id: current_id.clone(),
                        routing_diagnostics_json: Some(rejected_diagnostics.to_string()),
                        created_at_ms: chrono::Utc::now().timestamp_millis(),
                        provider_type: ProviderType::Kiro,
                        protocol_family: llm_access_core::provider::ProtocolFamily::Anthropic,
                        model: serde_json::from_slice::<Value>(&body)
                            .ok()
                            .and_then(|value| value["model"].as_str().map(str::to_owned)),
                        request_body_bytes: Some(body.len().min(i64::MAX as usize) as i64),
                        key_id: key.key_id.clone(),
                        key_name: key.key_name.clone(),
                        request_method: parts.method.to_string(),
                        request_headers_json: llm_access_core::headers::serialize_headers_json(
                            &parts.headers,
                        ),
                        request_url: parts.uri.to_string(),
                        endpoint,
                        status_code: i64::from(status.as_u16()),
                        error_message: Some(error.clone()),
                        ..Default::default()
                    })
                    .await
                    .unwrap_or_else(
                        |error| tracing::warn!(%error, "failed to record Kiro primary rejection"),
                    );
            }
            automatic.diagnostics = journal
                .observed
                .lock()
                .get_mut(&current_id)
                .map(|previous| {
                    // Keep only the marker needed for a late real finalizer.
                    let marker = json!({"chain_synthetic": previous["chain_synthetic"] == true});
                    std::mem::replace(previous, marker)
                })
                .unwrap_or_else(|| json!({}));
            if let Some(diagnostics) = automatic.diagnostics.as_object_mut() {
                diagnostics.remove("chain_synthetic");
                if matches!(segment,Segment::Continuation(_) | Segment::Selected(_,_) | Segment::PreferredSol) {
                    // The protected turn already has its own Usage attempt.
                    // Never attribute its receipt or provider to the retry.
                    diagnostics.retain(|k,_| matches!(k.as_str(),
                        "content_review"|"kiro_key_route"|"kiro_session"|"kiro_thinking_guard"));
                }
            }
            if matches!(segment,Segment::PreferredSol) {
                automatic.sol = None;
                automatic.pool = Arc::default();
                automatic.kiro_level_retries = Arc::default();
                automatic.trigger = if key.fallback.graph.as_ref().is_some_and(|g|g.start_from_graph) {"graph_entry"} else {"kiro_primary_error"};
                parts.extensions.remove::<AutomaticRequest>();
            }
            let failure_key = if matches!(segment,Segment::Native(_)) {
                "kiro_primary_failure"
            } else {
                "graph_previous_failure"
            };
            let failure = json!({"status_code":status.as_u16(), "message":error, "usage_event_id":current_id});
            automatic.diagnostics[failure_key] = failure.clone();
            automatic.diagnostics["request_chain_previous_failure"] = failure;
            if automatic.stopped.load(std::sync::atomic::Ordering::Acquire)
                || status.as_u16() == 499
                || !allows_failure
            {
                return request_error(status, &error);
            }
            let Some(next) = segments.pop_front() else {
                return request_error(status, &error);
            };
            automatic.chain.attempt += 1;
            automatic.chain.previous_usage_event_id = Some(current_id);
            *automatic.progress.lock() = automatic.chain.attempt;
            automatic.next_layer_available = !segments.is_empty();
            let response =
                dispatch_segment(&next, &key, &parts, &body, &deps, &mut automatic).await;
            let pending = PendingFallback {
                key,
                parts,
                body,
                deps,
                journal,
                automatic,
                config,
                segment: next,
                segments,
            };
            if !pending.segment.is_native()
                && (pending.segments.is_empty()
                    || pending
                        .automatic
                        .stopped
                        .load(std::sync::atomic::Ordering::Acquire))
            {
                return response;
            }
            if response.extensions().get::<KiroTurnRefused>().is_some() {
                return resolve_initial_response(response, pending).await;
            }
            if response.status().is_success() {
                if response
                    .headers()
                    .get(axum::http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.starts_with("text/event-stream"))
                {
                    return streaming_primary(response, pending);
                }
                return response;
            }
            let status = response.status();
            let retry_after = pending
                .segments
                .is_empty()
                .then(|| {
                    response
                        .headers()
                        .get(axum::http::header::RETRY_AFTER)
                        .cloned()
                })
                .flatten();
            let bytes = to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap_or_default();
            let mut response = pending
                .dispatch_next(status, summarize_error_bytes(&bytes))
                .await;
            if let Some(value) = retry_after {
                response
                    .headers_mut()
                    .insert(axum::http::header::RETRY_AFTER, value);
            }
            response
        })
    }
}

fn stream_account_retryable(status: u16, message: &str) -> bool {
    // Local stream/argument validation is not evidence of an account fault.
    // Preserve normal next-layer fallback before the first public output.
    if message.starts_with("AWS Bedrock Runtime stream failed (InconsistentResponseStream):")
        || message.starts_with("AWS Bedrock Runtime stream failed (InvalidClientToolArguments):")
        || message.starts_with("Could not restore the client's tool call (")
    {
        return false;
    }
    matches!(status, 401 | 408 | 429 | 500..=599) && kiro::allows_failure(status, message)
}

fn streaming_primary(response: Response, mut pending: PendingFallback) -> Response {
    let (parts, body) = response.into_parts();
    let body = async_stream::stream! {
        let mut body = body;
        let mut prelude_keepalive_sent = false;
        let first_output_deadline = pending.segment.is_native()
            .then(|| pending.automatic.kiro_level_retries.first_output_deadline())
            .flatten();
        let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(10), Duration::from_secs(10));
        let (status, message) = loop {
            let mut chunks = body.into_data_stream();
            let mut attempt = super::fallback_stream::Attempt::default();
            let mut first_output_timed_out = false;
            let mut summary = tool_prelude::Window::new(&pending);
            let failure = loop {
                let summary_deadline = summary.deadline();
                let item = tokio::select! {
                    biased;
                    () = async {
                        if let Some(deadline) = summary_deadline {
                            tokio::time::sleep_until(deadline).await;
                        }
                    }, if summary_deadline.is_some() => {
                        for event in summary.flush(&pending, "deadline") {
                            yield Ok(super::fallback_stream::encode_event(event));
                        }
                        continue;
                    }
                    () = async {
                        if let Some(deadline) = first_output_deadline {
                            tokio::time::sleep_until(deadline).await;
                        }
                    }, if first_output_deadline.is_some() && !attempt.committed() => {
                        first_output_timed_out = true;
                        break (504, KIRO_FIRST_OUTPUT_TIMEOUT_MESSAGE.into());
                    }
                    _ = heartbeat.tick() => { yield Ok::<Bytes, io::Error>(Bytes::from_static(b": keepalive\n\n")); continue; }
                    item = chunks.next() => item,
                };
                let Some(item) = item else {
                    if attempt.completed() { return; }
                    break (502, "Upstream stream ended before completion".into());
                };
                let chunk = match item { Ok(chunk) => chunk, Err(error) => break (502, error.to_string()) };
                let (events, failure) = attempt.push_with_native_refusal(&chunk, || {
                    let may_retry = !pending.segments.is_empty()
                        && !pending.automatic.stopped.load(std::sync::atomic::Ordering::Acquire)
                        && pending.key.fallback.graph.as_ref().is_none_or(|graph| graph.continue_after_stream_failure)
                        && pending.upstream_refusal() && pending.allows_failure(403, KIRO_TURN_REFUSED);
                    may_retry.then_some(KIRO_TURN_REFUSED)
                });
                if !prelude_keepalive_sent
                    && events.is_empty() && failure.is_none() && !attempt.committed()
                {
                    // Keep native/hosted streams responsive while empty lifecycle
                    // frames remain replaceable. This carries no message identity.
                    prelude_keepalive_sent = true;
                    yield Ok(Bytes::from_static(b": keep-alive\n\n"));
                }
                for event in summary.stage(&pending, events) {
                    yield Ok(super::fallback_stream::encode_event(event));
                }
                if let Some(failure) = failure { break failure; }
                if attempt.completed() && pending.segment.is_native() { return; }
            };
            if failure.0 == 499 { return; }
            let discarded = summary.discard_failure(&pending, &failure);
            if !discarded {
                for event in summary.flush(&pending, "error") {
                    yield Ok(super::fallback_stream::encode_event(event));
                }
            }
            if attempt.committed() && !discarded {
                // Do not wait for asynchronous Usage finalization before returning
                // the failure, and release the upstream/lease before yielding it.
                pending.automatic.stopped.store(true, std::sync::atomic::Ordering::Release);
                pending.journal.relay_failure.lock().insert(pending.current_id(), RelayFailure {
                    status: failure.0,
                    message: failure.1.clone(),
                    committed: true,
                    first_output_timed_out: false,
                });
                drop(chunks);
                let frame = attempt.take_failure_event().map(super::fallback_stream::encode_event)
                    .unwrap_or_else(|| {
                        let value = json!({"type":"error","error":{"type":"api_error","message":failure.1}});
                        llm_access_support::sse::encode_sse(Some("error"), &value.to_string())
                    });
                drop(pending);
                yield Ok(frame);
                return;
            }
            if !pending.allows_failure(failure.0, &failure.1) {
                pending.automatic.stopped.store(true, std::sync::atomic::Ordering::Release);
                if let Some(event) = attempt.take_failure_event() {
                    yield Ok(super::fallback_stream::encode_event(event));
                    return;
                }
            }
            let current_id = pending.current_id().to_owned();
            pending.journal.relay_failure.lock().insert(current_id.clone(), RelayFailure {
                status: failure.0,
                message: failure.1.clone(),
                first_output_timed_out,
                committed: false,
            });
            let continue_stream = pending.key.fallback.graph.as_ref().is_none_or(|g| g.continue_after_stream_failure);
            if !continue_stream { pending.automatic.stopped.store(true, std::sync::atomic::Ordering::Release); }
            let retry_primary = !discarded && pending.segment.is_native() && !matches!(pending.segment,Segment::PreferredSol) && continue_stream
                && !first_output_timed_out
                && first_output_deadline.is_none_or(|deadline| tokio::time::Instant::now() < deadline)
                && !pending.upstream_refusal()
                && !pending.automatic.stopped.load(std::sync::atomic::Ordering::Acquire)
                && stream_account_retryable(failure.0, &failure.1)
                && pending.automatic.pool.has_remaining()
                && (
                    pending.automatic.kiro_level_retries.account_retry_available(
                        usize::try_from(pending.config.account_failure_retry_limit).unwrap_or(usize::MAX).max(1))
                    && pending.automatic.kiro_level_retries.try_retry());
            if retry_primary {
                // The successor was reserved before upstream dispatch, so an
                // asynchronously finalized source already links to this Usage.
                pending.prepare_primary_retry();
            }
            drop(chunks);
            if !retry_primary && (pending.segments.is_empty()
                || pending.automatic.stopped.load(std::sync::atomic::Ordering::Acquire))
            {
                // No successor can run. Preserve the native error's code,
                // retry hints and status (notably timeout 504) verbatim.
                if let Some(event) = attempt.take_failure_event() {
                    drop(pending);
                    yield Ok(super::fallback_stream::encode_event(event));
                    return;
                }
            }
            if !pending.journal.observed.lock().contains_key(&current_id) {
                let _ = tokio::time::timeout(Duration::from_secs(5), pending.journal.observed_notify.notified()).await;
            }
            if !retry_primary { break failure; }
            let next = native_dispatch(
                pending.key.clone(),
                Request::from_parts(pending.parts.clone(), Body::from(pending.body.clone())),
                pending.deps.clone(),
            );
            tokio::pin!(next);
            let response = loop {
                tokio::select! {
                    response = &mut next => break response,
                    _ = heartbeat.tick() => yield Ok(Bytes::from_static(b": keepalive\n\n")),
                }
            };
            if response.status().as_u16() == 499 { return; }
            if response.status().is_success() {
                body = response.into_body();
                continue;
            }
            let status = response.status().as_u16();
            let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap_or_default();
            break (status, summarize_error_bytes(&bytes));
        };
        let mut next = Box::pin(pending.dispatch(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY), message));
        let response = loop {
            tokio::select! {
                response = &mut next => break response,
                _ = heartbeat.tick() => yield Ok(Bytes::from_static(b": keepalive\n\n")),
            }
        };
        drop(next);
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap_or_default();
            let message = serde_json::from_slice::<Value>(&bytes).ok()
                .and_then(|value| value.pointer("/error/message").and_then(Value::as_str).map(str::to_owned))
                .unwrap_or_else(|| "Independent model chain failed".into());
                let kind = if status == 503 { "overloaded_error" }
                    else { llm_access_managed_protocol::error_policy::anthropic_error_kind(status) };
            let value = json!({"type":"error","status":status,"error":{"type":kind,"message":message}});
            yield Ok(llm_access_support::sse::encode_sse(Some("error"), &value.to_string()));
            return;
        }
        let mut chunks = response.into_body().into_data_stream();
        while let Some(chunk) = chunks.next().await {
            match chunk {
                // The fallback chain already enforces the same output boundary.
                Ok(chunk) => yield Ok(chunk),
                Err(error) => { yield Err(io::Error::other(error.to_string())); return; }
            }
        }
    };
    Response::from_parts(parts, Body::from_stream(body))
}

struct RelayFailure {
    committed: bool,
    status: u16,
    message: String,
    first_output_timed_out: bool,
}

/// Collect attempts in memory; persist one complete request after all provider
/// finalizers release their references. Account costs remain attempt-scoped.
struct ChainStore {
    affinity: Option<Hint>,
    liftgate: super::liftgate::Turn,
    observed_tools: Mutex<Option<(llm_access_handoff::Issuer, llm_access_handoff::Observations)>>,
    protocol_trace: super::upstream_protocol::Trace,
    inner: Arc<dyn ControlStore>,
    original: Bytes,
    key_id: String,
    root: UsageRequestChain,
    observed: Mutex<HashMap<String, Value>>,
    planned_ids: Arc<Mutex<Vec<String>>>,
    observed_notify: tokio::sync::Notify,
    relay_failure: Mutex<HashMap<String, RelayFailure>>,
    summary_windows: Mutex<HashMap<String, Value>>,
    progress: Arc<Mutex<usize>>,
    events: Mutex<BTreeMap<usize, UsageEvent>>,
    outcome: Mutex<usage::Outcome>,
    started: Instant,
    base: UsageEvent,
}

impl llm_access_core::store::native::ControlStore for ChainStore {
    async fn authenticate_bearer_secret(
        &self,
        secret: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        self.inner.authenticate_bearer_secret(secret).await
    }
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        llm_access_core::store::native::ControlStore::apply_usage_rollup_owned(self, event.clone())
            .await
    }
    async fn apply_usage_rollup_owned(&self, mut event: UsageEvent) -> anyhow::Result<()> {
        let mut diagnostics = event
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        if event.key_id != self.key_id
            || diagnostics["request_chain"]["chain_id"]
                .as_str()
                .is_some_and(|id| id != self.root.chain_id)
        {
            return self.inner.apply_usage_rollup_owned(event).await;
        }
        let mut chain =
            serde_json::from_value::<UsageRequestChain>(diagnostics["request_chain"].clone())
                .unwrap_or_else(|_| self.root.clone());
        chain.attempt_usage_event_ids = self.planned_ids.lock().clone();
        event.event_id = chain.attempt_usage_event_ids[chain.attempt].clone();
        {
            let mut progress = self.progress.lock();
            *progress = (*progress).max(chain.attempt);
        }
        if diagnostics["kiro_key_route"]["mode"] != "model_chain" {
            if let Some(failure) = self.relay_failure.lock().get(&event.event_id) {
                let status = failure.status;
                let account_retryable = !failure.committed && !failure.first_output_timed_out
                    && stream_account_retryable(status, &failure.message);
                diagnostics["stream_retry"] = json!({
                    "status_code":status,
                    "account_retryable":account_retryable,
                    "scope": if failure.committed { "committed" } else if account_retryable { "account" } else { "next_layer" },
                });
                let timeout_placeholder =
                    failure.first_output_timed_out && diagnostics["chain_synthetic"] == true;
                if event.status_code < 400 || event.status_code == 499 || timeout_placeholder {
                    event.status_code = i64::from(status);
                    event.error_message = Some(failure.message.clone());
                    event.error_class = Some(
                        if failure.first_output_timed_out {
                            let received_tokens =
                                i32::try_from(event.output_tokens).unwrap_or(i32::MAX);
                            append_kiro_timeout(&mut diagnostics, KiroTimeoutDiagnostic {
                                phase: "response_first_content",
                                reason: KIRO_FIRST_OUTPUT_TIMEOUT_REASON,
                                attempt: chain.attempt + 1,
                                timeout_ms: KIRO_NATIVE_FIRST_OUTPUT_BUDGET.as_millis() as u64,
                                received_output_tokens: received_tokens,
                                attempt_received_output_tokens: received_tokens,
                                retry_action: "next_layer",
                            });
                            if let Some(diagnostics) = diagnostics.as_object_mut() {
                                diagnostics.remove("downstream_disconnect_reason");
                            }
                            KIRO_FIRST_OUTPUT_TIMEOUT_REASON
                        } else {
                            "kiro_stream_failure"
                        }
                        .into(),
                    );
                    event.stream.downstream_disconnect = Some(false);
                    event.stream.stream_completed_cleanly = Some(false);
                }
            }
        }
        diagnostics["request_chain"] = serde_json::to_value(&chain)?;
        // A local rejection placeholder may precede a delayed provider
        // finalizer. Replace that placeholder so actual usage is never lost;
        // repeated real finalizations still contribute exactly once.
        let mut observed = self.observed.lock();
        if let Some(previous) = observed.get(&event.event_id) {
            if previous["chain_synthetic"] != true
                || diagnostics["chain_synthetic"] == true
            {
                return Ok(());
            }
        }
        // The original body is owned once by this collector, never per attempt.
        let capture_request = event.full_request_json.is_some()
            || event.client_request_body_json.is_some()
            || event.upstream_request_body_json.is_some();
        event.client_request_body_json = None;
        // Preserve the provider's logging/audit decision, sharing the root Bytes.
        event.full_request_json = capture_request
            .then(|| llm_access_core::usage::UsageBody::from_bytes(self.original.clone()));
        event.upstream_request_body_json = None;
        crate::usage_retention::apply_request_body_retention(&mut event);
        event.request_headers_json = "{}".into();
        if let Some(preview) = &mut event.last_message_content {
            if let Some((end, _)) = preview.char_indices().nth(2048) {
                preview.truncate(end);
            }
        }
        event.routing_diagnostics_json = Some(diagnostics.to_string());
        observed.insert(event.event_id.clone(), diagnostics);
        let mut events = self.events.lock();
        events.insert(chain.attempt, event);
        if let Some(last) = events.keys().next_back().copied() {
            for (_, earlier) in events.range_mut(..last) {
                earlier.response_body = None;
                earlier.error_body = None;
                earlier.full_request_json = None;
            }
        }
        drop(events);
        drop(observed);
        self.observed_notify.notify_one();
        Ok(())
    }
    async fn record_anthropic_upstream_channel_usage(
        &self,
        channel: &str,
        delta: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        self.inner
            .record_anthropic_upstream_channel_usage(channel, delta)
            .await
    }
    async fn record_anthropic_upstream_channel_error(
        &self,
        channel: &str,
        error: &str,
        at: i64,
    ) -> anyhow::Result<()> {
        self.inner
            .record_anthropic_upstream_channel_error(channel, error, at)
            .await
    }
}
