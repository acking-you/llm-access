//! Allocate correlation before dispatch and attach it at the public HTTP edge.
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};

use axum::{
    body::{to_bytes, Body, Bytes},
    http::{header, HeaderMap, Method, StatusCode, Uri},
    response::Response,
};
use futures_util::StreamExt;
use llm_access_core::{
    client_instructions::{client_hint, ClientHint, HarnessReport},
    provider::{ProtocolFamily, ProviderType},
    store::{AuthenticatedKey, ControlStore},
    usage::UsageEvent,
};
use llm_access_kiro::{
    anthropic::{converter::CanonicalInput, types::MessagesRequest},
    canonical::native_tools::{ClaudeCatalog, ClaudeDeclaration, ToolBridge, VerifiedCatalog},
};
use serde_json::{json, Value};

mod handoff;
mod tool_catalog;
pub(super) use handoff::{
    handoff_header, handoff_headers, original_prefix, refusal_shape, remember_image_history,
    RefusalShape,
};

tokio::task_local! { pub(super) static CURRENT: Arc<RequestUsage>; }

/// Detached reviewers keep only an ID and a small list of receipt links.
/// Never hold client bytes, the request lease, or a service future here.
#[derive(Clone)]
pub(super) struct Receipts {
    pub owner: String,
    links: Arc<parking_lot::Mutex<Vec<Value>>>,
}

// Detached reviewers get only audit ownership. The request lease and
// review approvals never cross the boundary.
tokio::task_local! { pub(super) static REVIEW_RECEIPTS: Arc<Receipts>; }

impl Receipts {
    pub(super) fn new(owner: String) -> Self {
        Self {
            owner,
            links: Default::default(),
        }
    }
    pub(super) fn capture() -> Option<Self> {
        REVIEW_RECEIPTS
            .try_with(|book| book.as_ref().clone())
            .ok()
            .or_else(|| CURRENT.try_with(|c| c.receipts.clone()).ok())
    }
    pub(super) fn add(&self, id: &str, kind: &str, status: i64) {
        self.push(id, json!({"id":id,"kind":kind,"status_code":status}));
    }

    pub(super) fn add_local_skip(&self, id: &str, kind: &str, status: i64, reason: &'static str) {
        self.push(
            id,
            json!({
                "id": id, "kind": kind, "status_code": status,
                "local_skip": reason, "protocol_attempts": [],
            }),
        );
    }

    pub(super) fn add_kiro(
        &self,
        id: &str,
        kind: &str,
        attempt: &super::structured_review_kiro::KiroReviewAttempt,
    ) {
        // The account dashboard reads request summaries, not every child.
        // Limit its index to recent physical sends, never the full transcript.
        let mut link = json!({
            "id": id, "kind": kind, "status_code": attempt.status_code,
            "model": attempt.model, "account_name": attempt.account_name,
        });
        let mut sends = json!(attempt.protocol_attempts);
        if let Some(list) = sends.as_array_mut() {
            let omitted = list.len().saturating_sub(8);
            if omitted != 0 {
                list.drain(..omitted);
                link["earlier_sends"] = json!(omitted);
            }
            if !list.is_empty() {
                link["protocol_attempts"] = sends;
            }
        }
        if link.to_string().len() <= 8192 {
            self.push(id, link);
        } else {
            self.add(id, kind, i64::from(attempt.status_code));
        }
    }

    fn push(&self, id: &str, link: Value) {
        let mut entries = self.links.lock();
        if id != self.owner && entries.len() < 32 && !entries.iter().any(|item| item["id"] == id) {
            entries.push(link);
        }
    }
    pub(super) fn write(&self, root: &mut Value) {
        let links = self.links.lock();
        if !links.is_empty() && root.is_object() {
            root["review_receipts"] = json!(&*links);
        }
    }
    fn annotate(&self, event: &mut UsageEvent) {
        if self.links.lock().is_empty() {
            return;
        }
        let mut root = match event.routing_diagnostics_json.as_deref() {
            Some(raw) => match serde_json::from_str(raw) {
                Ok(value) => value,
                Err(_) => return,
            },
            None => json!({}),
        };
        self.write(&mut root);
        event.routing_diagnostics_json = Some(root.to_string());
    }
}

/// A small request-local link between Kiro lowering and the final journal
/// write. Do not retain the HTTP request or a second copy of its tool schemas.
pub(super) struct NativeTools {
    family: &'static str,
    functions: Option<std::collections::BTreeMap<String, String>>,
    verified: Option<VerifiedCatalog>,
    deferred_placeholder: bool,
    latest: parking_lot::Mutex<ToolBridge>,
    incompatible: std::sync::OnceLock<(&'static str, Option<usize>)>,
}

impl NativeTools {
    pub(super) fn claude_tools_active(&self) -> bool {
        self.latest.lock().has_claude_client_tools()
    }

    pub(super) fn bind_claude(
        &self,
        input: &mut CanonicalInput,
        payload: &MessagesRequest,
        hosted_search: bool,
    ) -> Result<Value, &'static str> {
        let tools = payload.tools.as_deref().unwrap_or_default();
        if let Some(index) = tools.iter().position(|tool| {
            tool.max_uses.is_some()
                || !matches!(
                    tool.tool_type.as_deref(),
                    None | Some("client" | "function" | "custom")
                )
        }) {
            let _ = self.incompatible.set(("declarations", Some(index + 1)));
            return Err("declarations");
        }
        let declarations = tools.iter().map(|tool| ClaudeDeclaration {
            name: self
                .functions
                .as_ref()
                .and_then(|m| m.get(&tool.name))
                .map_or(tool.name.as_str(), String::as_str),
            qualified: &tool.name,
            schema: json!(tool.input_schema),
        });
        let catalog = ClaudeCatalog {
            family: self.family,
            deferred_placeholder: self.deferred_placeholder,
            verified: self.verified.as_ref(),
            aliases: &input.tool_name_map,
            structured: input.structured_output_tool_name.as_deref(),
            hosted_search,
            choice: payload._tool_choice.as_ref(),
            lower: llm_access_kiro::anthropic::converter::normalize_tool_input_schema,
        };
        let bridge = Arc::make_mut(&mut input.canonical)
            .bind_claude_catalog_detailed(catalog, declarations)
            .map_err(|failure| {
                let _ = self.incompatible.set(failure);
                failure.0
            })?;
        input.align_bound_tool_hints();
        let receipt = bridge.receipt().ok_or("declarations")?;
        *self.latest.lock() = bridge;
        Ok(json!({
            "version":1, "action":"compiled", "declared":receipt["declared"],
            "builtin":receipt["mapped"], "mcp":receipt["mcp"], "hosted":receipt["hosted"],
            "excluded":receipt["excluded"], "history_only":receipt["history_only"]
        }))
    }

    fn remember_legacy(&self, bridge: ToolBridge) {
        // Sol may run later in the same request. Keep the Claude plan and
        // its live counters available to the top-level Usage finalizer.
        let mut latest = self.latest.lock();
        if !latest.is_claude_catalog() {
            *latest = bridge;
        }
    }

    pub(super) fn bind(
        &self,
        input: &mut CanonicalInput,
        payload: &MessagesRequest,
    ) -> Result<(), &'static str> {
        if let Some(verified) = &self.verified {
            let bridge = verified.bind(
                Arc::make_mut(&mut input.canonical),
                &input.tool_name_map,
                input.structured_output_tool_name.as_deref(),
            )?;
            input.align_bound_tool_hints();
            self.remember_legacy(bridge);
            return Ok(());
        }
        self.bind_known(input, payload);
        Ok(())
    }

    fn bind_known(&self, input: &mut CanonicalInput, payload: &MessagesRequest) {
        let Some(tools) = payload.tools.as_ref().filter(|tools| !tools.is_empty()) else {
            return;
        };
        // The Kiro compiler emits declarations in client order followed by
        // optional structured output and history-only placeholders. Neither
        // kind of synthetic declaration supplies an executable alias.
        let mut catalog = Vec::with_capacity(tools.len().min(1024));
        for (tool, decl) in tools.iter().zip(&input.canonical.tools).take(1024) {
            let wire = &decl.tool_specification.name;
            let qualified = input.tool_name_map.get(wire).unwrap_or(wire);
            if qualified != &tool.name {
                return;
            }
            let name = match &self.functions {
                Some(names) => names
                    .get(qualified)
                    .map_or(tool.name.as_str(), String::as_str),
                None => tool.name.as_str(),
            };
            catalog.push((name, tool.name.as_str()));
        }
        let pinned = payload._tool_choice.as_ref().is_some_and(|v| {
            !v.is_null() && v != "auto" && !(v["type"] == "auto" && v.get("name").is_none())
        });
        let bridge = Arc::make_mut(&mut input.canonical).bind_client_catalog(
            self.family,
            pinned,
            &catalog,
            input.structured_output_tool_name.as_deref(),
        );
        input.align_bound_tool_hints();
        self.remember_legacy(bridge);
    }
}

pub(super) struct RequestUsage {
    pub(super) recent_usage: std::sync::OnceLock<Arc<crate::usage_query::recent::RecentUsage>>,
    native_tools: std::sync::OnceLock<Arc<NativeTools>>,
    catalog: std::sync::OnceLock<tool_catalog::Original>,
    receipts: Receipts,
    pub id: String,
    recorded: AtomicBool,
    client: Option<ClientHint>,
    handoff: Arc<handoff::Evidence>,
    method: Method,
    uri: Uri,
    started_at: std::time::Instant,
    admission_wait_ms: AtomicU64,
    response_bytes: AtomicU64,
    admission_error: std::sync::OnceLock<String>,
    reservation: std::sync::OnceLock<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>>,
    instruction_normalization: std::sync::OnceLock<(
        Option<Bytes>,
        llm_access_core::client_instructions::Normalization,
        Option<llm_access_kiro::anthropic::image_pruning::ImagePruningReport>,
        i64,
    )>,
}
impl RequestUsage {
    /// Measure the actual client-facing SSE frames after translating Messages.
    /// Drop propagates through the stream so the provider guard still owns the
    /// single final write.
    pub(super) async fn attach_response(self: Arc<Self>, response: Response) -> Response {
        let response = attach(response, self.id.clone()).await;
        if !is_sse(response.headers()) {
            return response;
        }
        // A fallback can start when Hyper polls the body, long after the
        // handler task-local scope ended. Never leak the binding to the next
        // response polled on the same executor.
        let book = Arc::new(self.receipts.clone());
        let evidence = self.handoff.clone();
        let meter = llm_access_core::routes::is_responses_path(self.uri.path()).then_some(self);
        response.map(|body| {
            let mut data = body.into_data_stream();
            Body::from_stream(futures_util::stream::poll_fn(move |cx| {
                let item = REVIEW_RECEIPTS.sync_scope(book.clone(), || {
                    handoff::STREAM.sync_scope(evidence.clone(), || data.poll_next_unpin(cx))
                });
                if let (Some(counter), std::task::Poll::Ready(Some(Ok(bytes)))) = (&meter, &item) {
                    counter.response_bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                }
                item
            }))
        })
    }

    pub(super) fn from_request(request: &axum::http::Request<Body>) -> Arc<Self> {
        Self::start(request.method().clone(), request.uri().clone(), Some(request.headers()))
    }

    #[cfg(test)]
    pub fn new(method: Method, uri: Uri) -> Arc<Self> {
        Self::start(method, uri, None)
    }

    fn start(method: Method, uri: Uri, headers: Option<&HeaderMap>) -> Arc<Self> {
        let id = format!("llm-usage-{}", uuid::Uuid::new_v4());
        Arc::new(Self {
            native_tools: std::sync::OnceLock::new(),
            catalog: std::sync::OnceLock::new(),
            recent_usage: Default::default(),
            receipts: Receipts::new(id.clone()),
            handoff: Arc::new(handoff::Evidence::new(id.clone(), headers)),
            id,
            recorded: AtomicBool::new(false),
            client: headers.and_then(client_hint),
            method,
            uri,
            started_at: std::time::Instant::now(),
            admission_wait_ms: AtomicU64::new(0),
            response_bytes: AtomicU64::new(0),
            admission_error: std::sync::OnceLock::new(),
            reservation: std::sync::OnceLock::new(),
            instruction_normalization: std::sync::OnceLock::new(),
        })
    }
    pub fn set_rejected_harness(
        &self,
        harness: llm_access_core::client_instructions::HarnessReport,
    ) {
        let _ = self.instruction_normalization.set((
            None,
            llm_access_core::client_instructions::Normalization {
                harness,
                ..Default::default()
            },
            None,
            0,
        ));
    }
    pub fn set_instruction_normalization(
        &self,
        original: Bytes,
        report: llm_access_core::client_instructions::Normalization,
        image_pruning: Option<llm_access_kiro::anthropic::image_pruning::ImagePruningReport>,
        elapsed_ms: i64,
    ) {
        self.handoff
            .record_shape(&report.harness, image_pruning.as_ref());
        let _ = self.instruction_normalization.set((
            (llm_access_core::routes::is_responses_path(self.uri.path())
                || report.changed()
                || image_pruning
                    .as_ref()
                    .is_some_and(|pruning| pruning.changed()))
            .then_some(original),
            report,
            image_pruning,
            elapsed_ms,
        ));
    }
    pub(super) fn enable_native_tools(
        &self,
        reply: Option<&llm_access_kiro_responses::Reply>,
        verified: Option<VerifiedCatalog>,
    ) -> Option<Arc<NativeTools>> {
        let family = self
            .instruction_normalization
            .get()
            .map_or("unknown", |n| n.1.harness.id);
        Some(
            self.native_tools
                .get_or_init(|| {
                    let reply = reply.filter(|_| verified.is_none());
                    Arc::new(NativeTools {
                        verified,
                        family,
                        deferred_placeholder: self.catalog.get().is_some_and(|c| c.deferred_placeholder),
                        functions: reply.map(|reply| {
                            reply
                                .function_names()
                                .iter()
                                .filter(|(wire, name)| wire.len() <= 512 && name.len() <= 512)
                                .take(1024)
                                .map(|(wire, name)| (wire.clone(), name.clone()))
                                .collect()
                        }),
                        latest: Default::default(),
                        incompatible: Default::default(),
                    })
                })
                .clone(),
        )
    }

    fn harness_receipt(&self) -> Value {
        let default = HarnessReport::default();
        let report = self
            .instruction_normalization
            .get()
            .map_or(&default, |(_, normalization, _, _)| &normalization.harness);
        let mut value = json!(report);
        if let Some(receipt) = self
            .native_tools
            .get()
            .and_then(|tools| tools.latest.lock().receipt())
        {
            value["kiro_tools"] = receipt;
        }
        if let Some(client) = self.client.filter(|_| report.id != "internal") {
            value["client"] = json!(client);
        }
        value
    }

    fn annotate_instructions(&self, event: &mut UsageEvent) {
        let empty = (None, Default::default(), None, 0);
        let (original, report, image_pruning, elapsed_ms) =
            self.instruction_normalization.get().unwrap_or(&empty);
        let mut diagnostics = event
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        diagnostics["client_instruction_normalization"] = json!(report);
        diagnostics["harness"] = self.harness_receipt();
        self.add_tool_catalog(&mut diagnostics);
        if let Some(pruning) = image_pruning {
            diagnostics["kiro_image_pruning"] = json!(pruning);
        }
        if !diagnostics["timing_phases_ms"].is_object() {
            diagnostics["timing_phases_ms"] = json!({});
        }
        diagnostics["timing_phases_ms"]["client_instruction_ingress"] = json!(elapsed_ms);
        event.routing_diagnostics_json = Some(diagnostics.to_string());
        add_pre_handler_elapsed(event, *elapsed_ms);
        if let Some(original) = original {
            event.request_body_bytes = Some(original.len().min(i64::MAX as usize) as i64);
            // Respect the existing retention decision. Never restore bodies on
            // events that intentionally omit heavy diagnostics.
            if event.client_request_body_json.is_some() {
                event.client_request_body_json =
                    Some(llm_access_core::usage::UsageBody::from_bytes(original.clone()));
            }
            if event.full_request_json.is_some() {
                event.full_request_json =
                    Some(llm_access_core::usage::UsageBody::from_bytes(original.clone()));
            }
        }
    }
    pub async fn reserve(&self, store: &dyn ControlStore, body_bytes: usize) -> anyhow::Result<()> {
        if self.reservation.get().is_none() {
            let started = std::time::Instant::now();
            let result = store.reserve_usage_request_wait(body_bytes).await;
            self.admission_wait_ms.store(
                started.elapsed().as_millis().min(i64::MAX as u128) as u64,
                Ordering::Release,
            );
            if let Err(error) = &result {
                let _ = self.admission_error.set(error.to_string());
            }
            let _ = self.reservation.set(result?);
        }
        Ok(())
    }
    fn reserve_bytes(&self, store: &dyn ControlStore, bytes: usize) -> anyhow::Result<()> {
        if self.reservation.get().is_none() {
            let lease = store.reserve_usage_request(bytes)?;
            let _ = self.reservation.set(lease);
        }
        Ok(())
    }
    pub(super) fn mark_running(
        &self,
        key: &AuthenticatedKey,
        requested: Option<super::instructions::RequestedModel>,
    ) {
        let Some(book) = self.recent_usage.get() else {
            return;
        };
        let Some(provider) = ProviderType::from_storage_str(&key.provider_type) else {
            return;
        };
        let harness = self.harness_receipt();
        let model = requested
            .map(|m| m.0)
            .or_else(|| harness["rewrite"]["model"].as_str().map(str::to_owned));
        let event = UsageEvent {
            event_id: self.id.clone(),
            created_at_ms: chrono::Utc::now()
                .timestamp_millis()
                .saturating_sub(self.started_at.elapsed().as_millis().min(i64::MAX as u128) as i64),
            provider_type: provider,
            key_id: key.key_id.clone(),
            key_name: key.key_name.clone(),
            endpoint: self.uri.path().to_owned(),
            request_method: self.method.to_string(),
            model,
            usage_missing: true,
            credit_usage_missing: true,
            routing_diagnostics_json: Some({
                let mut data = json!({"harness":harness});
                self.add_tool_catalog(&mut data);
                data.to_string()
            }),
            ..Default::default()
        };
        if let Some(snapshot) = crate::usage_query::recent::RecentUsage::running(&event) {
            book.publish(snapshot);
        }
    }

    pub async fn record_unhandled(
        &self,
        store: Arc<dyn ControlStore>,
        key: Option<&AuthenticatedKey>,
        status: StatusCode,
    ) {
        if self.recorded.load(Ordering::Acquire) {
            return;
        }
        // Rejections must not become an unbounded queue of audit waiters when
        // the journal is already full. They own no parsed request payload.
        if let Err(error) = self.reserve_bytes(store.as_ref(), 0) {
            self.recorded.store(true, Ordering::Release);
            tracing::warn!(usage_id = %self.id, status = status.as_u16(), %error,
                usage_admission_wait_ms = self.admission_wait_ms.load(Ordering::Acquire),
                "request rejected while usage admission is unavailable");
            return;
        }
        let provider = key
            .and_then(|key| ProviderType::from_storage_str(&key.provider_type))
            .or_else(|| {
                llm_access_core::routes::provider_route_requirement(self.uri.path())
                    .map(|r| r.provider_type)
            })
            .unwrap_or(ProviderType::Kiro);
        let mut event = UsageEvent {
            event_id: self.id.clone(),
            created_at_ms: chrono::Utc::now().timestamp_millis(),
            provider_type: provider,
            protocol_family: llm_access_core::routes::provider_route_requirement(self.uri.path())
                .map_or(ProtocolFamily::Anthropic, |route| route.protocol_family),
            key_id: key.map(|k| k.key_id.clone()).unwrap_or_default(),
            key_name: key
                .map(|k| k.key_name.clone())
                .unwrap_or_else(|| "unauthenticated".into()),
            request_method: self.method.to_string(),
            request_url: self.uri.to_string(),
            endpoint: self.uri.path().into(),
            status_code: i64::from(status.as_u16()),
            timing: llm_access_core::usage::UsageTiming {
                latency_ms: Some(self.started_at.elapsed().as_millis().min(i64::MAX as u128) as i64),
                ..Default::default()
            },
            routing_diagnostics_json: Some({
                let mut data = json!({
                    // This timer starts at ingress. Do not shift it again by
                    // the normalization duration as for a provider-owned clock.
                    "harness": self.harness_receipt(),
                    "timing_phases_ms": {
                        "usage_admission_wait": self.admission_wait_ms.load(Ordering::Acquire),
                    },
                });
                self.add_tool_catalog(&mut data);
                data.to_string()
            }),
            error_message: Some(self.admission_error.get().cloned().unwrap_or_else(|| {
                format!(
                    "Request rejected with HTTP {} before provider usage was recorded",
                    status.as_u16()
                )
            })),
            error_class: Some(
                if self.admission_error.get().is_some() {
                    "usage_admission_unavailable"
                } else {
                    "gateway_request_rejected"
                }
                .into(),
            ),
            ..Default::default()
        };
        if let Some(policy) = self
            .instruction_normalization
            .get()
            .and_then(|(_, report, _, _)| report.harness.unknown_policy.as_ref())
            .filter(|policy| policy.blocked && status == StatusCode::FORBIDDEN)
        {
            event.error_class = Some(crate::harness_gate::CODE.into());
            event.error_message = Some(crate::harness_gate::MESSAGE.into());
            event.model.clone_from(&policy.model);
            event.usage_missing = true;
            event.credit_usage_missing = true;
        }
        self.receipts.annotate(&mut event);
        let snapshot = self.recent_usage.get().and_then(|book| {
            crate::usage_query::recent::RecentUsage::prepare(&event)
                .map(|item| (book.clone(), item))
        });
        if self.admission_error.get().is_some() {
            // The audit already owns a producer lease, so detached audit work
            // stays bounded. Returning the timeout must not wait on the writer.
            self.recorded.store(true, Ordering::Release);
            let lease = self.reservation.get().cloned().flatten();
            tokio::spawn(async move {
                let usage_id = event.event_id.clone();
                if let Err(error) = store.apply_usage_rollup_reserved(event, lease).await {
                    tracing::error!(%usage_id, %error, "failed to record admission rejection");
                } else if let Some((book, item)) = snapshot {
                    book.publish(item);
                }
            });
            return;
        }
        if let Err(error) = store
            .apply_usage_rollup_reserved(event, self.reservation.get().cloned().flatten())
            .await
        {
            tracing::error!(usage_id=%self.id, %error, "failed to record rejected request");
        } else {
            if let Some((book, item)) = snapshot {book.publish(item);}
            self.recorded.store(true, Ordering::Release);
        }
    }
}

impl Drop for RequestUsage {
    fn drop(&mut self) {
        if let Some(book) = self.recent_usage.get() {
            book.remove_running(&self.id);
        }
    }
}

fn canonical_endpoint(path: &str) -> String {
    if llm_access_core::routes::is_responses_path(path) {
        return "/v1/responses".into();
    }
    super::kiro_protocol::normalized_kiro_messages_path(path)
        .unwrap_or(path)
        .to_owned()
}

pub(crate) async fn middleware(
    axum::extract::State(state): axum::extract::State<super::ProviderState>,
    request: axum::http::Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    if llm_access_core::routes::provider_route_requirement(request.uri().path()).is_none()
    {
        return next.run(request).await;
    }
    let context = RequestUsage::from_request(&request);
    let response = CURRENT.scope(context.clone(), next.run(request)).await;
    if !response.status().is_success() && response.status() != StatusCode::SWITCHING_PROTOCOLS {
        context
            .record_unhandled(state.control_store.clone(), None, response.status())
            .await;
    }
    context.attach_response(response).await
}

pub(super) fn current_id() -> Option<String> {
    CURRENT.try_with(|c| c.id.clone()).ok()
}

/// Preserve exact retry identity even when two inputs become identical after
/// instruction rewriting, image pruning or Responses conversion. This is a
/// shared Bytes handle, never forwarded to a reviewer or copied into a log.
pub(super) fn original_for_moderation() -> Option<Bytes> {
    CURRENT
        .try_with(|context| context.instruction_normalization.get()?.0.clone())
        .ok()
        .flatten()
}

/// A request-scoped recorder now owns every terminal path, including drop.
pub(super) fn claim_recording() {
    let _ = CURRENT.try_with(|context| context.recorded.store(true, Ordering::Release));
}
pub(super) fn unrecorded_id() -> Option<String> {
    CURRENT
        .try_with(|c| (!c.recorded.load(Ordering::Acquire)).then(|| c.id.clone()))
        .ok()
        .flatten()
}

pub(super) struct RequestUsageStore {
    pub inner: Arc<dyn ControlStore>,
    pub context: Arc<RequestUsage>,
    pub key_id: String,
}
impl llm_access_core::store::native::ControlStore for RequestUsageStore {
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
        let root = event.event_id == self.context.id;
        let responses = llm_access_core::routes::is_responses_path(self.context.uri.path());
        let endpoint = canonical_endpoint(&event.endpoint);
        let original = event.key_id == self.key_id
            && (endpoint == canonical_endpoint(self.context.uri.path())
                || (responses && endpoint == "/v1/messages"))
            && event.request_method == self.context.method.as_str();
        if root || (original && !self.context.recorded.load(Ordering::Acquire)) {
            // Chains preallocate their own subsequent IDs; only the root is assigned here.
            if !self.context.recorded.swap(true, Ordering::AcqRel) {
                event.event_id.clone_from(&self.context.id);
            }
            add_admission_wait(
                &mut event,
                &canonical_endpoint(self.context.uri.path()),
                self.context.admission_wait_ms.load(Ordering::Acquire) as i64,
            );
            if responses && event.key_id == self.key_id {
                event.protocol_family = ProtocolFamily::OpenAi;
                event.endpoint = "/v1/responses".into();
                event.request_url = self.context.uri.to_string();
                if event.stream.bytes_streamed.is_some() {
                    event.stream.bytes_streamed=Some(self.context.response_bytes.load(Ordering::Relaxed).min(i64::MAX as u64) as i64);
                }
            }
            self.context.annotate_instructions(&mut event);
            self.context.receipts.annotate(&mut event);
        }
        let snapshot = (event.event_id == self.context.id
            && self.context.recent_usage.get().is_some())
        .then(|| crate::usage_query::recent::RecentUsage::prepare(&event))
        .flatten();
        self.inner
            .apply_usage_rollup_reserved(event, self.context.reservation.get().cloned().flatten())
            .await?;
        if let (Some(book), Some(snapshot)) = (self.context.recent_usage.get(), snapshot) {
            book.publish(snapshot);
        }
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

fn add_admission_wait(event: &mut UsageEvent, endpoint: &str, wait_ms: i64) {
    let mut diagnostics = event
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    if !diagnostics["timing_phases_ms"].is_object() {
        diagnostics["timing_phases_ms"] = json!({});
    }
    diagnostics["client_protocol"] = json!(super::upstream_protocol::Wire::client(endpoint));
    diagnostics["timing_phases_ms"]["usage_admission_wait"] = json!(wait_ms);
    event.routing_diagnostics_json = Some(diagnostics.to_string());
    add_pre_handler_elapsed(event, wait_ms);
}

fn add_pre_handler_elapsed(event: &mut UsageEvent, elapsed_ms: i64) {
    // Main API handler clocks start after producer admission/normalization. Shift
    // cumulative timestamps once on the root event, but leave phase durations
    // unchanged.
    for elapsed in [
        &mut event.timing.latency_ms,
        &mut event.timing.upstream_headers_ms,
        &mut event.timing.pre_handler_ms,
        &mut event.timing.first_sse_write_ms,
        &mut event.timing.stream_finish_ms,
    ]
    .into_iter()
    .flatten()
    {
        *elapsed = elapsed.saturating_add(elapsed_ms);
    }
}

fn annotate(value: &mut Value, id: &str) {
    for path in ["/error/message", "/response/error/message", "/message"] {
        if let Some(message) = value.pointer_mut(path).filter(|s| s.is_string()) {
            let original = message.as_str().unwrap_or_default();
            let original = original
                .rsplit_once(" (usage id: ")
                .filter(|(_, tail)| tail.ends_with(')'))
                .map_or(original, |(head, _)| head);
            *message = json!(format!("{original} (usage id: {id})"));
        }
    }
    if value.is_object() {
        value["usage_id"] = json!(id);
        if value["error"].is_object() {
            value["error"]["usage_id"] = json!(id);
        }
        if value
            .pointer("/response/error")
            .is_some_and(Value::is_object)
        {
            value["response"]["error"]["usage_id"] = json!(id);
        }
    }
}
fn terminal_error(message: &str, id: &str) -> Bytes {
    let mut value = json!({"type":"error", "error":{"type":"api_error", "message":message}});
    annotate(&mut value, id);
    llm_access_support::sse::encode_sse(Some("error"), &value.to_string())
}

pub(crate) async fn attach(response: Response, id: String) -> Response {
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    parts
        .headers
        .insert("x-llm-usage-id", id.parse().expect("generated usage ID"));
    let sse = is_sse(&parts.headers);
    if !parts.status.is_success() {
        let bytes = match to_bytes(body, 1024 * 1024).await {
            Ok(bytes) => bytes,
            Err(_) => Bytes::from_static(b"Failed to read upstream error response"),
        };
        let mut value = serde_json::from_slice::<Value>(&bytes)
            .ok()
            .filter(Value::is_object)
            .unwrap_or_else(
                || json!({"error":{"type":"api_error","message":String::from_utf8_lossy(&bytes)}}),
            );
        if value.pointer("/error/message").is_none() && value.get("message").is_none() {
            let message = value
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("Upstream request failed")
                .to_owned();
            value["error"] = json!({"type":"api_error","message":message});
        }
        annotate(&mut value, &id);
        parts.headers.remove(header::CONTENT_LENGTH);
        parts
            .headers
            .insert(header::CONTENT_TYPE, "application/json".parse().expect("content type"));
        return Response::from_parts(parts, Body::from(value.to_string()));
    }
    if !sse {
        return Response::from_parts(parts, body);
    }
    parts.headers.remove(header::CONTENT_LENGTH);
    let stream = async_stream::stream! {
        let mut upstream = body.into_data_stream();
        let mut pending = Vec::new();
        let mut terminal = false;
        while let Some(chunk) = upstream.next().await {
            let chunk = match chunk { Ok(chunk) => chunk, Err(_) => { yield Ok::<Bytes, std::io::Error>(terminal_error("Upstream stream failed before completion", &id)); return; } };
            pending.extend_from_slice(&chunk);
            while let Some(end) = pending.windows(2).position(|w| w == b"\n\n").map(|i| i+2)
                .or_else(|| pending.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i+4)) {
                let frame: Vec<u8> = pending.drain(..end).collect();
                let text = String::from_utf8_lossy(&frame);
                let data = text.lines().filter_map(|line| line.strip_prefix("data:").map(str::trim_start)).collect::<Vec<_>>().join("\n");
                let event = text.lines().find_map(|line| line.strip_prefix("event:").map(str::trim));
                let mut value = serde_json::from_str::<Value>(&data).ok();
                let kind = value.as_ref().and_then(|v| v["type"].as_str()).or(event);
                terminal |= data.trim() == "[DONE]" || matches!(kind, Some("response.completed" | "message_stop" | "response.failed" | "response.incomplete" | "error"));
                let failed = matches!(kind, Some("error" | "response.failed" | "response.incomplete")) || value.as_ref().is_some_and(|v| v.get("error").is_some_and(|e| !e.is_null()));
                terminal |= failed;
                if failed {
                    if let Some(value) = &mut value { annotate(value, &id); yield Ok(llm_access_support::sse::encode_sse(event, &value.to_string())); }
                    else { yield Ok(terminal_error(&data, &id)); }
                } else { yield Ok(Bytes::from(frame)); }
            }
            if pending.len() > 16 * 1024 * 1024 { yield Ok(terminal_error("Upstream stream frame exceeds size limit", &id)); return; }
        }
        if !terminal { yield Ok(terminal_error("Upstream stream ended before completion", &id)); }
    };
    Response::from_parts(parts, Body::from_stream(stream))
}
fn is_sse(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/event-stream"))
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;

    use super::*;
    #[tokio::test]
    async fn streaming_fallback_keeps_only_its_own_review_owner() {
        async fn delayed(context: Arc<RequestUsage>) -> Body {
            let expected = context.id.clone();
            let data = futures_util::stream::once(async move {
                tokio::task::yield_now().await;
                assert!(CURRENT.try_with(|_| ()).is_err());
                let book = Receipts::capture().expect("delayed reviewer");
                assert_eq!(book.owner, expected);
                book.add(&format!("{expected}-leaf"), "content_review", 200);
                Ok::<_, std::io::Error>(Bytes::from_static(b"data: [DONE]\n\n"))
            });
            let response = Response::builder()
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(data))
                .expect("SSE");
            context.attach_response(response).await.into_body()
        }
        let a = RequestUsage::new(Method::POST, Uri::from_static("/v1/messages"));
        let b = RequestUsage::new(Method::POST, Uri::from_static("/v1/responses"));
        let (left, right) = tokio::join!(delayed(a.clone()), delayed(b.clone()));
        let (left, right) = tokio::join!(to_bytes(left, 2048), to_bytes(right, 2048));
        assert!(left.is_ok() && right.is_ok());
        assert!(Receipts::capture().is_none());
        for parent in [a, b] {
            let mut root = json!({});
            parent.receipts.write(&mut root);
            assert_eq!(root["review_receipts"][0]["id"], format!("{}-leaf", parent.id));
        }
    }

    #[tokio::test]
    async fn responses_preserves_the_client_envelope_only_for_retained_bodies() {
        let original = Bytes::from_static(br#"{"model":"claude-sonnet-4-6", "input":"hello"}"#);
        let request = axum::http::Request::post("/v1/responses")
            .body(Body::from(original.clone()))
            .expect("fixture");
        let context = RequestUsage::new(Method::POST, request.uri().clone());
        let (messages, _, audit) = llm_access_kiro_responses::prepare_with_original(request, 4096)
            .await
            .expect("Responses ingress");
        assert_eq!(messages.uri(), "/v1/messages");
        assert_eq!(original, audit);
        context.set_instruction_normalization(audit, Default::default(), None, 0);
        for capture in [true, false] {
            let mut event = UsageEvent {
                client_request_body_json: capture.then(|| "internal".into()),
                full_request_json: capture.then(|| "internal".into()),
                ..Default::default()
            };
            context.annotate_instructions(&mut event);
            assert_eq!(event.request_body_bytes, Some(original.len() as i64));
            assert_eq!(
                event.client_request_body_json.as_deref(),
                capture.then(|| std::str::from_utf8(&original).expect("UTF-8"))
            );
            assert_eq!(event.full_request_json, event.client_request_body_json);
        }
    }

    #[test]
    fn image_pruning_audit_respects_body_retention_without_instruction_changes() {
        let original =
            Bytes::from_static(br#"{"messages":[{"role":"user","content":[{"type":"image"}]}]}"#);
        let mut body: Value = serde_json::from_slice(&original).expect("request");
        let pruning =
            llm_access_kiro::anthropic::image_pruning::prune_request(&mut body, original.len(), 1);
        assert!(pruning.changed());
        let context = RequestUsage::new(Method::POST, "/v1/messages".parse().expect("URI"));
        context.set_instruction_normalization(
            original.clone(),
            Default::default(),
            Some(pruning),
            0,
        );
        for capture in [false, true] {
            let mut event = UsageEvent {
                client_request_body_json: capture.then(|| "pruned".into()),
                full_request_json: capture.then(|| "pruned".into()),
                ..Default::default()
            };
            context.annotate_instructions(&mut event);
            let diagnostics: Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            assert_eq!(diagnostics["kiro_image_pruning"]["removed_images"], 1);
            assert_eq!(event.request_body_bytes, Some(original.len() as i64));
            assert_eq!(
                event.client_request_body_json.as_deref(),
                capture.then(|| std::str::from_utf8(&original).expect("UTF-8"))
            );
            assert_eq!(event.full_request_json, event.client_request_body_json);
        }
    }

    #[test]
    fn instruction_audit_preserves_original_without_restoring_omitted_payloads() {
        let context =
            RequestUsage::new(Method::POST, "/v1/messages".parse().expect("valid Usage fixture"));
        let original = Bytes::from_static(br#"{"system":"x-anthropic-billing-header: cch=test;"}"#);
        context.set_instruction_normalization(
            original.clone(),
            llm_access_core::client_instructions::Normalization {
                stripped_client_billing_metadata_lines: 1,
                ..Default::default()
            },
            None,
            7,
        );
        for capture in [false, true] {
            let mut event = UsageEvent {
                timing: llm_access_core::usage::UsageTiming {
                    latency_ms: Some(11),
                    upstream_headers_ms: Some(5),
                    ..Default::default()
                },
                client_request_body_json: capture.then(|| "normalized".into()),
                full_request_json: capture.then(|| "normalized".into()),
                upstream_request_body_json: capture.then(|| "upstream".into()),
                routing_diagnostics_json: Some(json!({"existing":"kept"}).to_string()),
                ..Default::default()
            };
            context.annotate_instructions(&mut event);
            assert_eq!(event.request_body_bytes, Some(original.len() as i64));
            let diagnostics: Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_ref()
                    .expect("valid Usage fixture"),
            )
            .expect("valid Usage fixture");
            assert_eq!(event.timing.latency_ms, Some(18));
            assert_eq!(event.timing.upstream_headers_ms, Some(12));
            assert_eq!(diagnostics["timing_phases_ms"]["client_instruction_ingress"], 7);
            assert_eq!(diagnostics["existing"], "kept");
            assert_eq!(
                diagnostics["client_instruction_normalization"]
                    ["stripped_client_billing_metadata_lines"],
                1
            );
            if capture {
                assert_eq!(
                    event.client_request_body_json.as_deref(),
                    Some(std::str::from_utf8(&original).expect("valid Usage fixture"))
                );
                assert_eq!(event.full_request_json, event.client_request_body_json);
                assert_eq!(event.upstream_request_body_json.as_deref(), Some("upstream"));
            } else {
                assert!(event.client_request_body_json.is_none());
                assert!(event.full_request_json.is_none());
                assert!(event.upstream_request_body_json.is_none());
            }
        }
    }
    #[tokio::test]
    async fn json_plain_text_and_unreadable_http_failures_always_include_id() {
        for response in [
            (
                StatusCode::BAD_GATEWAY,
                "upstream stream was rejected before a valid response could be delivered",
            )
                .into_response(),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(
                    json!({"error":{"type":"api_error","message":"No available upstream account"}}),
                ),
            )
                .into_response(),
            Response::builder()
                .status(502)
                .body(Body::from_stream(futures_util::stream::iter([Err::<Bytes, _>(
                    std::io::Error::other("read error"),
                )])))
                .expect("response"),
        ] {
            let response = attach(response, "llm-usage-test".into()).await;
            assert_eq!(response.headers()["x-llm-usage-id"], "llm-usage-test");
            let bytes = to_bytes(response.into_body(), 10000).await.expect("body");
            let value: Value = serde_json::from_slice(&bytes).expect("json");
            assert_eq!(value["error"]["usage_id"], "llm-usage-test");
            assert!(value["error"]["message"]
                .as_str()
                .expect("message")
                .ends_with("(usage id: llm-usage-test)"));
        }
    }
    #[tokio::test]
    async fn split_sse_failures_and_transport_eof_have_id_without_changing_success_frames() {
        for ending in [b"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"failed\"}}\n\n".as_slice(), b"", b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"bad\"}}}\n\n"] {
            let mut input = b": keepalive\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n".to_vec();
            input.extend_from_slice(ending);
            let chunks = input.chunks(7).map(|c| Ok::<_, std::io::Error>(Bytes::copy_from_slice(c))).collect::<Vec<_>>();
            let response = Response::builder().header(header::CONTENT_TYPE,"text/event-stream").body(Body::from_stream(futures_util::stream::iter(chunks))).expect("response");
            let output = attach(response, "llm-usage-test".into()).await;
            let bytes = to_bytes(output.into_body(), 10000).await.expect("body");
            let text = String::from_utf8(bytes.to_vec()).expect("utf8");
            assert!(text.starts_with(": keepalive\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"));
            assert!(text.contains("(usage id: llm-usage-test)"));
        }
    }
    #[tokio::test]
    async fn request_error_id_matches_persisted_usage_even_with_an_absolute_url() {
        #[derive(Default)]
        struct Store {
            events: parking_lot::Mutex<Vec<UsageEvent>>,
            saturated: AtomicBool,
            wait_failed: AtomicBool,
            persisted: tokio::sync::Notify,
            pause_audit: AtomicBool,
            resume_audit: tokio::sync::Notify,
        }
        impl llm_access_core::store::native::ControlStore for Store {
            async fn reserve_usage_request_wait(
                &self,
                bytes: usize,
            ) -> anyhow::Result<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>>
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                anyhow::ensure!(
                    !self.wait_failed.load(Ordering::Acquire),
                    "capacity wait timed out"
                );
                llm_access_core::store::native::ControlStore::reserve_usage_request(self, bytes)
            }
            fn reserve_usage_request(
                &self,
                _: usize,
            ) -> anyhow::Result<Option<Arc<dyn llm_access_core::store::UsageRequestLease>>>
            {
                anyhow::ensure!(!self.saturated.load(Ordering::Acquire), "writer occupied");
                Ok(None)
            }
            async fn record_anthropic_upstream_channel_usage(
                &self,
                _: &str,
                _: llm_access_core::store::AnthropicUpstreamChannelUsageDelta,
            ) -> anyhow::Result<()> {
                Ok(())
            }
            async fn authenticate_bearer_secret(
                &self,
                _: &str,
            ) -> anyhow::Result<Option<AuthenticatedKey>> {
                Ok(None)
            }
            async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
                if self.pause_audit.load(Ordering::Acquire) {
                    self.resume_audit.notified().await;
                }
                self.events.lock().push(event.clone());
                self.persisted.notify_one();
                Ok(())
            }
        }
        let store = Arc::new(Store::default());
        let context = RequestUsage::new(Method::POST, "/v1/responses".parse().expect("uri"));
        let request = axum::http::Request::new(Body::from("{}"));
        context
            .reserve(store.as_ref(), crate::usage_admission::request_body_bytes(&request))
            .await
            .expect("admitted");
        let waited = context.admission_wait_ms.load(Ordering::Acquire) as i64;
        assert!(waited >= 20);
        let recorder = RequestUsageStore {
            inner: store.clone(),
            context: context.clone(),
            key_id: "key".into(),
        };
        recorder
            .apply_usage_rollup_owned(UsageEvent {
                event_id: "old-generated-id".into(),
                key_id: "key".into(),
                endpoint: "/v1/responses".into(),
                request_url: "https://host/v1/responses".into(),
                request_method: "POST".into(),
                status_code: 502,
                timing: llm_access_core::usage::UsageTiming {
                    latency_ms: Some(100),
                    first_sse_write_ms: Some(30),
                    stream_finish_ms: Some(100),
                    request_body_read_ms: Some(2),
                    ..Default::default()
                },
                routing_diagnostics_json: Some(json!({"provider": "fixture"}).to_string()),
                ..Default::default()
            })
            .await
            .expect("record");
        context
            .record_unhandled(store.clone(), None, StatusCode::BAD_GATEWAY)
            .await;
        {
            let events = store.events.lock();
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].event_id, context.id);
            assert_eq!(events[0].timing.latency_ms, Some(100 + waited));
            assert_eq!(events[0].timing.first_sse_write_ms, Some(30 + waited));
            assert_eq!(events[0].timing.request_body_read_ms, Some(2));
            let diagnostics: Value = serde_json::from_str(
                events[0]
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("json");
            assert_eq!(diagnostics["harness"]["id"], "unavailable");
            assert_eq!(diagnostics["provider"], "fixture");
            assert_eq!(diagnostics["timing_phases_ms"]["usage_admission_wait"], waited);
        }
        // A pre-body timeout is retained with actual latency when a compact audit fits.
        store.wait_failed.store(true, Ordering::Release);
        store.pause_audit.store(true, Ordering::Release);
        let timed_out = RequestUsage::new(Method::POST, "/v1/responses".parse().expect("uri"));
        assert!(timed_out
            .reserve(store.as_ref(), crate::usage_admission::request_body_bytes(&request))
            .await
            .is_err());
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            timed_out.record_unhandled(store.clone(), None, StatusCode::SERVICE_UNAVAILABLE),
        )
        .await
        .expect("timeout response must not wait on the audit writer");
        assert_eq!(store.events.lock().len(), 1);
        store.resume_audit.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let persisted = store.persisted.notified();
                if store.events.lock().len() == 2 {
                    break;
                }
                persisted.await;
            }
        })
        .await
        .expect("audit persisted");
        {
            let events = store.events.lock();
            assert_eq!(events.len(), 2);
            assert_eq!(events[1].event_id, timed_out.id);
            assert!(events[1].timing.latency_ms.expect("latency") >= 20);
            let diagnostics: Value = serde_json::from_str(
                events[1]
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("json");
            assert!(
                diagnostics["timing_phases_ms"]["usage_admission_wait"]
                    .as_i64()
                    .expect("wait")
                    >= 20
            );
            assert_eq!(diagnostics["harness"]["id"], "unavailable");
            assert_eq!(events[1].error_class.as_deref(), Some("usage_admission_unavailable"));
        }
        // Capacity errors retain a correlation ID in the process log and must
        // not wait for the same full writer in order to return their 503.
        store.saturated.store(true, Ordering::Release);
        let rejected = RequestUsage::new(Method::POST, "/v1/responses".parse().expect("uri"));
        rejected
            .record_unhandled(store.clone(), None, StatusCode::SERVICE_UNAVAILABLE)
            .await;
        assert!(rejected.recorded.load(Ordering::Acquire));
        assert_eq!(store.events.lock().len(), 2);

        // An ingress rejection owns the full clock and no retained payload.
        let store = Arc::new(Store::default());
        let rejected = RequestUsage::new(Method::POST, "/v1/responses".parse().expect("uri"));
        let mut input = json!({"tools":[{"type":"function","name":"exec_command"}]});
        rejected.set_instruction_normalization(
            Bytes::from(input.to_string()),
            llm_access_core::client_instructions::normalize(&mut input),
            None,
            100_000,
        );
        rejected
            .record_unhandled(store.clone(), None, StatusCode::BAD_REQUEST)
            .await;
        let events = store.events.lock();
        assert_eq!(events.len(), 1);
        assert!(events[0].timing.latency_ms.expect("elapsed") < 100_000);
        assert!(events[0].client_request_body_json.is_none());
        let diagnostics: Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("audit"),
        )
        .expect("diagnostics");
        assert_eq!(diagnostics["harness"]["id"], "codex");
    }
}
