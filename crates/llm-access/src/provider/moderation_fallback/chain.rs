//! Per-invocation retry and failover across configured moderation targets.
use super::*;

const MAX_PRELUDE_BYTES: usize = 1024 * 1024;
const HEARTBEAT: Duration = Duration::from_secs(10);

struct Chain {
    continuation: Option<liftgate::Approved>,
    handoff: Option<protected::Handoff>,
    inserted: bool,
    continue_after_stream_failure: bool,
    node_attempt: u8,
    managed_index: usize,
    next_managed_route: bool,
    node_started: tokio::time::Instant,
    retry_at: Option<tokio::time::Instant>,
    terminated: bool,
    input: ModerationFallbackInput,
    targets: Vec<graph::ResolvedTarget>,
    invocation_id: String,
    next_index: usize,
    active_index: usize,
    executed_attempts: usize,
    trace: Option<ModerationFallbackTrace>,
    failures: Vec<Value>,
    last_compatible_failure: Option<(u16, String)>,
    unsupported_capability: bool,
}

impl Chain {
    fn new(mut input: ModerationFallbackInput) -> Self {
        let diagnostics: Value = input
            .usage_meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default();
        let last_compatible_failure = [
            "request_chain_previous_failure",
            "graph_previous_failure",
            "kiro_primary_failure",
        ]
        .into_iter()
        .find_map(|field| {
            let failure = &diagnostics[field];
            let status = failure["status_code"]
                .as_u64()
                .filter(|status| (400..=599).contains(status))? as u16;
            Some((status, failure["usage_event_id"].as_str()?.to_owned()))
        });
        // The resolved plan is the only routing state needed during dispatch.
        // Drop the full model catalog before cloning the per-attempt input.
        let continue_after_stream_failure = input
            .key
            .fallback
            .graph
            .take()
            .is_none_or(|graph| graph.continue_after_stream_failure);
        let targets = input.config.graph.take().unwrap_or_else(|| {
            std::iter::once(ModerationFallbackTarget {
                provider_type: input.config.provider_type.clone(),
                base_url: input.config.base_url.clone(),
                api_key: input.config.api_key.clone(),
                model: input.config.model.clone(),
            })
            .chain(std::mem::take(&mut input.config.additional_targets))
            .map(|target| graph::ResolvedTarget {
                target,
                node: None,
                managed_routes: Vec::new(),
                managed_strategy: Default::default(),
            })
            .collect()
        });
        Self {
            continuation: None,
            handoff: None,
            inserted: false,
            continue_after_stream_failure,
            node_attempt: 0,
            managed_index: 0,
            next_managed_route: false,
            node_started: tokio::time::Instant::now(),
            retry_at: None,
            terminated: false,
            input,
            targets,
            invocation_id: uuid::Uuid::new_v4().to_string(),
            next_index: 0,
            active_index: 0,
            executed_attempts: 0,
            trace: None,
            failures: Vec::new(),
            last_compatible_failure,
            unsupported_capability: false,
        }
    }

    fn terminal_failure(&self, status: u16) -> (u16, &str) {
        if self.unsupported_capability {
            if let Some((status, usage_id)) = &self.last_compatible_failure {
                return (*status, usage_id);
            }
        }
        (
            status,
            &self
                .trace
                .as_ref()
                .expect("attempt trace")
                .source_usage_event_id,
        )
    }

    fn classify_response(&mut self, response: &Response) {
        self.unsupported_capability = response
            .headers()
            .get(llm_access_managed_protocol::anthropic::error::UNSUPPORTED_CAPABILITY_HEADER)
            .is_some_and(|value| value == "tool");
    }

    fn has_next(&self) -> bool {
        !self.terminated
            && (self.retry_at.is_some()
                || self.handoff.is_some()
                || self.next_managed_route
                || self.next_index < self.targets.len())
    }

    fn prepare_group(&mut self) {
        let Some(node) = self.targets[self.next_index].node.as_ref() else {
            return;
        };
        let same_group = |other: &graph::ResolvedTarget| {
            other.node.as_ref().is_some_and(|other| {
                other.stage_id == node.stage_id && other.priority == node.priority
            })
        };
        if self.next_index > 0 && same_group(&self.targets[self.next_index - 1]) {
            return;
        }
        let count = self.targets[self.next_index..]
            .iter()
            .take_while(|target| same_group(target))
            .count();
        graph::order_group(
            &self.input.key.key_id,
            &mut self.targets[self.next_index..self.next_index + count],
        );
    }

    async fn next(&mut self) -> Response {
        let retry = self.retry_at.take();
        if let Some(at) = retry {
            tokio::time::sleep_until(at).await;
            self.node_attempt += 1;
        } else if self.handoff.take().is_some() {
            // Resume exactly the Grok route already selected before the
            // handoff. No second draw and no inherited retry or time budget.
            self.node_attempt = 0;
            self.node_started = tokio::time::Instant::now();
        } else if std::mem::take(&mut self.next_managed_route) {
            self.managed_index += 1;
            self.node_attempt = 0;
        } else {
            self.prepare_group();
            self.active_index = self.next_index;
            self.node_attempt = 0;
            self.node_started = tokio::time::Instant::now();
            self.managed_index = 0;
            graph::order_managed_routes(
                &self.input.key.key_id,
                &mut self.targets[self.active_index],
            );
        }
        if retry.is_none() && !self.inserted && self.input.liftgate.is_some() {
            let resolved = &self.targets[self.active_index];
            let target = resolved
                .managed_routes
                .get(self.managed_index)
                .map_or(&resolved.target, |r| &r.target);
            if protected::is_grok(&target.model) {
                self.handoff = protected::before_grok(&mut self.input).await;
                self.inserted = self.handoff.is_some();
                self.node_started = tokio::time::Instant::now();
            }
        }
        let resolved = self
            .handoff
            .as_ref()
            .map_or(&self.targets[self.active_index], |h| &h.target);
        let managed_route = resolved.managed_routes.get(self.managed_index);
        let target = managed_route.map_or(&resolved.target, |route| &route.target);
        let mut input = self.input.clone();
        input.usage_meta.protocol_trace =
            input.usage_meta.protocol_trace.at(self.executed_attempts);
        let mut node = resolved.node.clone();
        if let Some(node) = &mut node {
            node.deadline = node
                .policy
                .total_timeout_seconds
                .map(|seconds| self.node_started + Duration::from_secs(seconds));
            if let Some(effort) = node.policy.reasoning_effort {
                if input.key.reasoning_mode == llm_access_core::store::KeyReasoningMode::Cap {
                    input.key.reasoning_effort = input.key.reasoning_effort.min(effort);
                } else {
                    input.key.reasoning_effort = effort;
                    input.key.reasoning_mode = llm_access_core::store::KeyReasoningMode::Force;
                }
            }
            if let Some(seconds) = node.policy.headers_timeout_seconds {
                input.key.fallback.first_output_timeout_seconds = Some(seconds);
            }
            merge_routing_diagnostics_json(&mut input.usage_meta, &json!({"fallback_graph": {
                "stage_id":node.stage_id, "node_id":node.node_id, "node_name":node.name,
                "service_id":node.service_id, "requested_model":node.requested_model,
                "mapped_family":node.mapped_family,
                "allow_moderation_fallback":node.policy.allow_moderation_fallback,
                "allow_thinking_guard_fallback":node.policy.allow_thinking_guard_fallback,
                "upstream_model":target.model, "priority":node.priority, "effective_weight":node.weight,
                "managed_route": managed_route.map(|route| json!({"id":route.id, "provider":route.provider,
                    "model":route.target.model, "weight":route.weight, "strategy":resolved.managed_strategy})),
                "node_attempt": self.node_attempt + 1, "headers_timeout_seconds":node.policy.headers_timeout_seconds,
            }}).to_string());
        }
        input.config = ModerationFallbackConfig {
            content_denied: input.config.content_denied,
            stopped: input.config.stopped.clone(),
            progress: input.config.progress.clone(),
            graph: None,
            node,
            base_url: target.base_url.clone(),
            api_key: target.api_key.clone(),
            model: target.model.clone(),
            provider_type: target.provider_type.clone(),
            additional_targets:Vec::new(),
        };
        if let Some(mut chain) = input
            .usage_meta
            .routing_diagnostics_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|diag| {
                serde_json::from_value::<llm_access_core::usage::UsageRequestChain>(
                    diag["request_chain"].clone(),
                )
                .ok()
            })
        {
            chain.attempt += self.executed_attempts;
            input.usage_meta.protocol_trace = input.usage_meta.protocol_trace.at(chain.attempt);
            if let Some(progress) = &input.config.progress {
                *progress.lock() = chain.attempt;
            }
            chain.previous_usage_event_id = chain
                .attempt
                .checked_sub(1)
                .and_then(|index| chain.attempt_usage_event_ids.get(index))
                .cloned();
            merge_routing_diagnostics_json(
                &mut input.usage_meta,
                &json!({"request_chain":chain}).to_string(),
            );
        }
        self.executed_attempts += 1;
        let mut trace = new_moderation_fallback_trace(&input);
        if input
            .config
            .node
            .as_ref()
            .is_some_and(|node| node.protocol.is_some())
        {
            // External services do not produce an internal gateway Usage event.
            trace.cursor_usage_event_id.clear();
        }
        trace.invocation_id.clone_from(&self.invocation_id);
        if retry.is_none() {
            self.next_index=self.active_index+1;
        }
        merge_routing_diagnostics_json(
            &mut input.usage_meta,
            &json!({
                "moderation_fallback_chain": {
                    "attempt": self.active_index + 1 + usize::from(self.inserted && self.handoff.is_none()),
                    "target_count": self.targets.len() + usize::from(self.inserted),
                    "account_model_chain": std::iter::once(target.model.clone()).chain(input.config.additional_targets.iter().map(|target| target.model.clone())).collect::<Vec<_>>(),
                    "previous_attempts": self.failures,
                    "buffer_text_until_tool_or_terminal": false,
                    "first_output_timeout_seconds": input.key.fallback.first_output_timeout_seconds,
                    "first_output_timeout_scope": "account_upstream_http_headers",
                    "speculative_buffer_limit_bytes": MAX_PRELUDE_BYTES,
                }
            })
            .to_string(),
        );
        let admission = self
            .handoff
            .as_ref()
            .map(|h| &h.approved)
            .or(self.continuation.as_ref());
        if admission.is_none() {
            if let Some(skip) = grok_quota::skip(&input.config) {
                // Preserve the logical step and fallback policy. No provider
                // event can exist since even the internal HTTP hop is elided.
                trace.cursor_usage_event_id.clear();
                self.trace = Some(trace.clone());
                let family = resolved_protocol_family(input.provider_type, &input.endpoint);
                input.usage_meta.upstream_request = Default::default();
                merge_routing_diagnostics_json(&mut input.usage_meta, &skip.to_string());
                let mut response = fallback_preflight_failure(
                    &mut input,
                    family,
                    StatusCode::PAYMENT_REQUIRED,
                    "Grok balance depleted; skipped locally",
                    "grok_balance_skipped",
                    &trace,
                )
                .await;
                response.extensions_mut().insert(protected::NoRetry);
                return response;
            }
        }
        self.trace = Some(trace.clone());
        dispatch_fallback_attempt(input, trace, admission).await
    }

    fn failed(
        &mut self,
        status: u16,
        message: String,
        retry_after: Option<Duration>,
        retry_vetoed: bool,
    ) {
        let resolved = self
            .handoff
            .as_ref()
            .map_or(&self.targets[self.active_index], |h| &h.target);
        let managed_route = resolved.managed_routes.get(self.managed_index);
        let target = managed_route.map_or(&resolved.target, |route| &route.target);
        let trace = self.trace.as_ref().expect("attempt has trace");
        if !self.unsupported_capability {
            self.last_compatible_failure = Some((status, trace.source_usage_event_id.clone()));
        }
        self.failures.push(json!({
            "attempt": self.active_index + 1 + usize::from(self.inserted && self.handoff.is_none()),
            "provider_type": target.provider_type,
            "model": target.model,
            "status_code": status,
            "retry_vetoed": retry_vetoed,
            "unsupported_capability":self.unsupported_capability,
            "error": message.chars().take(2048).collect::<String>(),
            "source_usage_event_id": trace.source_usage_event_id,
            "provider_usage_event_id": trace.cursor_usage_event_id,
            "node_id": resolved.node.as_ref().map(|node| &node.node_id),
            "node_attempt": self.node_attempt + 1,
            "managed_route_id": managed_route.map(|route| &route.id),
        }));
        if self.input.provider_type == ProviderType::Kiro
            && !super::super::request_fallback::kiro::allows_failure(status, &message)
        {
            self.terminated = true;
            if let Some(stopped) = &self.input.config.stopped {
                stopped.store(true, std::sync::atomic::Ordering::Release);
            }
            return;
        }
        if let Some(node) = &resolved.node {
            let policy = &node.policy;
            if !retry_vetoed
                && policy.retry_statuses.contains(&status)
                && self.node_attempt < policy.retries
            {
                let multiplier =
                    if policy.exponential_backoff { 1u64 << self.node_attempt } else { 1 };
                let delay = Duration::from_millis(
                    policy.retry_delay_ms.saturating_mul(multiplier).min(60_000),
                )
                .max(retry_after.unwrap_or_default());
                let at = tokio::time::Instant::now() + delay.min(Duration::from_secs(3600));
                if delay <= Duration::from_secs(3600)
                    && policy
                        .total_timeout_seconds
                        .is_none_or(|seconds| at < self.node_started + Duration::from_secs(seconds))
                {
                    self.retry_at = Some(at);
                    return;
                }
            }
            self.terminated =
                !policy.fallback_statuses.is_empty() && !policy.fallback_statuses.contains(&status);
            if self.terminated {
                if let Some(stopped) = &self.input.config.stopped {
                    stopped.store(true, std::sync::atomic::Ordering::Release);
                }
            }
            self.next_managed_route =
                !self.terminated && self.managed_index + 1 < resolved.managed_routes.len();
        }
    }
}

pub(super) async fn dispatch(input: ModerationFallbackInput) -> Response {
    run(input, None).await
}

pub(super) async fn run(
    input: ModerationFallbackInput,
    continuation: Option<liftgate::Approved>,
) -> Response {
    let mut chain = Chain::new(input);
    chain.continuation = continuation;
    if !chain.has_next() {
        let trace = new_moderation_fallback_trace(&chain.input);
        let protocol = resolved_protocol_family(chain.input.provider_type, &chain.input.endpoint);
        return fallback_preflight_failure(
            &mut chain.input,
            protocol,
            StatusCode::SERVICE_UNAVAILABLE,
            "No fallback node accepts the original request model",
            "fallback_graph_no_matching_model",
            &trace,
        )
        .await;
    }
    loop {
        let mut response = chain.next().await;
        if response.status().is_success() {
            response_model::restore_headers(
                response.headers_mut(),
                chain.input.original_model.as_deref(),
            );
            return if is_event_stream(response.headers()) {
                streaming_chain(response, chain)
            } else {
                response
            };
        }
        if response.status().as_u16() == 499 {
            return response;
        }
        let retry_after = response_retry_after(&response);
        let retry_vetoed = response_retry_vetoed(&response);
        chain.classify_response(&response);
        let (status, message) = rejection(response).await;
        // A client disconnect is terminal. Do not spend another fallback
        // target on a request whose downstream has already gone away.
        if status == 499 || client_disconnect(&message) {
            let protocol =
                resolved_protocol_family(chain.input.provider_type, &chain.input.endpoint);
            return fallback_error_response(
                protocol,
                &chain.input.endpoint,
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
                &chain
                    .trace
                    .as_ref()
                    .expect("attempt trace")
                    .source_usage_event_id,
            );
        }
        chain.failed(status, message, retry_after, retry_vetoed);
        if !chain.has_next() {
            let (status, usage_id) = chain.terminal_failure(status);
            let protocol =
                resolved_protocol_family(chain.input.provider_type, &chain.input.endpoint);
            let mut response = fallback_error_response(
                protocol,
                &chain.input.endpoint,
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                usage_id,
            );
            if let Some(delay) = retry_after.filter(|_| !chain.unsupported_capability) {
                if let Ok(value) = delay.as_secs().to_string().parse() {
                    response.headers_mut().insert(header::RETRY_AFTER, value);
                }
            }
            return response;
        }
    }
}

fn response_retry_vetoed(response: &Response) -> bool {
    response.extensions().get::<protected::NoRetry>().is_some() || response
        .headers()
        .get("x-should-retry")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("false"))
}

fn response_retry_after(response: &Response) -> Option<Duration> {
    response
        .headers()
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value
                .parse::<u64>()
                .ok()
                .map(Duration::from_secs)
                .or_else(|| {
                    httpdate::parse_http_date(value)
                        .ok()
                        .and_then(|time| time.duration_since(std::time::SystemTime::now()).ok())
                })
        })
}

async fn rejection(response: Response) -> (u16, String) {
    let status = response.status().as_u16();
    if let Some(details) = response
        .extensions()
        .get::<llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails>(
    ) {
        return (status, details.message.clone());
    }
    let body = tokio::time::timeout(
        FALLBACK_BODY_IDLE_TIMEOUT,
        axum::body::to_bytes(response.into_body(), MAX_FALLBACK_RESPONSE_BYTES),
    )
    .await;
    let message = match body {
        Ok(Ok(body)) => serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|value| {
                value
                    .pointer("/error/message")
                    .or_else(|| value.get("message"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| String::from_utf8_lossy(&body).into_owned()),
        Ok(Err(error)) => format!("fallback error body failed: {error}"),
        Err(_) => "fallback error body timed out".to_string(),
    };
    (status, message)
}

fn terminal_error(chain: &Chain, status: u16) -> Bytes {
    let (status, usage_id) = chain.terminal_failure(status);
    let protocol = resolved_protocol_family(chain.input.provider_type, &chain.input.endpoint);
    let message = fallback_public_error(
        StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
        usage_id,
    );
    let error_type = match status {
        400 => "invalid_request_error",
        401 => "authentication_error",
        403 => "permission_error",
        429 => "rate_limit_error",
        503 => "overloaded_error",
        _ => "api_error",
    };
    let value = match protocol {
        ProtocolFamily::Anthropic => {
            json!({"type":"error","error":{"type":error_type,"message":message}})
        },
        ProtocolFamily::OpenAi => {
            json!({"type":"error","error":{"type":error_type,"message":message},"message":message,"code":error_type})
        },
    };
    Bytes::from(format!("event: error\ndata: {value}\n\n"))
}

fn streaming_chain(response: Response, mut chain: Chain) -> Response {
    let status = response.status();
    let headers = response.headers().clone();
    let body = stream! {
        let mut response = response;
        'attempt: loop {
            chain.classify_response(&response);
            let retry_vetoed = response_retry_vetoed(&response);
            let mut chunks = response.into_body().into_data_stream();
            let mut attempt = super::super::fallback_stream::Attempt::default();
            let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + HEARTBEAT, HEARTBEAT);
            let failure = loop {
                let item = tokio::select! {
                    item = chunks.next() => item,
                    _ = heartbeat.tick() => {
                        yield Ok::<Bytes, io::Error>(Bytes::from_static(b": keepalive\n\n"));
                        continue;
                    },
                };
                let Some(item) = item else {
                    if attempt.completed() { return; }
                    break (502, "Fallback stream ended before completion".to_string());
                };
                let chunk = match item {
                    Ok(chunk) => chunk,
                    Err(error) => break (502, error.to_string()),
                };
                let (events, failure) = attempt.push(&chunk);
                for mut event in events {
                    if let Some(data) = response_model::restore_json(event.data.as_bytes(), chain.input.original_model.as_deref()) {
                        event.data = String::from_utf8(data.to_vec()).expect("serialized JSON is UTF-8");
                    }
                    yield Ok(super::super::fallback_stream::encode_event(event));
                }
                if let Some(failure) = failure { break failure; }
            };
            drop(chunks);
            let (status, message) = failure;
            if status == 499 || client_disconnect(&message) { return; }
            // A stream can return HTTP 200 before the instance refuses the
            // turn. Only explicit error events can veto the protected retry.
            let retry_vetoed = retry_vetoed || (chain.handoff.is_some()
                && attempt.take_failure_event().is_some()
                && protected::session_reason(&message).is_some());
            chain.failed(status, message, None, retry_vetoed);
            if attempt.committed() || !chain.continue_after_stream_failure {
                if let Some(stopped) = &chain.input.config.stopped {
                    stopped.store(true, std::sync::atomic::Ordering::Release);
                }
                yield Ok(terminal_error(&chain, status));
                return;
            }
            while chain.has_next() {
                let mut next = Box::pin(chain.next());
                response = loop {
                    tokio::select! {
                        response = &mut next => break response,
                        _ = heartbeat.tick() => yield Ok(Bytes::from_static(b": keepalive\n\n")),
                    }
                };
                drop(next);
                if response.status().is_success() && is_event_stream(response.headers()) {
                    continue 'attempt;
                }
                let retry_after = response_retry_after(&response);
                let retry_vetoed = response_retry_vetoed(&response);
                chain.classify_response(&response);
                let (status, message) = rejection(response).await;
                let status = if (200..300).contains(&status) { 502 } else { status };
                if status == 499 || client_disconnect(&message) { return; }
                chain.failed(status, message, retry_after, retry_vetoed);
                if !chain.has_next() {
                    yield Ok(terminal_error(&chain, status));
                    return;
                }
            }
            yield Ok(terminal_error(&chain, status));
            return;
        }
    };
    build_downstream_response(status, &headers, Body::from_stream(body))
}

fn client_disconnect(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("client response stream disconnected")
        || lower.contains("downstream disconnected")
        || lower.contains("client disconnected")
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use axum::{extract::State, routing::post, Router};

    use super::{
        super::tests::{test_key, RecordingStore},
        *,
    };

    fn catalog_input() -> ModerationFallbackInput {
        let models: Vec<_> = (0..256)
            .map(|index| json!({"model":format!("model-{index}")}))
            .collect();
        let stages: Vec<_> = (0..16).map(|stage| json!({
            "id":format!("stage-{stage}"), "name":"Stage",
            "next": if stage < 15 { Some(format!("stage-{}", stage + 1)) } else { None },
            "nodes":(0..4).map(|node| json!({"id":format!("node-{stage}-{node}"),"provider_type":"cursor","models":models})).collect::<Vec<_>>()
        })).collect();
        let mut key = test_key();
        key.fallback.graph = Some(
            serde_json::from_value(
                json!({"entry":"stage-0","continue_after_stream_failure":false,"stages":stages}),
            )
            .expect("graph fixture"),
        );
        key.fallback.targets.clear();
        key.fallback
            .graph
            .as_ref()
            .expect("graph")
            .validate()
            .expect("valid graph");
        let config =
            ModerationFallbackConfig::for_key(&AdminRuntimeConfig::default(), &key, "model-0");
        let limiter = Arc::new(crate::provider::RequestLimiter::default());
        ModerationFallbackInput {
            liftgate: None,
            key,
            config,
            provider_type: ProviderType::Opencode,
            endpoint: "/v1/responses".into(),
            query: None,
            original_model: Some("model-0".into()),
            request_headers: HeaderMap::new(),
            client_body: Bytes::new(),
            body: Bytes::new(),
            capture_success_details: false,
            permit: Arc::new(
                limiter
                    .try_acquire("catalog".into(), None, None)
                    .expect("permit"),
            ),
            usage_meta: ProviderUsageMetadata::synthetic_request("POST", "/v1/responses"),
            control_store: Arc::new(RecordingStore::default()),
            review_id: String::new(),
            review_diagnostics: None,
        }
    }

    #[test]
    fn attempts_retain_only_the_resolved_plan_and_stream_policy() {
        let chain = Chain::new(catalog_input());
        assert_eq!(chain.targets.len(), 64);
        assert!(chain.input.config.graph.is_none());
        assert!(chain.input.key.fallback.graph.is_none());
        assert!(!chain.continue_after_stream_failure);
    }

    #[test]
    fn kiro_account_403_obeys_node_policy_but_content_denial_stops() {
        for (message, terminal) in
            [("invalid_api_key", false), ("content policy refusal", true), ("Forbidden", true)]
        {
            let mut input = catalog_input();
            input.provider_type = ProviderType::Kiro;
            input.key.fallback.enabled = false;
            let mut chain = Chain::new(input);
            chain.next_index = 1;
            chain.trace = Some(new_moderation_fallback_trace(&chain.input));
            let policy = &mut chain.targets[0].node.as_mut().expect("node").policy;
            policy.retries = 3;
            policy.retry_statuses = vec![403];
            policy.fallback_statuses = vec![502];
            chain.failed(403, message.into(), None, false);
            assert_eq!(chain.retry_at.is_some(), !terminal);
            assert!(!chain.next_managed_route);
            assert_eq!(chain.terminated, terminal);
            assert_eq!(chain.has_next(), !terminal);
            if !terminal {
                chain.retry_at = None;
                chain.node_attempt = 3;
                chain.failed(403, message.into(), None, false);
                assert!(chain.terminated, "fallback_statuses excludes 403");
                assert!(!chain.has_next());
            }
        }
    }

    #[tokio::test]
    async fn known_empty_local_route_skips_before_rewrite_and_omits_phantom_provider_links() {
        let mut input = catalog_input();
        input.config = ModerationFallbackConfig::from(&AdminRuntimeConfig {
            moderation_fallback_base_url: "http://127.0.0.1:6342".into(),
            moderation_fallback_api_key: "quota-route-test".into(),
            moderation_fallback_model: "grok-4.7".into(),
            ..Default::default()
        });
        let store = Arc::new(RecordingStore::default());
        input.control_store = store.clone();
        grok_quota::remember(&input.config, "snapshot", Some(60));
        // The fixture has an empty body. Reaching translation would fail.
        let mut chain = Chain::new(input);
        let response = chain.next().await;
        assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
        assert!(response_retry_vetoed(&response));
        assert!(chain
            .trace
            .as_ref()
            .expect("trace")
            .cursor_usage_event_id
            .is_empty());
        let events = store.events.lock().expect("events");
        let event = &events[0];
        assert_eq!(event.status_code, 402);
        let diag: Value =
            serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("usage"))
                .expect("valid usage");
        assert_eq!(diag["moderation_fallback"]["attempted"], false);
        assert_eq!(diag["grok_balance"]["managed_service_contacted"], false);
        assert_eq!(diag["grok_balance"]["sent_to_upstream"], false);
        assert_eq!(event.billable_tokens, 0);
    }

    #[test]
    fn upstream_veto_skips_node_retries_but_retains_next_node_policy() {
        for veto in [false, true] {
            let mut chain = Chain::new(catalog_input());
            chain.next_index = 1;
            chain.trace = Some(new_moderation_fallback_trace(&chain.input));
            let policy = &mut chain.targets[0].node.as_mut().expect("node").policy;
            policy.retries = 3;
            policy.retry_statuses = vec![503];
            policy.fallback_statuses = vec![503];
            chain.failed(503, "rejected".into(), None, veto);
            assert_eq!(chain.retry_at.is_some(), !veto);
            assert!(chain.has_next());
            assert_eq!(chain.failures[0]["retry_vetoed"], veto);
        }
    }

    #[test]
    #[ignore = "manual allocation benchmark; run with --ignored --nocapture"]
    fn benchmark_attempt_input_clone() {
        let input = catalog_input();
        let chain = Chain::new(input.clone());
        for (label, input) in [("before", &input), ("after", &chain.input)] {
            let start = std::time::Instant::now();
            for _ in 0..250 {
                std::hint::black_box(input.clone());
            }
            eprintln!(
                "attempt_input_clone {label}: 250 clones, 64 nodes / 16384 model rules, {:?}",
                start.elapsed()
            );
        }
    }

    const MODELS: [&str; 3] = ["grok-4.7", "grok-4.6", "claude-sonnet-4-6"];

    #[derive(Clone)]
    enum Reply {
        Http(u16),
        GrokBalance(&'static str),
        JsonError,
        BrokenBody,
        Success,
        EarlyError,
        LateError,
        LateKvError,
        ToolError,
        LargeTextError,
        EmptyStream,
        DelayedSuccess,
        SlowHeaders,
        ThinkingOnly,
        HeartbeatOnly,
        SlowFirstPacket,
        TextThenSlowEnd,
        IntermediateCursor,
        LargeThinking,
    }

    #[derive(Clone)]
    struct Upstream {
        replies: Vec<Reply>,
        seen: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
        responses: bool,
        streaming: bool,
    }

    fn event(kind: &str, value: Value) -> String {
        format!("event: {kind}\ndata: {value}\n\n")
    }

    async fn handler(State(state): State<Upstream>, headers: HeaderMap, body: Bytes) -> Response {
        let body: Value = serde_json::from_slice(&body).expect("valid fallback chain fixture");
        let index = MODELS
            .iter()
            .position(|m| body["model"] == *m)
            .expect("valid fallback chain fixture");
        state
            .seen
            .lock()
            .expect("lock recorded fallback attempts")
            .push((headers, body));
        let reply = &state.replies[index];
        if matches!(reply, Reply::IntermediateCursor) {
            return (StatusCode::BAD_GATEWAY, "second Cursor pool exhausted").into_response();
        }
        if matches!(reply, Reply::SlowHeaders) {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        if matches!(
            reply,
            Reply::ThinkingOnly
                | Reply::TextThenSlowEnd
                | Reply::HeartbeatOnly
                | Reply::SlowFirstPacket
        ) {
            let text_first = matches!(reply, Reply::TextThenSlowEnd);
            let heartbeat_only = matches!(reply, Reply::HeartbeatOnly);
            let slow_first = matches!(reply, Reply::SlowFirstPacket);
            let responses = state.responses;
            let frames = stream! {
                if slow_first { tokio::time::sleep(Duration::from_secs(2)).await; }
                if heartbeat_only {
                    yield Ok::<_, io::Error>(Bytes::from_static(b": upstream heartbeat\n\n"));
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                if responses {
                    yield Ok(Bytes::from(event("response.created", json!({"type":"response.created","response":{"id":"slow-response","output":[]}}))));
                    let frame = if text_first { event("response.output_text.delta", json!({"type":"response.output_text.delta","delta":"early text"})) } else { event("response.reasoning_summary_text.delta", json!({"type":"response.reasoning_summary_text.delta","delta":"thinking only"})) };
                    yield Ok(Bytes::from(frame));
                } else {
                    yield Ok(Bytes::from(event("message_start", json!({"type":"message_start","message":{"id":"slow-response","type":"message","role":"assistant","model":"grok-4.7","content":[],"usage":{"input_tokens":11}}}))));
                    yield Ok(Bytes::from(event("content_block_start", json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}))));
                    yield Ok(Bytes::from(event("content_block_delta", json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"early text"}}))));
                }
                if !slow_first && !heartbeat_only { tokio::time::sleep(Duration::from_secs(2)).await; }
                if responses {
                    yield Ok(Bytes::from(event("response.completed", json!({"type":"response.completed","response":{"id":"slow-response","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"early text"}]}],"usage":{"input_tokens":11,"output_tokens":5}}}))));
                } else {
                    yield Ok(Bytes::from(event("content_block_stop", json!({"type":"content_block_stop","index":0}))));
                    yield Ok(Bytes::from(event("message_delta", json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}))));
                    yield Ok(Bytes::from(event("message_stop", json!({"type":"message_stop"}))));
                }
            };
            return Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(frames))
                .expect("valid test fixture");
        }
        if matches!(reply, Reply::DelayedSuccess) {
            tokio::time::sleep(Duration::from_secs(31)).await;
        }
        if let Reply::GrokBalance(state) = reply {
            return Response::builder()
                .status(402)
                .header("content-type", "application/json")
                .header("x-llm-access-grok-balance", *state)
                .header("x-should-retry", "false")
                .header("retry-after", "91")
                .body(Body::from(json!({"error":{"message":"quota exhausted"}}).to_string()))
                .expect("valid balance fixture");
        }
        if let Reply::Http(status) = reply {
            return Response::builder().status(*status).header("content-type", "application/json")
                .header("retry-after", "19")
                .body(Body::from(json!({"error":{"type":"rate_limit_error","message":format!("{} exhausted", MODELS[index])}}).to_string())).expect("valid fallback chain fixture");
        }
        if matches!(reply, Reply::JsonError) {
            return Response::builder()
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"status":"failed","error":{"message":"logical failure"}}).to_string(),
                ))
                .expect("valid fallback chain fixture");
        }
        if matches!(reply, Reply::BrokenBody) {
            let broken = futures_util::stream::once(async {
                Err::<Bytes, io::Error>(io::Error::other("test body disconnected"))
            });
            return Response::builder()
                .header("content-type", "application/json")
                .body(Body::from_stream(broken))
                .expect("valid fallback chain fixture");
        }
        if !state.streaming {
            let value = if state.responses {
                json!({"id":"final","object":"response","status":"completed","model":MODELS[index],"output":[],"usage":{"input_tokens":11,"output_tokens":5}})
            } else {
                json!({"id":"final","type":"message","role":"assistant","model":MODELS[index],"content":[{"type":"text","text":"final answer"}],"stop_reason":"end_turn","usage":{"input_tokens":11,"output_tokens":5}})
            };
            return Response::builder()
                .header("content-type", "application/json")
                .body(Body::from(value.to_string()))
                .expect("valid fallback chain fixture");
        }
        let mut frames = if state.responses {
            event(
                "response.created",
                json!({"type":"response.created","response":{"id":format!("attempt-{index}"),"output":[]}}),
            )
        } else {
            event(
                "message_start",
                json!({"type":"message_start","message":{"id":format!("attempt-{index}"),"content":[],"usage":{"input_tokens":11}}}),
            )
        };
        if matches!(reply, Reply::LargeThinking) {
            frames += &event(
                "response.reasoning_summary_text.delta",
                json!({"type":"response.reasoning_summary_text.delta","delta":"x".repeat(MAX_PRELUDE_BYTES)}),
            );
        }
        if matches!(
            reply,
            Reply::Success
                | Reply::LateError
                | Reply::LateKvError
                | Reply::ToolError
                | Reply::LargeTextError
        ) {
            frames += &if state.responses {
                event(
                    "response.output_text.delta",
                    json!({"type":"response.output_text.delta","delta":"final answer"}),
                )
            } else {
                event(
                    "content_block_delta",
                    json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"final answer"}}),
                )
            };
        }
        if matches!(reply, Reply::ToolError) {
            frames += &if state.responses {
                event(
                    "response.output_item.added",
                    json!({"type":"response.output_item.added","item":{"type":"function_call","call_id":"call-1","name":"tool","arguments":"{}"}}),
                )
            } else {
                event(
                    "content_block_start",
                    json!({"type":"content_block_start","content_block":{"type":"tool_use","id":"call-1","name":"tool","input":{}}}),
                )
            };
        }
        if matches!(reply, Reply::LargeTextError) {
            frames += &if state.responses {
                event(
                    "response.output_text.delta",
                    json!({"type":"response.output_text.delta","delta":"x".repeat(MAX_PRELUDE_BYTES)}),
                )
            } else {
                event(
                    "content_block_delta",
                    json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"x".repeat(MAX_PRELUDE_BYTES)}}),
                )
            };
        }
        if matches!(
            reply,
            Reply::EarlyError
                | Reply::LateError
                | Reply::LateKvError
                | Reply::ToolError
                | Reply::LargeTextError
        ) {
            let (code, kind, message) = if matches!(reply, Reply::LateKvError) {
                (
                    "invalid_request",
                    "invalid_request_error",
                    "Cursor error 413: Cursor KV blob store limit exceeded (blob=5868010 bytes, \
                     blobs=244, total=67784784 bytes)",
                )
            } else {
                ("rate_limit_exceeded", "rate_limit_error", "stream quota exhausted")
            };
            frames += &if state.responses {
                event(
                    "response.failed",
                    json!({"type":"response.failed","response":{"error":{"code":code,"message":message},"usage":{"input_tokens":11,"output_tokens":2}}}),
                )
            } else {
                event("error", json!({"type":"error","error":{"type":kind,"message":message}}))
            };
        } else if matches!(reply, Reply::Success) {
            frames += &if state.responses {
                event(
                    "response.completed",
                    json!({"type":"response.completed","response":{"id":"final","model":MODELS[index],"output":[],"usage":{"input_tokens":11,"output_tokens":5}}}),
                )
            } else {
                event("message_delta", json!({"type":"message_delta","usage":{"output_tokens":5}}))
                    + &event("message_stop", json!({"type":"message_stop"}))
            };
        }
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(futures_util::stream::iter(
                frames
                    .split_inclusive("\n\n")
                    .map(|frame| Ok::<_, io::Error>(Bytes::copy_from_slice(frame.as_bytes())))
                    .collect::<Vec<_>>(),
            )))
            .expect("valid fallback chain fixture")
    }

    async fn exercise(
        replies: Vec<Reply>,
        responses: bool,
        streaming: bool,
    ) -> (StatusCode, HeaderMap, String, Vec<Value>, Vec<UsageEvent>) {
        exercise_mode(replies, responses, streaming, true).await
    }

    async fn exercise_mode(
        replies: Vec<Reply>,
        responses: bool,
        streaming: bool,
        consume: bool,
    ) -> (StatusCode, HeaderMap, String, Vec<Value>, Vec<UsageEvent>) {
        exercise_route(replies, responses, streaming, consume, false).await
    }

    async fn exercise_route(
        replies: Vec<Reply>,
        responses: bool,
        streaming: bool,
        consume: bool,
        key_route: bool,
    ) -> (StatusCode, HeaderMap, String, Vec<Value>, Vec<UsageEvent>) {
        let short_deadline = replies.iter().any(|reply| {
            matches!(
                reply,
                Reply::SlowHeaders
                    | Reply::ThinkingOnly
                    | Reply::TextThenSlowEnd
                    | Reply::HeartbeatOnly
                    | Reply::SlowFirstPacket
            )
        });
        let seen = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("valid fallback chain fixture");
        let url =
            format!("http://{}", listener.local_addr().expect("valid fallback chain fixture"));
        let state = Upstream {
            replies,
            seen: seen.clone(),
            responses,
            streaming,
        };
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/v1/responses", post(handler))
                    .route("/v1/messages", post(handler))
                    .with_state(state),
            )
            .await
            .expect("valid fallback chain fixture");
        });
        let store = Arc::new(RecordingStore::default());
        let limiter = Arc::new(crate::provider::RequestLimiter::default());
        let permit = limiter
            .try_acquire("chain".into(), None, None)
            .expect("valid fallback chain fixture");
        let endpoint = if responses {
            "/v1/responses"
        } else {
            "/v1/messages"
        };
        let body = Bytes::from(json!({"model":"original","stream":streaming,"input":"hello","messages":[{"role":"user","content":"hello"}]}).to_string());
        let config = AdminRuntimeConfig {
            moderation_fallback_base_url: url.clone(),
            moderation_fallback_api_key: "first-secret".into(),
            moderation_fallback_additional_targets: MODELS[1..]
                .iter()
                .enumerate()
                .map(|(index, model)| ModerationFallbackTarget {
                    provider_type:"cursor".into(),
                    base_url: url.clone(),
                    api_key: format!("secondary-secret-{index}"),
                    model: (*model).into(),
                })
                .collect(),
            ..Default::default()
        };
        let mut key = test_key();
        key.fallback.enabled = key_route;
        if short_deadline {
            key.fallback.first_output_timeout_seconds = Some(1);
        }
        let response = dispatch(ModerationFallbackInput {
            liftgate: None,
            key,
            provider_type: if responses { ProviderType::Opencode } else { ProviderType::Kiro },
            endpoint: endpoint.into(),
            query: None,
            original_model: Some("original".into()),
            request_headers: HeaderMap::new(),
            client_body: body.clone(),
            body: body.clone(),
            config: ModerationFallbackConfig::from(&config),
            capture_success_details: false,
            permit: Arc::new(permit),
            usage_meta: ProviderUsageMetadata::synthetic_request("POST", endpoint)
                .with_request_body(&body, 1),
            control_store: store.clone(),
            review_id: "blocked-review".into(),
            review_diagnostics: None,
        })
        .await;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = if consume {
            axum::body::to_bytes(response.into_body(), MAX_FALLBACK_RESPONSE_BYTES)
                .await
                .expect("valid fallback chain fixture")
        } else {
            drop(response);
            Bytes::new()
        };
        let requests = seen
            .lock()
            .expect("lock recorded fallback attempts")
            .clone();
        tokio::time::timeout(Duration::from_secs(2), async {
            while store
                .events
                .lock()
                .expect("lock recorded fallback attempts")
                .len()
                < requests.len()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("valid fallback chain fixture");
        let events = store
            .events
            .lock()
            .expect("lock recorded fallback attempts")
            .clone();
        let mut invocation = None;
        let mut ids = std::collections::HashSet::new();
        for (headers, body) in &requests {
            let index = MODELS
                .iter()
                .position(|model| body["model"] == *model)
                .expect("fixture model");
            let secret = if index == 0 {
                "Bearer first-secret".to_owned()
            } else {
                format!("Bearer secondary-secret-{}",index-1)
            };
            assert_eq!(headers[header::AUTHORIZATION], secret);
            if key_route {
                assert_eq!(
                    headers["x-llm-access-upstream-headers-timeout-ms"],
                    if short_deadline { "1000" } else { "10000" }
                );
            }
            let current = headers[MODERATION_FALLBACK_INVOCATION_HEADER]
                .to_str()
                .expect("valid fallback chain fixture");
            if let Some(expected) = invocation {
                assert_eq!(current, expected);
            } else {
                invocation = Some(current);
            }
            let source = headers[MODERATION_FALLBACK_SOURCE_USAGE_HEADER]
                .to_str()
                .expect("valid fallback chain fixture");
            assert!(ids.insert(source));
            assert!(events.iter().any(|e| e.event_id == source));
        }
        server.abort();
        (
            status,
            headers,
            String::from_utf8(bytes.to_vec()).expect("valid fallback chain fixture"),
            requests.into_iter().map(|(_, body)| body).collect(),
            events,
        )
    }

    #[tokio::test]
    async fn account_header_budget_does_not_cancel_the_whole_pool() {
        let started = std::time::Instant::now();
        let (status, _, _, seen, events) = exercise_route(
            vec![Reply::SlowHeaders, Reply::Success, Reply::Success],
            true,
            false,
            true,
            true,
        )
        .await;
        assert!(started.elapsed() >= Duration::from_secs(2));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(seen.len(), 1);
        assert_eq!(events.len(), 1);
    }

    #[tokio::test]
    async fn headers_received_disarms_deadline_for_streamed_and_buffered_generation() {
        for responses in [false, true] {
            for streaming in [false, true] {
                for reply in [
                    Reply::SlowFirstPacket,
                    Reply::ThinkingOnly,
                    Reply::TextThenSlowEnd,
                    Reply::HeartbeatOnly,
                ] {
                    let (status, headers, body, requests, events) = exercise_route(
                        vec![reply, Reply::Success, Reply::Success],
                        responses,
                        streaming,
                        true,
                        true,
                    )
                    .await;
                    assert_eq!(status, StatusCode::OK);
                    assert_eq!(
                        requests.len(),
                        1,
                        "received headers must disarm the generation deadline"
                    );
                    assert!(body.contains("slow-response"));
                    if !streaming {
                        assert_eq!(requests[0]["stream"], true, "observe HTTP headers internally");
                        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
                        for event in &events {
                            let diagnostics: Value = serde_json::from_str(
                                event
                                    .routing_diagnostics_json
                                    .as_deref()
                                    .expect("chain diagnostics"),
                            )
                            .expect("JSON diagnostics");
                            assert_eq!(
                                diagnostics["moderation_fallback_chain"]
                                    ["first_output_timeout_scope"],
                                "account_upstream_http_headers"
                            );
                            assert_eq!(
                                diagnostics["moderation_fallback_chain"]
                                    ["internal_stream_for_headers"],
                                true
                            );
                            assert!(diagnostics["moderation_fallback_chain"]["previous_attempts"]
                                .is_array());
                        }
                        let value: Value = serde_json::from_str(&body).expect("buffered contract");
                        assert_eq!(value["usage"]["output_tokens"], 5);
                        assert!(
                            value["status"] == "completed" || value["stop_reason"] == "end_turn"
                        );
                    }
                    assert!(events.iter().all(|event| event.status_code == 200));
                }
            }
        }
    }


    #[tokio::test]
    async fn large_reasoning_streams_without_a_prelude_limit_or_fallback() {
        let (_, _, body, seen, _) = exercise_route(
            vec![Reply::LargeThinking, Reply::Success, Reply::Success],
            true,
            true,
            true,
            true,
        )
        .await;
        assert_eq!(seen.len(), 1);
        assert!(body.contains("attempt-0"));
        assert!(body.contains("response.reasoning_summary_text.delta"));
        assert!(!body.contains("response.completed"));
        assert!(body.contains("event: error"), "unterminated reasoning is a failure");
    }

    #[tokio::test]
    async fn exhausted_cursor_pool_tries_the_next_configured_cursor_model() {
        let (_, _, body, seen, _) = exercise_route(
            vec![Reply::Http(504), Reply::IntermediateCursor, Reply::Success],
            true,
            true,
            true,
            true,
        )
        .await;
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[1]["model"], MODELS[1]);
        assert_eq!(seen[2]["model"], MODELS[2]);
        assert!(!body.contains("slow-response"));
        assert!(body.contains("response.completed"));
    }

    #[tokio::test]
    async fn text_commits_before_deadline_and_keeps_the_stream_open() {
        for replies in [vec![Reply::TextThenSlowEnd, Reply::Success, Reply::Success], vec![
            Reply::Http(429),
            Reply::ThinkingOnly,
            Reply::Success,
        ]] {
            let (_, _, body, seen, _) = exercise_route(replies, true, true, true, true).await;
            assert!(body.contains("slow-response"));
            assert!(seen.len() <= 2);
            assert!(body.contains("response.completed"));
        }
    }


    #[tokio::test]
    async fn http_quota_and_provider_errors_visit_targets_in_order() {
        for responses in [false, true] {
            for successful in 0..3 {
                let replies = (0..3)
                    .map(
                        |index| if index == successful { Reply::Success } else { Reply::Http(429) },
                    )
                    .collect();
                let (status, _, _, seen, events) = exercise(replies, responses, false).await;
                assert_eq!(status, StatusCode::OK);
                assert_eq!(
                    seen.iter()
                        .map(|body| body["model"]
                            .as_str()
                            .expect("valid fallback chain fixture"))
                        .collect::<Vec<_>>(),
                    MODELS[..=successful]
                );
                let success = events
                    .iter()
                    .find(|e| e.status_code == 200)
                    .expect("valid fallback chain fixture");
                assert_eq!(success.mapped_model.as_deref(), Some(MODELS[successful]));
                assert_eq!(
                    success.account_name.as_deref(),
                    Some("moderation-fallback/cursor")
                );
                assert_eq!(success.input_uncached_tokens, 11);
                assert_eq!(success.output_tokens, 5);
                assert!(events
                    .iter()
                    .filter(|e| e.status_code != 200)
                    .all(|e| e.billable_tokens == 0));
                let diag: Value = serde_json::from_str(
                    success
                        .routing_diagnostics_json
                        .as_ref()
                        .expect("valid fallback chain fixture"),
                )
                .expect("valid fallback chain fixture");
                assert_eq!(diag["moderation_fallback_chain"]["attempt"], successful + 1);
                assert_eq!(
                    diag["moderation_fallback_chain"]["previous_attempts"]
                        .as_array()
                        .expect("valid fallback chain fixture")
                        .len(),
                    successful
                );
            }
        }
    }

    #[tokio::test]
    async fn exhausted_grok_uses_next_target_without_sleep_or_false_upstream_usage() {
        for (state, sent) in
            [("exhausted", true), ("cached", false), ("checking", false), ("snapshot", false)]
        {
            let (status, headers, _, seen, events) = tokio::time::timeout(
                Duration::from_secs(5),
                exercise(
                    vec![Reply::GrokBalance(state), Reply::Success, Reply::Success],
                    false,
                    false,
                ),
            )
            .await
            .expect("fallback must not wait through the account cooldown");
            assert_eq!(status, StatusCode::OK);
            assert_eq!(seen.len(), 2);
            assert!(!headers.contains_key("x-llm-access-grok-balance"));
            assert_eq!(events[0].status_code, 402);
            let diag: Value = serde_json::from_str(
                events[0]
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("routing diagnostics"),
            )
            .expect("valid fixture JSON");
            assert_eq!(diag["grok_balance"]["state"], state);
            assert_eq!(diag["grok_balance"]["sent_to_upstream"], sent);
            assert_eq!(diag["grok_balance"]["retry_after_seconds"], 91);
            assert_eq!(events[0].billable_tokens, 0);
            assert_eq!(events[1].status_code, 200);
        }
    }

    #[tokio::test]
    async fn payment_required_quota_also_advances_to_the_next_target() {
        for responses in [false, true] {
            let (status, _, _, seen, events) =
                exercise(vec![Reply::Http(402), Reply::Success, Reply::Success], responses, false)
                    .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[1]["model"], MODELS[1]);
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].status_code, 402);
        }
    }

    #[tokio::test]
    async fn all_failed_retains_private_error_and_exposes_usage_id_and_retry_after() {
        for responses in [false, true] {
            let (status, headers, body, seen, events) = exercise(
                vec![Reply::Http(503), Reply::Http(429), Reply::Http(402)],
                responses,
                false,
            )
            .await;
            assert_eq!(status.as_u16(), 402);
            assert_eq!(headers["retry-after"], "19");
            assert_eq!(seen.len(), 3);
            assert_eq!(events.len(), 3);
            let last = events.last().expect("last attempt usage");
            assert!(!body.contains("claude-sonnet-4-6"));
            assert!(body.contains(&last.event_id));
            assert_eq!(headers["x-llm-usage-id"], last.event_id);
            assert!(last
                .error_message
                .as_deref()
                .expect("last failed fallback records an error")
                .contains("claude-sonnet-4-6 exhausted"));
            assert!(last.full_request_json.is_some());
        }
    }

    #[tokio::test]
    async fn logical_json_failure_also_advances_the_chain() {
        let (_, _, _, seen, events) =
            exercise(vec![Reply::JsonError, Reply::Success, Reply::Success], true, false).await;
        assert_eq!(seen.len(), 2);
        assert!(events.iter().any(|e| e.status_code == 502));
    }

    #[tokio::test]
    async fn transport_failure_continues_and_client_disconnect_does_not() {
        let (_, _, _, seen, events) =
            exercise(vec![Reply::BrokenBody, Reply::Success, Reply::Success], true, false).await;
        assert_eq!(seen.len(), 2);
        assert!(events.iter().any(|e| e.status_code == 502));
        let (_, _, _, seen, events) = exercise_mode(
            vec![Reply::EarlyError, Reply::Success, Reply::Success],
            true,
            true,
            false,
        )
        .await;
        assert_eq!(seen.len(), 1);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, 499);
    }

    #[tokio::test]
    async fn local_transport_failure_is_private_and_correlated_to_usage() {
        for responses in [false, true] {
            let (status, headers, body, _, events) = exercise(
                vec![Reply::Http(503), Reply::Http(429), Reply::BrokenBody],
                responses,
                false,
            )
            .await;
            let last = events.last().expect("failed transport usage");
            assert_eq!(status, StatusCode::BAD_GATEWAY);
            assert_eq!(headers["x-llm-usage-id"], last.event_id);
            assert!(body.contains(&last.event_id));
            assert!(!body.contains("http://"));
            assert!(!body.contains("moderation fallback"));
            assert!(last
                .error_message
                .as_ref()
                .is_some_and(|error| !error.is_empty()));
            assert!(last.full_request_json.is_some());
        }
    }

    #[tokio::test]
    async fn early_stream_failure_discards_prelude_and_survives_next_http_failure() {
        for responses in [false, true] {
            let (_, _, body, seen, events) = exercise(
                vec![Reply::EarlyError, Reply::Http(429), Reply::Success],
                responses,
                true,
            )
            .await;
            assert_eq!(seen.len(), 3);
            assert!(body.contains("final answer"));
            assert!(!body.contains("attempt-0"));
            assert!(!body.contains("quota exhausted"));
            let failed = events
                .iter()
                .find(|e| e.mapped_model.as_deref() == Some(MODELS[0]))
                .expect("valid fallback chain fixture");
            assert_eq!(failed.status_code, 502);
            assert_eq!(failed.stream.downstream_disconnect, Some(false));
            assert!(failed
                .response_body
                .as_deref()
                .expect("valid fallback chain fixture")
                .contains("quota exhausted"));
            assert_eq!(failed.input_uncached_tokens, 11);
        }
    }

    #[tokio::test]
    async fn late_failure_terminates_the_committed_model() {
        for responses in [false, true] {
            let (_, _, body, seen, events) =
                exercise(vec![Reply::LateError, Reply::Success, Reply::Success], responses, true)
                    .await;
            assert_eq!(seen.len(), 1);
            assert_eq!(events.len(), 1);
            assert!(body.contains("final answer"));
            assert!(body.contains("event: error"));
            assert!(!body.contains("response.completed") && !body.contains("message_stop"));
            assert_eq!(events[0].status_code, 502);
        }
    }

    #[tokio::test]
    async fn independent_chain_never_retries_after_text_or_tools() {
        for responses in [false, true] {
            for first in [Reply::LateKvError, Reply::ToolError, Reply::LargeTextError] {
                let (_, _, body, seen, events) = exercise_route(
                    vec![first, Reply::Success, Reply::Success],
                    responses,
                    true,
                    true,
                    true,
                )
                .await;
                assert_eq!(seen.len(), 1, "output commits the selected node");
                assert_eq!(events.len(), 1);
                assert!(body.contains("final answer"));
                let diagnostics: Value = serde_json::from_str(
                    events[0]
                        .routing_diagnostics_json
                        .as_ref()
                        .expect("valid test fixture"),
                )
                .expect("valid test fixture");
                assert_eq!(
                    diagnostics["moderation_fallback_chain"]["buffer_text_until_tool_or_terminal"],
                    false
                );
            }
        }
    }

    #[tokio::test]
    async fn stream_without_output_or_terminal_event_moves_to_next_model() {
        for responses in [false, true] {
            let (_, _, body, seen, _) =
                exercise(vec![Reply::EmptyStream, Reply::Success, Reply::Success], responses, true)
                    .await;
            assert_eq!(seen.len(), 2);
            assert!(body.contains("final answer"));
            assert!(!body.contains("attempt-0"));
        }
    }

    #[tokio::test]
    async fn final_error_after_streaming_started_remains_a_protocol_error() {
        for responses in [false, true] {
            let (_, _, body, seen, events) = exercise(
                vec![Reply::EarlyError, Reply::Http(429), Reply::Http(503)],
                responses,
                true,
            )
            .await;
            assert_eq!(seen.len(), 3);
            assert!(body.contains("event: error"));
            assert!(!body.contains("claude-sonnet-4-6 exhausted"));
            let last = events.last().expect("last stream fallback usage");
            assert!(body.contains(&last.event_id));
            assert!(!body.contains("attempt-0"));
            let (_, _, body, seen, events) = exercise(
                vec![Reply::Http(503), Reply::Http(429), Reply::EmptyStream],
                responses,
                true,
            )
            .await;
            assert_eq!(seen.len(), 3);
            assert!(body.contains("event: error"));
            assert!(!body.contains("ended before output"));
            let last = events.last().expect("last stream fallback usage");
            assert!(body.contains(&last.event_id));
        }
    }
    #[tokio::test]
    async fn channel_retries_can_finish_after_the_previous_outer_headers_deadline() {
        let (status, _, body, seen, events) =
            exercise(vec![Reply::DelayedSuccess, Reply::Success, Reply::Success], true, false)
                .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(serde_json::from_str::<Value>(&body).expect("JSON")["model"], "original");
        assert_eq!(seen.len(), 1, "must not advance while the channel is still retrying");
        assert_eq!(events.len(), 1);
    }
}
