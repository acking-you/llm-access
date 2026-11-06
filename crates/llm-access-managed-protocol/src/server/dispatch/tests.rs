use std::{
    collections::HashMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use axum::response::IntoResponse;
use llm_access_core::{store::ManagedAccountProvider, usage::ModerationFallbackTrace};

use super::*;
fn classify(event: &SseEvent) -> SsePreludeDecision {
    super::classify_sse_prelude(event, Default::default())
}

use crate::{
    monitor::{EndpointKind, MonitorHandle, RequestStatus},
    provider::{
        ClaudeCodeAgentHeaders, ManagedAccountPool, ManagedAccountPoolError, ManagedCredential,
        ManagedRequestContext, ManagedRequestLease, ManagedRequestMetadata, ManagedRouteMetadata,
    },
    server::telemetry::{RequestMonitorGuard, monitor_response_body},
};

struct Lease(Arc<AtomicUsize>);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Pool {
    catalogs: HashMap<String, Arc<[String]>>,
    active_leases: Arc<AtomicUsize>,
}

#[async_trait]
impl ManagedAccountPool for Pool {
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        let name = match upstream {
            ManagedAccountProvider::Cursor => "cursor-a",
            ManagedAccountProvider::Grok => "grok-a",
            ManagedAccountProvider::GrokBot => "grok-bot-a",
            ManagedAccountProvider::Antigravity => "antigravity-a",
            ManagedAccountProvider::Opencode => "opencode-a",
        };
        vec![ManagedCredential {
            selected_team_id: None,
            upstream,
            account_name: name.into(),
            access_token: "fixture".into(),
            refresh_token: None,
            api_key: None,
            grok_bot_inference_renewal_credential: None,
            expires_at_ms: None,
            issuer: None,
            client_id: None,
            proxy: None,
        }]
    }
    fn model_catalog(&self, name: &str) -> Option<Arc<[String]>> {
        self.catalogs.get(name).cloned()
    }
    fn try_acquire(
        &self,
        _: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        assert_eq!(
            self.active_leases.fetch_add(1, Ordering::SeqCst),
            0,
            "previous account permit must be released"
        );
        Ok(Arc::new(Lease(Arc::clone(&self.active_leases))))
    }
    async fn refresh(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
        panic!("test dispatch does not refresh credentials")
    }
}

fn managed(catalogs: &[(&str, &[&str])]) -> (ManagedRequestContext, Arc<AtomicUsize>) {
    let active_leases = Arc::new(AtomicUsize::new(0));
    let pool = Pool {
        catalogs: catalogs
            .iter()
            .map(|(account, ids)| {
                (
                    account.to_string(),
                    ids.iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                        .into(),
                )
            })
            .collect(),
        active_leases: Arc::clone(&active_leases),
    };
    let context = ManagedRequestContext::new(
        ManagedRouteMetadata {
            key_id: "fallback-key".into(),
            key_name: "fixture".into(),
            account_group_id_at_event: Some("authorized-group".into()),
            route_strategy_at_event: "auto".into(),
            moderation_enabled: false,
        },
        ManagedRequestMetadata {
            moderation_fallback: Some(ModerationFallbackTrace {
                request_chain: None,
                trigger: "moderation".into(),
                invocation_id: "invoke".into(),
                source_usage_event_id: "source-usage".into(),
                cursor_usage_event_id: "inner-usage".into(),
                review_id: "review-id".into(),
                source_key_id: "source-key".into(),
                source_provider: "codex".into(),
            }),
            ..Default::default()
        },
        Arc::new(pool),
        Arc::new(()),
    )
    .with_model("grok-4.6", None);
    (context, active_leases)
}

fn both() -> (ManagedRequestContext, Arc<AtomicUsize>) {
    managed(&[("cursor-a", &["grok-4.6"]), ("grok-a", &["grok-4.6"])])
}

#[derive(Debug)]
struct Call {
    provider: String,
    body: Value,
    session: Option<String>,
    review: Option<String>,
}

struct Stub {
    name: &'static str,
    native_reasoning_prefixes: &'static [&'static str],
    reply: Mutex<Option<Response>>,
    calls: Arc<Mutex<Vec<Call>>>,
}

impl Stub {
    fn provider(
        name: &'static str,
        reply: Response,
        calls: &Arc<Mutex<Vec<Call>>>,
    ) -> Arc<dyn Provider> {
        Arc::new(Self {
            name,
            native_reasoning_prefixes: &[],
            reply: Mutex::new(Some(reply)),
            calls: Arc::clone(calls),
        })
    }
    fn respond(&self, value: Value, ctx: RequestContext) -> Response {
        let managed = ctx.managed_context.as_ref().unwrap();
        let upstream = match self.name {
            "cursor" => ManagedAccountProvider::Cursor,
            "grok_bot" => ManagedAccountProvider::GrokBot,
            _ => ManagedAccountProvider::Grok,
        };
        let selected = managed
            .select_initial(managed.candidates(upstream).into_iter().next().unwrap())
            .unwrap();
        assert_eq!(
            selected.credential.upstream, upstream,
            "must never reuse the other transport's credential"
        );
        if let Some(monitor) = &ctx.monitor {
            monitor.account_selected(&ctx.req_id, &selected.credential.account_name);
            monitor.model_resolved(&ctx.req_id, format!("{}-wire-model", self.name));
        }
        self.calls.lock().unwrap().push(Call {
            provider: self.name.into(),
            body: value,
            session: ctx.session_id.clone(),
            review: managed
                .request_metadata
                .moderation_fallback
                .as_ref()
                .map(|trace| trace.review_id.clone()),
        });
        self.reply
            .lock()
            .unwrap()
            .take()
            .expect("a transport must be attempted only once")
    }
}

#[async_trait]
impl Provider for Stub {
    fn name(&self) -> &'static str {
        self.name
    }
    fn supported_models(&self) -> Vec<String> {
        vec!["grok-4.6".into()]
    }
    fn native_reasoning_prefixes(&self) -> &'static [&'static str] {
        self.native_reasoning_prefixes
    }
    async fn handle_messages(&self, body: MessagesRequest, ctx: RequestContext) -> Response {
        self.respond(serde_json::to_value(body).unwrap(), ctx)
    }
    async fn handle_count_tokens(&self, _: MessagesRequest, _: RequestContext) -> Response {
        panic!("not a model invocation")
    }
    async fn handle_responses(
        &self,
        body: Value,
        _: String,
        ctx: RequestContext,
        _: HeaderMap,
    ) -> Response {
        self.respond(body, ctx)
    }
}

fn sse(chunks: Vec<Bytes>) -> Response {
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from_stream(futures_util::stream::iter(
            chunks.into_iter().map(Ok::<_, std::io::Error>),
        )))
        .unwrap()
}

fn event(value: Value) -> Bytes {
    Bytes::from(format!("event: {}\ndata: {value}\n\n", value["type"].as_str().unwrap()))
}

fn request(responses: bool) -> ProviderRequest {
    if responses {
        ProviderRequest::Responses {
            body: json!({"model":"grok-4.6","stream":true,"input":[{"role":"user","content":"hello"}]}),
            headers: HeaderMap::new(),
        }
    } else {
        ProviderRequest::Messages(serde_json::from_value(json!({"model":"grok-4.6","stream":true,"max_tokens":128,"messages":[{"role":"user","content":"hello"}]})).unwrap())
    }
}

fn context(
    managed: ManagedRequestContext,
    provider: &str,
    monitor: MonitorHandle,
) -> RequestContext {
    monitor.request_started("request", Some("same-session".into()), EndpointKind::Messages);
    monitor.managed_context_resolved("request", &managed);
    monitor.provider_selected("request", provider, "grok-4.6", None);
    RequestContext {
        req_id: "request".into(),
        client_request_id: Some("same-operation".into()),
        stainless_helper: None,
        session_id: Some("same-session".into()),
        provider: provider.into(),
        monitor: Some(monitor),
        managed_context: Some(managed),
        claude_code: ClaudeCodeAgentHeaders::default(),
        hold_http_until_live_open: false,
    }
}

#[tokio::test]
async fn messages_history_conversion_requires_trusted_fallback_and_keeps_native_replay() {
    for trusted in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (mut managed, _) = both();
        if !trusted {
            managed.request_metadata.moderation_fallback = None;
        }
        let (monitor, _) = MonitorHandle::with_completion_channel();
        let provider = Stub {
            name: "grok",
            native_reasoning_prefixes: &["fixture_native:"],
            reply: Mutex::new(Some(StatusCode::OK.into_response())),
            calls: calls.clone(),
        };
        let body = json!({"model":"grok-4.6", "messages":[
            {"role":"assistant", "content":[
                {"type":"thinking", "thinking":"foreign readable context", "signature":"cursor-proxy"},
                {"type":"redacted_thinking", "data":"fixture_native:owned"}
            ]},
            {"role":"user", "content":"continue"}
        ]});
        let request = ProviderRequest::Messages(serde_json::from_value(body.clone()).unwrap());
        let response = request
            .clone()
            .call(&provider, "grok-4.6", context(managed, "grok", monitor))
            .await;
        assert_eq!(response.status(), 200);
        let calls = calls.lock().unwrap();
        assert_eq!(calls[0].body["messages"][0]["content"][1], body["messages"][0]["content"][1]);
        assert_eq!(
            calls[0].body["messages"][0]["content"][0],
            if trusted {
                json!({"type":"text", "text":"foreign readable context"})
            } else {
                body["messages"][0]["content"][0].clone()
            }
        );
        let ProviderRequest::Messages(original) = request else { unreachable!() };
        assert_eq!(
            original.messages[0].content, body["messages"][0]["content"],
            "one destination must not alter the next destination's native history"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn heartbeats_never_split_sse_strings_or_escapes_after_commit() {
    for newline in ["\n", "\r\n", "\r"] {
        for escape_split in [false, true] {
            let first = event(json!({"type":"response.output_text.delta","delta":"committed"}));
            let payload = json!({"type":"response.output_text.delta","delta":format!("{}\\tail\"end", "x".repeat(32 * 1024))});
            let wire = format!(
                "event: response.output_text.delta{newline}data: {payload}{newline}{newline}"
            );
            let split = if escape_split { wire.find("\\\\tail").unwrap() + 1 } else { 24576 };
            let (tx, mut rx) = mpsc::channel(1);
            let upstream = Body::from_stream(futures_util::stream::unfold(
                (
                    vec![
                        first,
                        Bytes::copy_from_slice(&wire.as_bytes()[..split]),
                        Bytes::copy_from_slice(&wire.as_bytes()[split..]),
                    ]
                    .into_iter(),
                    0,
                ),
                |(mut chunks, index)| async move {
                    if index == 2 {
                        tokio::time::sleep(HEARTBEAT * 2).await;
                    }
                    chunks
                        .next()
                        .map(|chunk| (Ok::<_, std::io::Error>(chunk), (chunks, index + 1)))
                },
            ));
            let (managed, _) = both();
            let (monitor, _) = MonitorHandle::with_completion_channel();
            let state = Dispatch {
                account_models: None,
                active: Stub::provider(
                    "grok",
                    Response::new(Body::empty()),
                    &Arc::new(Mutex::new(Vec::new())),
                ),
                error_policy: Default::default(),
                recovery_target: None,
                fallback: Default::default(),
                model: "grok-4.6".into(),
                context: context(managed, "grok", monitor),
                request: request(true),
            };
            let pump_task = tokio::spawn(async move { pump(&tx, upstream, state).await });
            let mut decoder = SseDecoder::default();
            let mut events = Vec::new();
            while let Some(chunk) = rx.recv().await {
                events.extend(decoder.push(&chunk.unwrap()).unwrap());
            }
            pump_task.await.unwrap();
            decoder.finish().unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(serde_json::from_str::<Value>(&events[1].data).unwrap(), payload);
        }
    }
}

#[tokio::test]
async fn http_rejections_switch_both_directions_and_preserve_payload_trace_and_leases() {
    for (first, second) in [("cursor", "grok"), ("grok", "cursor")] {
        for responses in [false, true] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let (managed, leases) = both();
            let (monitor, mut completions) = MonitorHandle::with_completion_channel();
            let ctx = context(managed, first, monitor.clone());
            let primary = Stub::provider(
                first,
                json_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limit_error",
                    "account quota reached",
                ),
                &calls,
            );
            let fallback = Stub::provider(second, Response::new(Body::from("success")), &calls);
            let response =
                dispatch(primary, same_model(fallback), "grok-4.6".into(), ctx, request(responses))
                    .await;
            assert_eq!(response.status(), StatusCode::OK);
            let response = monitor_response_body(
                response,
                RequestMonitorGuard::new(Some(monitor), "request".into()),
            );
            assert_eq!(
                axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap(),
                "success"
            );
            let completed = completions.try_recv().unwrap();
            assert_eq!(completed.status, RequestStatus::Completed);
            assert_eq!(completed.provider.as_deref(), Some(second));
            assert_eq!(completed.account_name.as_deref(), Some(format!("{second}-a").as_str()));
            assert_eq!(completed.transport_attempts[0]["transport"], first);
            assert_eq!(completed.transport_attempts[0]["status_code"], 429);
            assert_eq!(completed.quota_failover_count, 1);
            assert_eq!(leases.load(Ordering::SeqCst), 0);
            assert!(completions.try_recv().is_err());
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].body, calls[1].body);
            assert_eq!(calls[0].provider, first);
            assert_eq!(calls[1].provider, second);
            assert!(
                calls
                    .iter()
                    .all(|call| call.session.as_deref() == Some("same-session")
                        && call.review.as_deref() == Some("review-id"))
            );
        }
    }
}

#[tokio::test]
async fn upstream_retry_veto_survives_shared_account_and_transport_dispatch() {
    for responses in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (managed, leases) = both();
        let (monitor, _) = MonitorHandle::with_completion_channel();
        let mut rejected = json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limit_error",
            "deterministic rejection",
        );
        rejected
            .headers_mut()
            .insert("x-should-retry", "FALSE".parse().unwrap());
        let primary = Stub::provider("grok", rejected, &calls);
        let fallback =
            Stub::provider("cursor", Response::new(Body::from("should not run")), &calls);
        let response = dispatch(
            primary,
            same_model(fallback),
            "grok-4.6".into(),
            context(managed, "grok", monitor),
            request(responses),
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()["x-should-retry"], "FALSE");
        let _ = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(leases.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn pre_output_sse_failure_discards_old_lifecycle_and_completes_only_once() {
    for responses in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (managed, leases) = both();
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        let ctx = context(managed, "cursor", monitor.clone());
        let old_start = if responses {
            json!({"type":"response.created","response":{"id":"old-id","output":[]}})
        } else {
            json!({"type":"message_start","message":{"id":"old-id","content":[]}})
        };
        let failure = event(
            json!({"type":"error","error":{"type":"rate_limit_error","message":"account exhausted"}}),
        );
        let monitor_for_stream = monitor.clone();
        let stream = futures_util::stream::iter([event(old_start), failure])
            .enumerate()
            .map(move |(index, bytes)| {
                if index == 1 {
                    monitor_for_stream.provider_attempt_failed(
                        "request",
                        Some(429),
                        "account exhausted",
                    );
                }
                Ok::<_, std::io::Error>(bytes)
            });
        let primary = Stub::provider(
            "cursor",
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap(),
            &calls,
        );
        let new_start = if responses {
            json!({"type":"response.created","response":{"id":"new-id","output":[]}})
        } else {
            json!({"type":"message_start","message":{"id":"new-id","content":[]}})
        };
        let commit = if responses {
            json!({"type":"response.output_text.delta","delta":"answer"})
        } else {
            json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"answer"}})
        };
        let terminal = if responses {
            json!({"type":"response.completed","response":{"id":"new-id","status":"completed","output":[]}})
        } else {
            json!({"type":"message_stop"})
        };
        let fallback = Stub::provider(
            "grok",
            sse(vec![event(new_start), event(commit), event(terminal)]),
            &calls,
        );
        let mut response = dispatch_with_recovery(
            primary,
            same_model(fallback),
            "grok-4.6".into(),
            ctx,
            request(responses),
        )
        .await;
        let target = response
            .extensions_mut()
            .remove::<RecoveryTarget>()
            .unwrap();
        let response = monitor_response_body(
            response,
            RequestMonitorGuard::new(Some(monitor), "request".into()),
        );
        let output = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let output = String::from_utf8(output.to_vec()).unwrap();
        assert!(!output.contains("old-id") && !output.contains("account exhausted"), "{output}");
        assert!(output.contains("new-id") && output.contains("answer"));
        let completed = completions.try_recv().unwrap();
        assert_eq!(completed.provider.as_deref(), Some("grok"));
        assert_eq!(completed.status, RequestStatus::Completed);
        assert!(completed.error.is_none());
        assert_eq!(completed.transport_attempts.len(), 1);
        assert!(completions.try_recv().is_err());
        let selection = target.snapshot();
        assert_eq!(selection.provider.name(), "grok");
        assert_eq!(selection.model, "grok-4.6");
        assert_eq!(selection.context.provider, "grok");
        drop(selection);
        drop(target);
        assert_eq!(leases.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn committed_thinking_text_or_tools_never_replay_even_when_error_shares_chunk() {
    for commit in [
        json!({"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"working"}}),
        json!({"type":"response.reasoning_summary_text.delta","delta":"working"}),
        json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"partial answer"}}),
        json!({"type":"content_block_start","content_block":{"type":"tool_use","id":"call-1","name":"Write"}}),
        json!({"type":"response.output_item.added","item":{"type":"function_call","call_id":"call-1","name":"Write"}}),
        json!({"type":"response.web_search_call.in_progress","item_id":"search-1"}),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (mut managed, _) = both();
        managed.request_metadata.moderation_fallback = None;
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        let ctx = context(managed, "cursor", monitor.clone());
        let mut chunk = event(commit).to_vec();
        chunk.extend_from_slice(&event(
            json!({"type":"error","error":{"type":"rate_limit_error","message":"late rejection"}}),
        ));
        let primary = Stub::provider("cursor", sse(vec![Bytes::from(chunk)]), &calls);
        let fallback = Stub::provider("grok", Response::new(Body::empty()), &calls);
        let response =
            dispatch(primary, same_model(fallback), "grok-4.6".into(), ctx, request(false)).await;
        let response = monitor_response_body(
            response,
            RequestMonitorGuard::new(Some(monitor), "request".into()),
        );
        let output = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&output).contains("late rejection"));
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(completions.try_recv().unwrap().status, RequestStatus::Failed);
        assert!(completions.try_recv().is_err());
    }
}

#[test]
fn empty_text_and_usage_are_not_visible_output() {
    for data in [
        json!({"type":"response.output_text.delta","delta":""}),
        json!({"type":"content_block_delta","delta":{"type":"text_delta","text":""}}),
        json!({"type":"message_delta","usage":{"output_tokens":1}}),
    ] {
        let event = crate::anthropic::sse::SseEvent {
            event: None,
            data: data.to_string(),
        };
        assert!(matches!(classify(&event), SsePreludeDecision::Prelude));
    }
}

#[test]
fn parameter_policy_context_and_ambiguous_errors_are_not_replayable() {
    for (status, message) in [
        (400, "unsupported Responses tool type"),
        (403, "blocked by content policy"),
        (413, "context too long"),
        (409, "acceptance is ambiguous"),
        (503, "A Cursor live run is already active for this session"),
        (502, "Grok upstream response stream failed"),
    ] {
        assert!(!retryable(status, message), "{status}: {message}");
    }
    for status in [401, 402, 429, 500, 502, 503, 504] {
        assert!(retryable(status, "explicit upstream rejection"));
    }
    assert!(!retryable(499, "Client response stream disconnected before completion"));
}

#[test]
fn empty_reasoning_lifecycle_stays_speculative_and_specific_error_codes_win() {
    for value in [
        json!({"type":"content_block_start","content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":""}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"response.output_item.done","item":{"type":"reasoning","summary":[]}}),
    ] {
        assert!(matches!(
            classify(&SseEvent {
                event: None,
                data: value.to_string()
            }),
            SsePreludeDecision::Prelude
        ));
    }
    let value = json!({"type":"response.failed","response":{"error":{"type":"server_error","code":"context_length_exceeded","message":"too many tokens"}}});
    assert!(matches!(
        classify(&SseEvent {
            event: None,
            data: value.to_string()
        }),
        SsePreludeDecision::Failure(400, _)
    ));
}

#[test]
fn kiro_runtime_error_codes_preserve_gateway_status_without_relaxing_unknown_errors() {
    for code in [
        "model_temporarily_unavailable",
        "upstream_model_stream_error",
        "upstream_model_timeout",
        "upstream_model_not_ready",
        "upstream_quota_exceeded",
        "upstream_throttled",
        "upstream_service_unavailable",
        "upstream_internal_error",
        "stream_token_idle_timeout",
        "unknown_future_error",
    ] {
        let expected = match code {
            "stream_token_idle_timeout" => 504,
            "unknown_future_error" => 409,
            _ => 502,
        };
        let event = SseEvent {
            event: Some("error".into()),
            data: json!({"type":"error","error":{"type":"api_error","code":code,"message":"upstream failed"}}).to_string(),
        };
        assert!(
            matches!(classify(&event), SsePreludeDecision::Failure(status, _) if status == expected),
            "{code}"
        );
    }
}

#[test]
fn chat_prelude_commits_text_tools_and_completed_messages() {
    for (choice, speculative) in [
        (json!({"delta":{"role":"assistant","content":""}}), true),
        (json!({"delta":{"reasoning_content":"working"}}), false),
        (json!({"delta":{"content":"answer"}}), false),
        (json!({"delta":{"tool_calls":[{"id":"call"}]}}), false),
        (json!({"delta":{},"finish_reason":"stop"}), false),
        (json!({"message":{"content":"answer"}}), false),
    ] {
        let decision = classify(&SseEvent {
            event: None,
            data: json!({"choices":[choice]}).to_string(),
        });
        assert_eq!(matches!(decision, SsePreludeDecision::Prelude), speculative);
    }
    assert!(matches!(
        classify(&SseEvent {
            event: None,
            data: json!({"error":{"type":"rate_limit_error","message":"quota"}}).to_string(),
        }),
        SsePreludeDecision::Failure(429, _)
    ));
}

#[tokio::test]
async fn two_failed_transports_stop_and_return_last_http_error() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (managed, leases) = both();
    let (monitor, _) = MonitorHandle::with_completion_channel();
    let ctx = context(managed, "grok", monitor);
    let first = Stub::provider(
        "grok",
        json_error(StatusCode::BAD_GATEWAY, "api_error", "first rejection"),
        &calls,
    );
    let second = Stub::provider(
        "cursor",
        json_error(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", "second rejection"),
        &calls,
    );
    let response =
        dispatch(first, same_model(second), "grok-4.6".into(), ctx, request(false)).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        String::from_utf8_lossy(
            &axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap()
        )
        .contains("second rejection")
    );
    assert_eq!(calls.lock().unwrap().len(), 2);
    assert_eq!(leases.load(Ordering::SeqCst), 0);
}

use futures_util::StreamExt;

use crate::registry::ProviderRegistry;

#[tokio::test]
async fn http_fallback_preserves_only_selected_providers_native_reasoning() {
    for prefixes in [&[][..], &["fixture_native:"][..]] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (managed, _) = both();
        let mut registry = TestRegistry::new();
        registry.register_test_provider(Arc::new(Stub {
            name: "grok",
            native_reasoning_prefixes: prefixes,
            reply: Mutex::new(Some(
                axum::Json(json!({"id":"response", "object":"response",
                "status":"completed", "model":"grok-4.6", "output":[]}))
                .into_response(),
            )),
            calls: Arc::clone(&calls),
        }));
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        let app = crate::server::app_with_monitor(Arc::new(registry), Some(monitor))
            .layer(axum::Extension(managed));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let response = reqwest::Client::new()
            .post(format!("http://{address}/v1/responses"))
            .json(&json!({"model":"grok-4.6", "stream":false,"input":[
                {"role":"user","content":"continue"},
                {"type":"reasoning","summary":[],"encrypted_content":"fixture_native:signed-call"},
                {"type":"reasoning","summary":[],"encrypted_content":"foreign-encrypted-context"},
                {"type":"compaction","encrypted_content":"fixture_native:not-reasoning"}
            ]}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = response.bytes().await.unwrap();
        let completion = tokio::time::timeout(Duration::from_secs(2), completions.recv())
            .await
            .unwrap()
            .unwrap();
        let calls = calls.lock().unwrap();
        let input = &calls[0].body["input"];
        assert_eq!(input.as_array().unwrap().len(), if prefixes.is_empty() { 2 } else { 3 });
        if !prefixes.is_empty() {
            assert_eq!(input[1]["encrypted_content"], "fixture_native:signed-call");
        }
        assert!(!input.to_string().contains("foreign-encrypted-context"));
        assert_eq!(input.as_array().unwrap().last().unwrap()["type"], "message");
        assert_eq!(
            completion.responses_adaptation.unwrap()["omitted_encrypted_parts"],
            if prefixes.is_empty() { 3 } else { 2 }
        );
        server.abort();
    }
}

#[test]
fn opaque_or_server_only_continuations_are_not_silently_replayed() {
    for body in [
        json!({"previous_response_id":"response-on-another-account","input":"continue"}),
        json!({"input":[{"type":"reasoning","encrypted_content":"opaque"}]}),
        json!({"input":[{"type":"function_call_output","call_id":"missing","output":"ok"}]}),
    ] {
        assert!(
            !ProviderRequest::Responses {
                body,
                headers: HeaderMap::new()
            }
            .portable()
        );
    }
    assert!(ProviderRequest::Responses {
        body:json!({"input":[{"type":"function_call","call_id":"call","name":"Read","arguments":"{}"},{"type":"function_call_output","call_id":"call","output":"ok"}]}),
        headers:HeaderMap::new(),
    }.portable());
}

#[tokio::test]
async fn real_http_endpoints_switch_both_directions_and_restore_namespaced_custom_tools() {
    for responses in [false, true] {
        for (first, second) in [("cursor", "grok"), ("grok", "cursor")] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let (managed, leases) = both();
            let (monitor, mut completions) = MonitorHandle::with_completion_channel();
            let mut registry = TestRegistry::new();
            let mut body = if responses {
                json!({"model":"grok-4.6","stream":false,"input":[
                    {"role":"user","content":"run this tool"},
                    {"type":"reasoning","summary":[],"encrypted_content":"opaque-moderation-history"},
                    {"type":"function_call_output","name":"automation_update","namespace":"codex_app","output":"Schedule changed."}
                ],"tools":[{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"exec"}]}]})
            } else {
                json!({"model":"grok-4.6","stream":false,"max_tokens":128,"messages":[{"role":"user","content":"run this tool"}],
                    "tools":[{"name":"exec","input_schema":{"type":"object","properties":{"input":{"type":"string"}}}}]})
            };
            body[if responses { "instructions" } else { "system" }] =
                json!("x-anthropic-billing-header: cch=volatile;\nKeep stable instructions.");
            let output = if responses {
                let mut normalized = body.clone();
                crate::openai::compatibility::ResponsesCompatibility::prepare(
                    &mut normalized,
                    crate::openai::compatibility::OpaqueContextPolicy::PlaintextOnly,
                )
                .unwrap();
                json!({"id":"response-final","object":"response","status":"completed","model":"grok-4.6","output":[{
                    "type":"function_call","id":"item-final","call_id":"call-final","name":normalized["tools"][0]["name"],
                    "arguments":json!({"input":"echo hello"}).to_string()
                }],"usage":{"input_tokens":5,"output_tokens":3}})
            } else {
                json!({"id":"message-final","type":"message","role":"assistant","model":"grok-4.6","stop_reason":"tool_use","content":[{
                    "type":"tool_use","id":"call-final","name":"exec","input":{"input":"echo hello"}
                }],"usage":{"input_tokens":5,"output_tokens":3}})
            };
            registry.register_test_provider(Stub::provider(
                first,
                json_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limit_error",
                    "account quota exceeded",
                ),
                &calls,
            ));
            registry.register_test_provider(Stub::provider(
                second,
                Response::builder()
                    .header("content-type", "application/json")
                    .body(Body::from(output.to_string()))
                    .unwrap(),
                &calls,
            ));
            let session = (0..128)
                .map(|n| format!("http-session-{n}"))
                .find(|session| {
                    let scoped = crate::server::session::scope_managed_session_id(
                        session.clone(),
                        Some("fallback-key"),
                    );
                    registry
                        .provider_for_request("grok-4.6", Some(&managed), &scoped)
                        .unwrap()
                        .name()
                        == first
                })
                .unwrap();
            let app = crate::server::app_with_monitor(Arc::new(registry), Some(monitor))
                .layer(axum::Extension(managed));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let endpoint = if responses { "responses" } else { "messages" };
            let response = reqwest::Client::new()
                .post(format!("http://{address}/v1/{endpoint}"))
                .header("content-type", "application/json")
                .header("x-claude-code-session-id", &session)
                .body(body.to_string())
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let output: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
            let completed = tokio::time::timeout(Duration::from_secs(2), completions.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(completed.provider.as_deref(), Some(second));
            assert_eq!(completed.status, RequestStatus::Completed);
            assert_eq!(completed.transport_attempts.len(), 1);
            assert_eq!(
                completed
                    .request_metadata
                    .moderation_fallback
                    .unwrap()
                    .review_id,
                "review-id"
            );
            if responses {
                assert_eq!(
                    completed.responses_adaptation.as_ref().unwrap()["named_unpaired_tool_outputs"],
                    1
                );
                assert_eq!(output["output"][0]["type"], "custom_tool_call");
                assert_eq!(output["output"][0]["namespace"], "functions");
                assert_eq!(output["output"][0]["name"], "exec");
                assert_eq!(output["output"][0]["call_id"], "call-final");
                assert_eq!(output["output"][0]["input"], "echo hello");
            } else {
                assert_eq!(output["content"][0]["id"], "call-final");
                assert_eq!(output["content"][0]["name"], "exec");
            }
            {
                let records = calls.lock().unwrap();
                assert_eq!(records.len(), 2);
                assert!(
                    !records[0]
                        .body
                        .to_string()
                        .contains("x-anthropic-billing-header:")
                );
                assert!(
                    records[0]
                        .body
                        .to_string()
                        .contains("Keep stable instructions.")
                );
                assert_eq!(records[0].body, records[1].body);
                assert_eq!(records[0].session, records[1].session);
                if responses {
                    let request = crate::openai::responses_to_messages(&records[1].body).unwrap();
                    assert_eq!(request.messages.last().unwrap().role, "user");
                    assert_eq!(
                        request.messages.last().unwrap().content[1]["text"],
                        "Schedule changed."
                    );
                }
                assert!(
                    !records[1]
                        .body
                        .to_string()
                        .contains("opaque-moderation-history")
                );
            }
            server.abort();
            let _ = server.await;
            assert_eq!(leases.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn raw_body_failure_never_switches_and_downstream_drop_releases_permit() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (mut managed, leases) = both();
    managed.request_metadata.moderation_fallback = None;
    let (monitor, mut completions) = MonitorHandle::with_completion_channel();
    let ctx = context(managed, "grok", monitor.clone());
    let stream = futures_util::stream::once(async {
        Err::<Bytes, _>(std::io::Error::other("ambiguous transport reset"))
    });
    let primary = Stub::provider(
        "grok",
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(stream))
            .unwrap(),
        &calls,
    );
    let fallback = Stub::provider("cursor", Response::new(Body::empty()), &calls);
    let response =
        dispatch(primary, same_model(fallback), "grok-4.6".into(), ctx, request(true)).await;
    let response =
        monitor_response_body(response, RequestMonitorGuard::new(Some(monitor), "request".into()));
    assert!(
        axum::body::to_bytes(response.into_body(), 4096)
            .await
            .is_err()
    );
    assert_eq!(completions.try_recv().unwrap().status, RequestStatus::Failed);
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert_eq!(leases.load(Ordering::SeqCst), 0);

    let (mut managed, leases) = both();
    managed.request_metadata.moderation_fallback = None;
    let (monitor, mut completions) = MonitorHandle::with_completion_channel();
    let ctx = context(managed, "cursor", monitor.clone());
    let pending = futures_util::stream::pending::<Result<Bytes, std::io::Error>>();
    let primary = Stub::provider(
        "cursor",
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(pending))
            .unwrap(),
        &calls,
    );
    let fallback = Stub::provider("grok", Response::new(Body::empty()), &calls);
    let response =
        dispatch(primary, same_model(fallback), "grok-4.6".into(), ctx, request(false)).await;
    drop(monitor_response_body(
        response,
        RequestMonitorGuard::new(Some(monitor), "request".into()),
    ));
    assert_eq!(completions.try_recv().unwrap().status, RequestStatus::Abandoned);
    tokio::time::timeout(Duration::from_secs(1), async {
        while leases.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

struct TestRegistry {
    first: Option<&'static str>,
    handlers: std::collections::BTreeMap<String, Arc<dyn Provider>>,
}
impl TestRegistry {
    fn new() -> Self {
        Self {
            first: None,
            handlers: Default::default(),
        }
    }
    fn register_test_provider(&mut self, provider: Arc<dyn Provider>) {
        self.first.get_or_insert(provider.name());
        self.handlers.insert(provider.name().to_string(), provider);
    }
}
impl crate::registry::ProviderRegistry for TestRegistry {
    fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        self.handlers.get(name).cloned()
    }
    fn all_supported_models(&self) -> Vec<(String, String)> {
        vec![]
    }
    fn provider_for_model(&self, _: &str) -> Option<Arc<dyn Provider>> {
        self.handlers.values().next().cloned()
    }
    fn provider_for_request(
        &self,
        _: &str,
        managed: Option<&crate::provider::ManagedRequestContext>,
        _: &str,
    ) -> Option<Arc<dyn Provider>> {
        let selected = managed.and_then(|ctx| ctx.route.key_name.strip_prefix("initial:"));
        selected
            .and_then(|name| self.provider(name))
            .or_else(|| self.first.and_then(|name| self.provider(name)))
    }
    fn fallback_routes(
        &self,
        _: &str,
        current: &str,
        _: &crate::provider::ManagedRequestContext,
    ) -> Vec<crate::registry::FallbackRoute> {
        self.handlers
            .iter()
            .find(|(name, _)| name.as_str() != current)
            .map(|(_, provider)| crate::registry::FallbackRoute {
                provider: provider.clone(),
                model: "grok-4.6".into(),
            })
            .into_iter()
            .collect()
    }
}

struct ExhaustionPool {
    inner: Pool,
    accounts: usize,
}

#[async_trait]
impl ManagedAccountPool for ExhaustionPool {
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        let template = self.inner.candidates(upstream).remove(0);
        (0..self.accounts)
            .map(|index| {
                let mut candidate = template.clone();
                candidate.account_name = format!("{}-{index}", template.account_name);
                candidate
            })
            .collect()
    }
    fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
        Some(Arc::from(["grok-4.6".to_string()]))
    }
    fn try_acquire(
        &self,
        name: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        self.inner.try_acquire(name)
    }
    async fn refresh(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
        Ok(None)
    }
}

fn exhaustion_context() -> (ManagedRequestContext, Arc<AtomicUsize>) {
    let (template, _) = both();
    let leases = Arc::new(AtomicUsize::new(0));
    let pool = ExhaustionPool {
        inner: Pool {
            catalogs: HashMap::new(),
            active_leases: leases.clone(),
        },
        accounts: 4,
    };
    (
        ManagedRequestContext::new(
            template.route,
            template.request_metadata,
            Arc::new(pool),
            Arc::new(()),
        )
        .with_model("grok-4.6", None),
        leases,
    )
}

struct ExhaustionProvider {
    name: &'static str,
    upstream: ManagedAccountProvider,
    calls: Arc<Mutex<Vec<String>>>,
    replies: Mutex<std::collections::VecDeque<Response>>,
}
impl ExhaustionProvider {
    fn response(&self, ctx: RequestContext) -> Response {
        let managed = ctx.managed_context.as_ref().expect("managed context");
        let candidate = managed
            .candidates(self.upstream)
            .into_iter()
            .next()
            .expect("unused account");
        let selected = managed
            .select_initial(candidate)
            .expect("acquire next account");
        self.calls
            .lock()
            .expect("calls")
            .push(selected.credential.account_name.clone());
        ctx.monitor
            .as_ref()
            .expect("monitor")
            .account_selected(&ctx.req_id, &selected.credential.account_name);
        self.replies
            .lock()
            .expect("replies")
            .pop_front()
            .expect("bounded attempts")
    }
}
#[async_trait]
impl Provider for ExhaustionProvider {
    fn name(&self) -> &'static str {
        self.name
    }
    fn supported_models(&self) -> Vec<String> {
        vec!["grok-4.6".into()]
    }
    async fn handle_messages(&self, _: MessagesRequest, ctx: RequestContext) -> Response {
        self.response(ctx)
    }
    async fn handle_responses(
        &self,
        _: Value,
        _: String,
        ctx: RequestContext,
        _: HeaderMap,
    ) -> Response {
        self.response(ctx)
    }
    async fn handle_count_tokens(&self, _: MessagesRequest, _: RequestContext) -> Response {
        unreachable!()
    }
}

fn prelude_rejection(responses: bool, late: bool) -> Response {
    let mut frames = if responses {
        event(json!({"type":"response.created","response":{"id":"discarded-account","output":[]}}))
            .to_vec()
    } else {
        event(json!({"type":"message_start","message":{"id":"discarded-account","content":[]}}))
            .to_vec()
    };
    if late {
        frames.extend(event(if responses {
            json!({"type":"response.output_text.delta","delta":"committed"})
        } else {
            json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"committed"}})
        }));
    }
    frames.extend(event(json!({"type":"error","error":{"type":"rate_limit_error","message":"account quota exhausted"}})));
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(frames))
        .expect("SSE response")
}

#[tokio::test]
async fn trusted_fallback_exhausts_every_account_before_switching_transport() {
    for responses in [false, true] {
        for streaming in [false, true] {
            let (managed, leases) = exhaustion_context();
            assert_eq!(managed.account_failover_limit(ManagedAccountProvider::Cursor), 3);
            let calls = Arc::new(Mutex::new(Vec::new()));
            // Mix prelude and HTTP failures so one streaming request crosses
            // several accounts without leaking failed response IDs.
            let replies = (0..4)
                .map(|i| {
                    if streaming && i % 2 == 0 {
                        prelude_rejection(responses, false)
                    } else {
                        json_error(
                            if i % 2 == 1 {
                                StatusCode::PAYMENT_REQUIRED
                            } else {
                                StatusCode::TOO_MANY_REQUESTS
                            },
                            "rate_limit_error",
                            "account balance exhausted",
                        )
                    }
                })
                .collect();
            let first = Arc::new(ExhaustionProvider {
                name: "cursor",
                upstream: ManagedAccountProvider::Cursor,
                calls: calls.clone(),
                replies: Mutex::new(replies),
            });
            let success = if streaming {
                let mut bytes = event(if responses {
                    json!({"type":"response.output_text.delta","delta":"pool-success"})
                } else {
                    json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"pool-success"}})
                }).to_vec();
                bytes.extend(event(if responses { json!({"type":"response.completed","response":{"status":"completed","output":[]}}) } else { json!({"type":"message_stop"}) }));
                Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(Body::from(bytes))
                    .expect("success")
            } else {
                Response::new(Body::from("pool-success"))
            };
            let second = Arc::new(ExhaustionProvider {
                name: "grok",
                upstream: ManagedAccountProvider::Grok,
                calls: calls.clone(),
                replies: Mutex::new([success].into()),
            });
            let (monitor, _) = MonitorHandle::with_completion_channel();
            let reply = dispatch(
                first,
                same_model(second),
                "grok-4.6".into(),
                context(managed, "cursor", monitor),
                request(responses),
            )
            .await;
            assert_eq!(reply.status(), StatusCode::OK);
            let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
                .await
                .expect("response body");
            let text = String::from_utf8_lossy(&body);
            assert!(text.contains("pool-success"), "{text}");
            assert!(!text.contains("discarded-account"), "{text}");
            assert_eq!(*calls.lock().expect("calls"), vec![
                "cursor-a-0",
                "cursor-a-1",
                "cursor-a-2",
                "cursor-a-3",
                "grok-a-0"
            ]);
            assert_eq!(leases.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn trusted_request_errors_skip_accounts_and_advance_transport_for_http_and_sse() {
    for responses in [false, true] {
        for streaming in [false, true] {
            let (managed, leases) = exhaustion_context();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let rejection = if streaming {
                Response::builder().header("content-type", "text/event-stream")
                    .body(Body::from(event(json!({"type":"error","error":{"type":"invalid_request_error","message":"unsupported parameter"}})))).unwrap()
            } else {
                json_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "unsupported parameter",
                )
            };
            let first = Arc::new(ExhaustionProvider {
                name: "cursor",
                upstream: ManagedAccountProvider::Cursor,
                calls: calls.clone(),
                replies: Mutex::new([rejection].into()),
            });
            let success = if streaming {
                let mut frames = event(if responses {
                    json!({"type":"response.output_text.delta","delta":"NEXT_LAYER_OK"})
                } else { json!({"type":"content_block_delta","delta":{"type":"text_delta","text":"NEXT_LAYER_OK"}}) }).to_vec();
                frames.extend(event(if responses { json!({"type":"response.completed","response":{"status":"completed","output":[]}}) } else { json!({"type":"message_stop"}) }));
                Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(Body::from(frames))
                    .unwrap()
            } else {
                Response::new(Body::from("NEXT_LAYER_OK"))
            };
            let second = Arc::new(ExhaustionProvider {
                name: "grok",
                upstream: ManagedAccountProvider::Grok,
                calls: calls.clone(),
                replies: Mutex::new([success].into()),
            });
            let (monitor, _) = MonitorHandle::with_completion_channel();
            let reply = dispatch(
                first,
                same_model(second),
                "grok-4.6".into(),
                context(managed, "cursor", monitor),
                request(responses),
            )
            .await;
            let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
                .await
                .unwrap();
            assert!(String::from_utf8_lossy(&body).contains("NEXT_LAYER_OK"));
            assert_eq!(*calls.lock().unwrap(), ["cursor-a-0", "grok-a-0"]);
            assert_eq!(leases.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn antigravity_exhausts_accounts_only_before_visible_output() {
    for responses in [false, true] {
        for late in [false, true] {
            let (managed, leases) = exhaustion_context();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let replies = (0..4).map(|_| prelude_rejection(responses, late)).collect();
            let provider = Arc::new(ExhaustionProvider {
                name: "antigravity",
                upstream: ManagedAccountProvider::Antigravity,
                calls: calls.clone(),
                replies: Mutex::new(replies),
            });
            let (monitor, _) = MonitorHandle::with_completion_channel();
            let reply = dispatch(
                provider,
                vec![],
                "grok-4.6".into(),
                context(managed, "antigravity", monitor),
                request(responses),
            )
            .await;
            let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
                .await
                .expect("response body");
            assert!(String::from_utf8_lossy(&body).contains("account quota exhausted"));
            assert_eq!(calls.lock().expect("calls").len(), if late { 1 } else { 4 });
            assert_eq!(leases.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn ordinary_requests_also_exhaust_the_account_pool() {
    let (mut managed, _) = exhaustion_context();
    managed.request_metadata.moderation_fallback = None;
    assert_eq!(managed.account_failover_limit(ManagedAccountProvider::Antigravity), 3);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(ExhaustionProvider {
        name: "antigravity",
        upstream: ManagedAccountProvider::Antigravity,
        calls: calls.clone(),
        replies: Mutex::new(
            (0..4)
                .map(|_| json_error(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", "quota"))
                .collect(),
        ),
    });
    let (monitor, _) = MonitorHandle::with_completion_channel();
    let reply = dispatch(
        provider,
        vec![],
        "grok-4.6".into(),
        context(managed, "antigravity", monitor),
        request(true),
    )
    .await;
    assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.lock().expect("calls").len(), 4);
}

#[tokio::test]
async fn independent_chain_does_not_retry_after_visible_text() {
    for responses in [false, true] {
        let (mut managed, leases) = exhaustion_context();
        managed
            .request_metadata
            .moderation_fallback
            .as_mut()
            .expect("trace")
            .trigger = "key_route".into();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let provider = Arc::new(ExhaustionProvider {
            name: "cursor",
            upstream: ManagedAccountProvider::Cursor,
            calls: calls.clone(),
            replies: Mutex::new((0..4).map(|_| prelude_rejection(responses, true)).collect()),
        });
        let (monitor, _) = MonitorHandle::with_completion_channel();
        let reply = dispatch(
            provider,
            vec![],
            "grok-4.6".into(),
            context(managed, "cursor", monitor),
            request(responses),
        )
        .await;
        let body = axum::body::to_bytes(reply.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert_eq!(calls.lock().expect("calls").len(), 1);
        assert!(body.contains("committed"), "first text must be forwarded immediately: {body}");
        assert!(body.contains("account quota exhausted"));
        assert_eq!(leases.load(Ordering::SeqCst), 0);
    }
}

// Body errors and EOF must not replay already visible reasoning; a terminal
// frame must release the lease without waiting for the HTTP connection to end.
#[tokio::test]
async fn thinking_is_live_and_account_leases_end_on_failure_completion_or_disconnect() {
    use futures_util::StreamExt;
    for responses in [false, true] {
        for ending in ["error", "eof", "success", "disconnect"] {
            let (managed, leases) = exhaustion_context();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let thinking = event(if responses {
                json!({"type":"response.reasoning_summary_text.delta","delta":"live thinking"})
            } else {
                json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"live thinking"}})
            });
            let (send, receive) = tokio::sync::oneshot::channel::<()>();
            let first = futures_util::stream::iter([Ok(thinking)]);
            let tail = futures_util::stream::once(async move {
                let _ = receive.await;
                match ending {
                    "error" => Err(std::io::Error::other("broken upstream")),
                    "success" => Ok(event(if responses {
                        json!({"type":"response.completed","response":{"id":"original","output":[]}})
                    } else {
                        json!({"type":"message_stop"})
                    })),
                    _ => Ok(Bytes::new()),
                }
            });
            let body = Body::from_stream(first.chain(tail).chain(
                if matches!(ending, "success" | "disconnect") {
                    futures_util::stream::pending().boxed()
                } else {
                    futures_util::stream::empty().boxed()
                },
            ));
            let provider = Arc::new(ExhaustionProvider {
                name: "antigravity",
                upstream: ManagedAccountProvider::Antigravity,
                calls: calls.clone(),
                replies: Mutex::new(
                    [Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(body)
                        .unwrap()]
                    .into(),
                ),
            });
            let (monitor, mut completions) = MonitorHandle::with_completion_channel();
            let reply = dispatch(
                provider,
                vec![],
                "grok-4.6".into(),
                context(managed, "antigravity", monitor.clone()),
                request(responses),
            )
            .await;
            let reply = monitor_response_body(
                reply,
                RequestMonitorGuard::new(Some(monitor), "request".into()),
            );
            let mut stream = reply.into_body().into_data_stream();
            let first = tokio::time::timeout(Duration::from_secs(1), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(String::from_utf8_lossy(&first).contains("live thinking"));
            if ending == "disconnect" {
                drop(stream);
                drop(send);
            } else {
                send.send(()).unwrap();
                let mut output = String::new();
                while let Some(chunk) = tokio::time::timeout(Duration::from_secs(1), stream.next())
                    .await
                    .unwrap()
                {
                    output.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
                }
                assert_eq!(output.contains("event: error"), ending != "success", "{output}");
                drop(stream);
            }
            tokio::time::timeout(Duration::from_secs(1), async {
                while leases.load(Ordering::SeqCst) != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("release account lease immediately");
            assert_eq!(calls.lock().unwrap().len(), 1);
            let completion = tokio::time::timeout(Duration::from_secs(1), completions.recv())
                .await
                .unwrap()
                .unwrap();
            if ending != "disconnect" {
                assert_eq!(
                    completion.status,
                    if ending == "success" {
                        RequestStatus::Completed
                    } else {
                        RequestStatus::Failed
                    }
                );
            }
        }
    }
}

#[tokio::test]
async fn antigravity_only_retries_recoverable_http_errors_in_the_account_pool() {
    for responses in [false, true] {
        for (status, attempts) in [
            (400, 1),
            (401, 4),
            (403, 1),
            (404, 1),
            (409, 1),
            (413, 1),
            (422, 1),
            (429, 4),
            (500, 4),
            (502, 4),
            (503, 4),
            (504, 4),
            (499, 1),
        ] {
            let (managed, leases) = exhaustion_context();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let provider = Arc::new(ExhaustionProvider {
                name: "antigravity",
                upstream: ManagedAccountProvider::Antigravity,
                calls: calls.clone(),
                replies: Mutex::new(
                    (0..4)
                        .map(|_| {
                            json_error(
                                StatusCode::from_u16(status).unwrap(),
                                "api_error",
                                "Upstream response stream failed",
                            )
                        })
                        .collect(),
                ),
            });
            let (monitor, _) = MonitorHandle::with_completion_channel();
            let reply = dispatch(
                provider,
                vec![],
                "grok-4.6".into(),
                context(managed, "antigravity", monitor),
                request(responses),
            )
            .await;
            assert_eq!(reply.status().as_u16(), status);
            assert_eq!(calls.lock().unwrap().len(), attempts, "status {status}");
            assert_eq!(leases.load(Ordering::SeqCst), 0);
        }
    }
    let (managed, leases) = exhaustion_context();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(ExhaustionProvider {
        name: "antigravity",
        upstream: ManagedAccountProvider::Antigravity,
        calls: calls.clone(),
        replies: Mutex::new(
            [Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(futures_util::stream::pending::<
                    Result<Bytes, std::io::Error>,
                >()))
                .unwrap()]
            .into(),
        ),
    });
    let (monitor, _) = MonitorHandle::with_completion_channel();
    let reply = dispatch(
        provider,
        vec![],
        "grok-4.6".into(),
        context(managed, "antigravity", monitor),
        request(false),
    )
    .await;
    drop(reply);
    tokio::time::timeout(Duration::from_secs(1), async {
        while leases.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.lock().unwrap().len(), 1);
}

fn same_model(provider: Arc<dyn Provider>) -> Vec<crate::registry::FallbackRoute> {
    vec![crate::registry::FallbackRoute {
        provider,
        model: "grok-4.6".into(),
    }]
}

#[tokio::test]
async fn authorized_model_changing_third_hop_preserves_history_and_records_final_bot_account() {
    for responses in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (managed, leases) = managed(&[
            ("cursor-a", &["grok-4.6"]),
            ("grok-a", &["grok-4.6"]),
            ("grok-bot-a", &["default"]),
        ]);
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        let ctx = context(managed, "cursor", monitor.clone());
        let failure = || json_error(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", "quota");
        let first = Stub::provider("cursor", failure(), &calls);
        let second = Stub::provider("grok", failure(), &calls);
        let bot = Stub::provider("grok_bot", Response::new(Body::from("bot success")), &calls);
        let mut routes = same_model(second);
        routes.push(crate::registry::FallbackRoute {
            provider: bot,
            model: "default".into(),
        });
        let response = dispatch(first, routes, "grok-4.6".into(), ctx, request(responses)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = monitor_response_body(
            response,
            RequestMonitorGuard::new(Some(monitor), "request".into()),
        );
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap(),
            "bot success"
        );
        let completed = completions.try_recv().unwrap();
        assert_eq!(completed.provider.as_deref(), Some("grok_bot"));
        assert_eq!(completed.account_name.as_deref(), Some("grok-bot-a"));
        assert_eq!(completed.model.as_deref(), Some("grok-4.6"));
        assert_eq!(completed.transport_attempts.len(), 2);
        assert_eq!(completed.transport_attempts[1]["next_model"], "default");
        assert_eq!(leases.load(Ordering::SeqCst), 0);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        let mut expected = calls[0].body.clone();
        expected["model"] = json!("default");
        assert_eq!(calls[2].body, expected);
        assert!(
            calls
                .iter()
                .all(|call| call.review.as_deref() == Some("review-id"))
        );
    }
}

#[tokio::test]
async fn compact_route_finishes_usage_after_checkpoint_validation() {
    for status in ["completed", "incomplete"] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (managed, _) = both();
        let mut registry = TestRegistry::new();
        registry.register_test_provider(Stub::provider("grok", axum::Json(json!({
            "id":"resp_compact","object":"response","status":status,"model":"grok-4.6",
            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"pending task"}]}],
            "usage":{"input_tokens":10,"output_tokens":2}
        })).into_response(), &calls));
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        let app = crate::server::app_with_monitor(Arc::new(registry), Some(monitor))
            .layer(axum::Extension(managed));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let response = reqwest::Client::new().post(format!("http://{address}/v1/responses/compact"))
            .json(&json!({"model":"grok-4.6","input":"history","tools":[{"type":"function","name":"view","parameters":{"type":"object"}}]}))
            .send().await.unwrap();
        assert_eq!(
            response.status(),
            if status == "completed" { StatusCode::OK } else { StatusCode::BAD_GATEWAY }
        );
        let body: Value = response.json().await.unwrap();
        if status == "completed" {
            assert_eq!(body["object"], "response.compaction");
            assert!(
                body["output"][0]["encrypted_content"]
                    .as_str()
                    .unwrap()
                    .starts_with("llm_access_compaction_v1:")
            );
        } else {
            assert!(body.get("output").is_none());
        }
        let completed = tokio::time::timeout(Duration::from_secs(2), completions.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            completed.status,
            if status == "completed" { RequestStatus::Completed } else { RequestStatus::Failed }
        );
        assert_eq!(calls.lock().unwrap().len(), 1);
        assert_eq!(calls.lock().unwrap()[0].body["tools"], json!([]));
        task.abort();
    }
}
