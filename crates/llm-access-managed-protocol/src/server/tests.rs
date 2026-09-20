use std::{collections::HashSet, convert::Infallible, sync::Arc};

use axum::{
    body::Body,
    http::{Response, StatusCode},
};
use bytes::Bytes;
use serde_json::json;

use super::{
    http::{claude_code_headers_from, header_text_all},
    session::{
        derive_fallback_session_id, resolve_responses_session_id, resolve_session_id,
        scope_managed_session_id, session_id_from_headers,
    },
    telemetry::{RequestMonitorGuard, monitor_response_body},
};
use crate::{
    anthropic::schema::MessagesRequest,
    monitor::{EndpointKind, MonitorHandle, RequestStatus},
};

#[tokio::test]
async fn dropped_response_body_is_abandoned_not_failed() {
    let (monitor, mut completions) = MonitorHandle::with_completion_channel();
    let request_id = "client-cancelled";
    monitor.request_started(
        monitor
            .try_reserve_completion()
            .expect("completion capacity"),
        request_id,
        Some("session-client-cancelled".to_string()),
        EndpointKind::Messages,
    );
    let pending = futures_util::stream::pending::<Result<Bytes, Infallible>>();
    let response = Response::builder()
        .status(StatusCode::OK)
        .body(Body::from_stream(pending))
        .unwrap();
    let response = monitor_response_body(
        response,
        RequestMonitorGuard::new(Some(monitor.clone()), request_id.to_string()),
    );

    // Dropping a response body is how Hyper reports a downstream
    // cancellation. The upstream Run may still complete and be replayed
    // to a retry, so this must not be rendered as an HTTP/API failure.
    drop(response);

    let completed = completions.try_recv().expect("abandoned request");
    assert_eq!(completed.status, RequestStatus::Abandoned);
    assert_eq!(completed.http_status, None);
    assert_eq!(
        completed.error.as_deref(),
        Some("Client response stream disconnected before completion")
    );
}

#[tokio::test]
async fn response_body_read_error_remains_failed_after_wrapper_drop() {
    let (monitor, mut completions) = MonitorHandle::with_completion_channel();
    let request_id = "body-read-error";
    monitor.request_started(
        monitor
            .try_reserve_completion()
            .expect("completion capacity"),
        request_id,
        Some("session-body-read-error".to_string()),
        EndpointKind::Messages,
    );
    let stream = futures_util::stream::iter([
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"partial")),
        Err(std::io::Error::other("upstream body reset")),
    ]);
    let response = Response::builder()
        .status(StatusCode::OK)
        .body(Body::from_stream(stream))
        .unwrap();
    let response = monitor_response_body(
        response,
        RequestMonitorGuard::new(Some(monitor.clone()), request_id.to_string()),
    );

    let error = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect_err("the injected body reset must reach the consumer");

    let completed = completions.try_recv().expect("failed request");
    assert_eq!(completed.status, RequestStatus::Failed);
    assert_eq!(completed.http_status, Some(200));
    assert!(
        completed
            .error
            .as_deref()
            .is_some_and(|message| message.contains("upstream body reset")),
        "unexpected monitor error: {:?}; body error: {error}",
        completed.error
    );
}

fn body_from(value: serde_json::Value) -> MessagesRequest {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn prepared_request_and_diagnostic_clones_share_large_payloads() {
    use crate::provider::{ManagedRequestMetadata, PreparedJsonRequest};
    let value = json!({"input":"x".repeat(1024 * 1024)});
    let input_ptr = value["input"].as_str().unwrap().as_ptr();
    let bytes = Bytes::from(serde_json::to_vec(&value).unwrap());
    let body = llm_access_core::usage::UsageBody::from_bytes(bytes.clone());
    let metadata = ManagedRequestMetadata {
        client_request_body_json: Some(body.clone()),
        full_request_json: Some(body),
        ..Default::default()
    };
    let cloned = metadata.clone();
    assert_eq!(cloned.client_request_body_json.as_ref().unwrap().as_ptr(), bytes.as_ptr());
    assert_eq!(cloned.full_request_json.as_ref().unwrap().as_ptr(), bytes.as_ptr());
    let mut request = axum::http::Request::new(Body::empty());
    request.extensions_mut().insert(PreparedJsonRequest {
        bytes,
        value,
    });
    let prepared = super::http::read_json_request(request).await.unwrap();
    assert_eq!(prepared.value["input"].as_str().unwrap().as_ptr(), input_ptr);
}

fn fallback_body(user_id: &str, cwd: &str, first_user: &str) -> MessagesRequest {
    body_from(json!({
        "model": "cursor",
        "messages": [{"role": "user", "content": first_user}],
        "metadata": {"user_id": user_id},
        "system": format!("# Environment\n - Primary working directory: {cwd}\n - Is a git repository: true")
    }))
}

#[test]
fn session_id_reads_claude_code_header_canonical_and_http2_case() {
    let mut headers = http::HeaderMap::new();
    headers.insert("X-Claude-Code-Session-Id", "sess-from-cli".parse().unwrap());
    assert_eq!(session_id_from_headers(&headers).as_deref(), Some("sess-from-cli"));

    let mut lower = http::HeaderMap::new();
    lower.insert("x-claude-code-session-id", "sess-lower".parse().unwrap());
    assert_eq!(session_id_from_headers(&lower).as_deref(), Some("sess-lower"));
}

#[test]
fn session_id_reads_grok_build_headers_before_fallback() {
    let mut session = http::HeaderMap::new();
    session.insert("x-grok-session-id", "grok-sess-1".parse().unwrap());
    assert_eq!(session_id_from_headers(&session).as_deref(), Some("grok-sess-1"));

    let mut conv = http::HeaderMap::new();
    conv.insert("x-grok-conv-id", "grok-conv-9".parse().unwrap());
    assert_eq!(session_id_from_headers(&conv).as_deref(), Some("grok-conv-9"));

    let mut both = http::HeaderMap::new();
    both.insert("x-grok-session-id", "grok-sess-1".parse().unwrap());
    both.insert("x-grok-conv-id", "grok-conv-9".parse().unwrap());
    assert_eq!(
        session_id_from_headers(&both).as_deref(),
        Some("grok-conv-9"),
        "the sampling conversation, not its owning session, is the live-run boundary"
    );

    let mut claude_wins = http::HeaderMap::new();
    claude_wins.insert("x-claude-code-session-id", "claude-sess".parse().unwrap());
    claude_wins.insert("x-grok-session-id", "grok-sess-1".parse().unwrap());
    claude_wins.insert("x-grok-conv-id", "grok-conv-9".parse().unwrap());
    assert_eq!(session_id_from_headers(&claude_wins).as_deref(), Some("claude-sess"));

    let body = fallback_body("user-1", "/tmp/proj", "hello");
    let resolved = resolve_session_id(session_id_from_headers(&session), &body);
    assert_eq!(resolved.session_id, "grok-sess-1");
    assert!(!resolved.fallback);
}

#[test]
fn session_id_header_wins_over_derived_fallback() {
    let mut headers = http::HeaderMap::new();
    headers.insert("x-claude-code-session-id", "header-session".parse().unwrap());
    let body = fallback_body("user-1", "/tmp/proj", "hello");
    let resolved = resolve_session_id(session_id_from_headers(&headers), &body);
    assert_eq!(resolved.session_id, "header-session");
    assert!(!resolved.fallback);
}

#[test]
fn shared_session_aliases_follow_protocol_priority() {
    let mut headers = http::HeaderMap::new();
    headers.insert("anthropic-session-id", "anthropic".parse().unwrap());
    assert_eq!(session_id_from_headers(&headers).as_deref(), Some("anthropic"));
    headers.insert("x-session-id", "generic".parse().unwrap());
    assert_eq!(session_id_from_headers(&headers).as_deref(), Some("generic"));
    headers.insert("x-grok-session-id", "grok-session".parse().unwrap());
    headers.insert("x-grok-conv-id", "grok-conversation".parse().unwrap());
    assert_eq!(session_id_from_headers(&headers).as_deref(), Some("grok-conversation"));
    headers.insert("x-claude-code-session-id", "  ".parse().unwrap());
    assert_eq!(session_id_from_headers(&headers).as_deref(), Some("grok-conversation"));
    headers.insert("x-claude-code-session-id", "claude".parse().unwrap());
    assert_eq!(session_id_from_headers(&headers).as_deref(), Some("claude"));
}

#[test]
fn managed_session_ids_are_stable_and_key_scoped() {
    let first = scope_managed_session_id("shared-session".into(), Some("key-a"));
    let retry = scope_managed_session_id("shared-session".into(), Some("key-a"));
    let other_key = scope_managed_session_id("shared-session".into(), Some("key-b"));

    assert_eq!(first, retry);
    assert_ne!(first, other_key);
    assert!(first.starts_with("ccp-managed-"));
    assert_eq!(scope_managed_session_id("shared-session".into(), None), "shared-session");
}

#[test]
fn session_id_falls_back_when_header_absent() {
    let body = fallback_body("user-1", "/tmp/proj", "hello");
    let resolved = resolve_session_id(None, &body);
    assert!(resolved.fallback, "missing header must log a derived fallback");
    assert!(
        resolved.session_id.starts_with("ccp-fb-"),
        "derived id should be distinguishable from Claude UUIDs: {}",
        resolved.session_id
    );
    assert_eq!(resolved.session_id.len(), "ccp-fb-".len() + 64);
}

#[test]
fn session_id_fallback_is_stable_across_later_turns() {
    let first = fallback_body("user-1", "/tmp/proj", "hello");
    let continued = body_from(json!({
        "model": "cursor",
        "messages": [
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi"},
            {"role": "user", "content": "continue"}
        ],
        "metadata": {"user_id": "user-1"},
        "system": "# Environment\n - Primary working directory: /tmp/proj\n"
    }));
    let a = derive_fallback_session_id(&first);
    let b = derive_fallback_session_id(&continued);
    assert_eq!(a, b, "later turns must keep the same live BiDi session");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_headerless_retries_share_one_fallback_session() {
    // Missing X-Claude-Code-Session-Id used to fall through to unrelated
    // per-request identities. Concurrent retries of one logical turn then
    // bypassed the live registry fence and opened duplicate Cursor Runs.
    const RETRIES: usize = 64;
    let body = Arc::new(fallback_body(
        "fallback-retry-user",
        "/tmp/fallback-retry-project",
        "same logical first turn",
    ));
    let barrier = Arc::new(tokio::sync::Barrier::new(RETRIES));
    let mut retries = tokio::task::JoinSet::new();
    for _ in 0..RETRIES {
        let body = Arc::clone(&body);
        let barrier = Arc::clone(&barrier);
        retries.spawn(async move {
            barrier.wait().await;
            resolve_session_id(None, &body).session_id
        });
    }

    let mut sessions = HashSet::new();
    while let Some(result) = retries.join_next().await {
        sessions.insert(result.expect("fallback resolver task"));
    }
    assert_eq!(sessions.len(), 1, "identical headerless retries must converge on one registry key");
    let session = sessions.into_iter().next().expect("derived session");
    assert!(session.starts_with("ccp-fb-"));

    let distinct = derive_fallback_session_id(&fallback_body(
        "fallback-retry-user",
        "/tmp/fallback-retry-project",
        "a genuinely different first turn",
    ));
    assert_ne!(
        session, distinct,
        "independent headerless conversations must not wait on each other's live Run"
    );
}

#[test]
fn session_id_fallback_changes_with_user_or_cwd_or_first_message() {
    let base = derive_fallback_session_id(&fallback_body("user-1", "/tmp/proj", "hello"));
    let other_user = derive_fallback_session_id(&fallback_body("user-2", "/tmp/proj", "hello"));
    let other_cwd = derive_fallback_session_id(&fallback_body("user-1", "/tmp/other", "hello"));
    let other_msg = derive_fallback_session_id(&fallback_body("user-1", "/tmp/proj", "hola"));
    assert_ne!(base, other_user);
    assert_ne!(base, other_cwd);
    assert_ne!(
        base, other_msg,
        "headerless concurrent grok agents in one cwd must not share a live slot"
    );
}

#[test]
fn nested_agent_headers_do_not_replace_session_id() {
    let mut headers = http::HeaderMap::new();
    headers.insert("X-Claude-Code-Session-Id", "parent-session".parse().unwrap());
    headers.insert("x-claude-code-agent-id", "agent%2Fchild".parse().unwrap());
    headers.insert("x-claude-code-parent-agent-id", "agent%2Fparent".parse().unwrap());
    headers.insert("x-app", "cli-bg".parse().unwrap());
    let nested = claude_code_headers_from(&headers);
    assert_eq!(nested.agent_id.as_deref(), Some("agent%2Fchild"));
    assert_eq!(nested.parent_agent_id.as_deref(), Some("agent%2Fparent"));
    assert_eq!(nested.app.as_deref(), Some("cli-bg"));
    let resolved =
        resolve_session_id(session_id_from_headers(&headers), &fallback_body("u", "/tmp/p", "x"));
    assert_eq!(resolved.session_id, "parent-session");
    assert!(!resolved.fallback);
}

#[test]
fn repeated_stainless_helper_headers_are_preserved_for_compaction_detection() {
    let mut headers = http::HeaderMap::new();
    headers.append("x-stainless-helper", "BetaToolRunner".parse().expect("header value"));
    headers.append("x-stainless-helper", "compaction".parse().expect("header value"));
    assert_eq!(
        header_text_all(&headers, "x-stainless-helper").as_deref(),
        Some("BetaToolRunner, compaction")
    );
    // Header names are case-insensitive and a Fetch-style already joined
    // value should remain equivalent to two repeated fields.
    assert_eq!(
        header_text_all(&headers, "X-Stainless-Helper").as_deref(),
        Some("BetaToolRunner, compaction")
    );
    let mut joined = http::HeaderMap::new();
    joined
        .insert("x-stainless-helper", "BetaToolRunner, compaction".parse().expect("header value"));
    assert_eq!(
        header_text_all(&joined, "x-stainless-helper").as_deref(),
        Some("BetaToolRunner, compaction")
    );
}

#[test]
fn session_id_fallback_never_returns_empty() {
    let empty = body_from(json!({
        "model": "cursor",
        "messages": []
    }));
    let resolved = resolve_session_id(None, &empty);
    assert!(resolved.fallback);
    assert!(!resolved.session_id.is_empty());
    assert!(resolved.session_id.starts_with("ccp-probe-"));

    let next = resolve_session_id(None, &empty);
    assert_ne!(
        resolved.session_id, next.session_id,
        "context-free desktop probes must not share a Cursor live slot"
    );

    let desktop_probe = body_from(json!({
        "model": "haiku",
        "max_tokens": 1,
        "messages": [{"role": "user", "content": "."}]
    }));
    let first_probe = resolve_session_id(None, &desktop_probe);
    let second_probe = resolve_session_id(None, &desktop_probe);
    assert!(first_probe.session_id.starts_with("ccp-probe-"));
    assert_ne!(
        first_probe.session_id, second_probe.session_id,
        "Claude Desktop's literal dot health probes must be isolated"
    );
}

#[test]
fn responses_session_uses_grok_header_when_present() {
    let mut headers = http::HeaderMap::new();
    headers.insert("x-grok-session-id", "grok-sess-live".parse().unwrap());
    let body = json!({
        "model": "cursor-grok-4.5-high-fast",
        "input": "hello",
        "prompt_cache_key": "conv-should-lose"
    });
    let messages = crate::openai::responses_to_messages(&body).unwrap();
    let resolved = resolve_responses_session_id(&headers, &body, Some(&messages));
    assert_eq!(resolved.session_id, "grok-sess-live");
    assert!(!resolved.fallback);
}

#[test]
fn responses_session_uses_prompt_cache_key_when_headers_missing() {
    let headers = http::HeaderMap::new();
    let body = json!({
        "model": "cursor-grok-4.5-high-fast",
        "input": "hello",
        "prompt_cache_key": "conv-from-body"
    });
    let messages = crate::openai::responses_to_messages(&body).unwrap();
    let resolved = resolve_responses_session_id(&headers, &body, Some(&messages));
    assert_eq!(
        resolved.session_id, "conv-from-body",
        "/v1/responses must keep live BiDi when grok-build only puts conv id in prompt_cache_key"
    );
    assert!(!resolved.fallback);
}

#[test]
fn responses_fallback_session_splits_on_raw_input_when_conversion_missing() {
    let headers = http::HeaderMap::new();
    let hello = json!({
        "model": "cursor-grok-4.5-high-fast",
        "input": [{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]
    });
    let hola = json!({
        "model": "cursor-grok-4.5-high-fast",
        "input": [{"type":"message","role":"user","content":[{"type":"input_text","text":"hola"}]}]
    });
    let a = resolve_responses_session_id(&headers, &hello, None);
    let b = resolve_responses_session_id(&headers, &hola, None);
    assert!(a.fallback && b.fallback);
    assert_ne!(
        a.session_id, b.session_id,
        "headerless grok /v1/responses must not share ccp-fb-6e34 when conversion is None"
    );
    let hello_again = resolve_responses_session_id(&headers, &hello, None);
    assert_eq!(
        a.session_id, hello_again.session_id,
        "later turns with the same first user text must keep the live slot"
    );
}

#[test]
fn responses_fallback_session_stable_for_full_history_tool_follow_up() {
    let headers = http::HeaderMap::new();
    let first = json!({
        "model": "cursor-grok-4.5-high-fast",
        "instructions": "# Environment\n - Primary working directory: /tmp/carve\n",
        "input": [
            {"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}
        ]
    });
    let follow = json!({
        "model": "cursor-grok-4.5-high-fast",
        "instructions": "# Environment\n - Primary working directory: /tmp/carve\n",
        "input": [
            {"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]},
            {"type":"function_call","call_id":"c1","name":"todo_write","arguments":"{}"},
            {"type":"function_call_output","call_id":"c1","output":"ok"}
        ]
    });
    let first_messages = crate::openai::responses_to_messages(&first).unwrap();
    let follow_messages = crate::openai::responses_to_messages(&follow).unwrap();
    let a = resolve_responses_session_id(&headers, &first, Some(&first_messages));
    let b = resolve_responses_session_id(&headers, &follow, Some(&follow_messages));
    assert_eq!(
        a.session_id, b.session_id,
        "grok-build replays full history; a tool follow-up must keep the live slot"
    );
}

#[test]
fn responses_fallback_reads_metadata_user_id_from_raw_body() {
    let headers = http::HeaderMap::new();
    let user_a = json!({
        "model": "cursor-grok-4.5-high-fast",
        "metadata": {"user_id": "user-a"},
        "instructions": "# Environment\n - Primary working directory: /tmp/carve\n",
        "input": "hello"
    });
    let user_b = json!({
        "model": "cursor-grok-4.5-high-fast",
        "metadata": {"user_id": "user-b"},
        "instructions": "# Environment\n - Primary working directory: /tmp/carve\n",
        "input": "hello"
    });
    let messages_a = crate::openai::responses_to_messages(&user_a).unwrap();
    let messages_b = crate::openai::responses_to_messages(&user_b).unwrap();
    let a = resolve_responses_session_id(&headers, &user_a, Some(&messages_a));
    let b = resolve_responses_session_id(&headers, &user_b, Some(&messages_b));
    assert!(a.fallback && b.fallback);
    assert_ne!(
        a.session_id, b.session_id,
        "headerless users with the same cwd and prompt must not share a live slot"
    );
}

#[test]
fn grok_machine_agent_id_is_not_a_nested_agent_identity() {
    let mut headers = http::HeaderMap::new();
    headers.insert("x-grok-agent-id", "agent/child-9".parse().unwrap());
    let mapped = claude_code_headers_from(&headers);
    assert!(
        mapped.agent_id.is_none(),
        "x-grok-agent-id is install-wide telemetry metadata; x-grok-conv-id isolates runs"
    );
}

#[test]
fn responses_session_always_assigns_id_when_headers_and_cache_key_missing() {
    let headers = http::HeaderMap::new();
    let body = json!({
        "model": "cursor-grok-4.5-high-fast",
        "instructions": "# Environment\n - Primary working directory: /tmp/carve\n",
        "input": "hello"
    });
    let messages = crate::openai::responses_to_messages(&body).unwrap();
    let resolved = resolve_responses_session_id(&headers, &body, Some(&messages));
    assert!(
        resolved.fallback,
        "missing grok session headers must log a derived fallback, not skip live"
    );
    assert!(resolved.session_id.starts_with("ccp-fb-"));
    assert!(!resolved.session_id.is_empty());
    let again = resolve_responses_session_id(&headers, &body, Some(&messages));
    assert_eq!(
        resolved.session_id, again.session_id,
        "later /v1/responses turns must reuse the same live slot"
    );
}

mod request_memory_tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::{
        provider::{PreparedJsonRequest, Provider, RequestContext},
        registry::ProviderRegistry,
    };

    struct TrackedBytes(Vec<u8>, Arc<AtomicBool>);
    impl AsRef<[u8]> for TrackedBytes {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    impl Drop for TrackedBytes {
        fn drop(&mut self) {
            self.1.store(true, Ordering::SeqCst);
        }
    }
    struct ProbeProvider(Arc<AtomicBool>);
    #[async_trait::async_trait]
    impl Provider for ProbeProvider {
        fn name(&self) -> &'static str {
            "antigravity"
        }
        fn supported_models(&self) -> Vec<String> {
            vec!["gemini-3-flash".into()]
        }
        async fn handle_messages(
            &self,
            _body: MessagesRequest,
            _ctx: RequestContext,
        ) -> axum::response::Response {
            assert!(self.0.load(Ordering::SeqCst), "raw JSON still retained at provider entry");
            tokio::task::yield_now().await;
            assert!(
                self.0.load(Ordering::SeqCst),
                "raw JSON still retained while waiting upstream"
            );
            crate::anthropic::json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "probe done",
            )
        }
        async fn handle_count_tokens(
            &self,
            body: MessagesRequest,
            ctx: RequestContext,
        ) -> axum::response::Response {
            self.handle_messages(body, ctx).await
        }
    }
    struct Registry(Arc<dyn Provider>);
    impl ProviderRegistry for Registry {
        fn provider(&self, _name: &str) -> Option<Arc<dyn Provider>> {
            Some(self.0.clone())
        }
        fn all_supported_models(&self) -> Vec<(String, String)> {
            vec![("gemini-3-flash".into(), "antigravity".into())]
        }
        fn provider_for_model(&self, _model: &str) -> Option<Arc<dyn Provider>> {
            Some(self.0.clone())
        }
    }
    #[tokio::test]
    async fn unused_raw_json_is_released_before_provider_await() {
        for responses in [true, false] {
            let dropped = Arc::new(AtomicBool::new(false));
            let value = if responses {
                json!({"model":"gemini-3-flash","input":"x".repeat(1024*1024)})
            } else {
                json!({"model":"gemini-3-flash","messages":[{"role":"user","content":"x".repeat(1024*1024)}]})
            };
            let bytes = Bytes::from_owner(TrackedBytes(
                serde_json::to_vec(&value).unwrap(),
                dropped.clone(),
            ));
            let mut request = axum::http::Request::builder()
                .uri(if responses { "/v1/responses" } else { "/v1/messages" })
                .body(Body::empty())
                .unwrap();
            request.extensions_mut().insert(PreparedJsonRequest {
                bytes,
                value,
            });
            let state = Arc::new(super::super::AppState {
                registry: Arc::new(Registry(Arc::new(ProbeProvider(dropped.clone())))),
                monitor: None,
            });
            let result = if responses {
                super::super::responses::handler_responses(axum::extract::State(state), request)
                    .await
            } else {
                super::super::handler_messages(axum::extract::State(state), request).await
            };
            assert_eq!(result.status(), StatusCode::BAD_REQUEST);
            assert!(dropped.load(Ordering::SeqCst));
        }
    }
    #[tokio::test]
    async fn completion_backpressure_precedes_body_polling_and_reuses_outer_reservation() {
        use super::super::telemetry::reserve_request_completion;
        for path in ["/v1/messages", "/v1/responses"] {
            let (monitor, _receiver) = MonitorHandle::with_completion_capacity(1);
            let slot = monitor.reserve_completion().await.unwrap();
            let polled = Arc::new(AtomicBool::new(false));
            let observed = polled.clone();
            let body = Body::from_stream(futures_util::stream::poll_fn(move |_| {
                observed.store(true, Ordering::SeqCst);
                std::task::Poll::Ready(Some(Ok::<_, Infallible>(Bytes::from_static(b"{}"))))
            }));
            let mut request = axum::http::Request::builder().uri(path).body(body).unwrap();
            {
                let admission = reserve_request_completion(Some(&monitor), &mut request, "test");
                tokio::pin!(admission);
                assert!(futures_util::poll!(&mut admission).is_pending());
                assert!(!polled.load(Ordering::SeqCst));
            }
            // The outer policy gate has already reserved this sole slot.
            // Reserving twice here would deadlock every request at capacity.
            request.extensions_mut().insert(slot);
            let admission = reserve_request_completion(Some(&monitor), &mut request, "test");
            tokio::pin!(admission);
            let std::task::Poll::Ready(Ok(Some(slot))) = futures_util::poll!(&mut admission) else {
                panic!("prepared requests must reuse their existing reservation");
            };
            drop(slot);
            assert!(monitor.try_reserve_completion().is_ok());
        }
    }
}
