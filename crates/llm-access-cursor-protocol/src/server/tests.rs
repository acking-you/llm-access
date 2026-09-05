use std::{collections::HashSet, convert::Infallible, sync::Arc, time::Duration};

use axum::{
    body::Body,
    http::{Response, StatusCode},
};
use bytes::Bytes;
use serde_json::json;

use super::{
    http::{claude_code_headers_from, header_text_all},
    models::{advertised_surface_model, parse_advertised_models},
    responses::wrap_anthropic_as_responses,
    session::{
        derive_fallback_session_id, resolve_responses_session_id, resolve_session_id,
        scope_managed_session_id, session_id_from_headers,
    },
    telemetry::{RequestMonitorGuard, monitor_response_body},
};
use crate::{
    anthropic::{error::json_error, schema::MessagesRequest},
    monitor::{EndpointKind, MonitorHandle, RequestStatus},
};

#[tokio::test]
async fn cursor_tool_handoff_preserves_usage_provenance_in_responses_sse_and_json() {
    use axum::{Json, response::IntoResponse};

    use crate::providers::cursor::{
        live::{LiveNativeTool, LiveRunEvent, live_sse_response},
        response::{AnthropicJsonAcc, CursorStreamEvent},
        usage::{CursorUsage, CursorUsageHandle},
    };

    for counters in [None, Some((0, 0, 0, 0)), Some((100, 7, 80, 15)), Some((10, 2, 10, 0))] {
        let (monitor, mut completions) = MonitorHandle::with_completion_channel();
        monitor.request_started("usage-tool", Some("session".into()), EndpointKind::Responses);
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let mut acc = AnthropicJsonAcc::new(999_999);
        let mut usage = CursorUsage {
            estimated_input_tokens: 999_999,
            ..Default::default()
        };
        if let Some((input, output, read, write)) = counters {
            let event = CursorStreamEvent::Usage {
                input_tokens: Some(input),
                output_tokens: Some(output),
                cache_read_tokens: Some(read),
                cache_write_tokens: Some(write),
                reasoning_tokens: Some(0),
            };
            acc.push(&event);
            usage.record(Some(input), Some(output), Some(read), Some(write), Some(0));
            tx.send(Ok(LiveRunEvent::Cursor(event))).await.unwrap();
        }
        let input = json!({"cmd":"fixture-only; never executed"});
        acc.push_native_tool("call_fixture".into(), "exec_command".into(), input.clone());
        tx.send(Ok(LiveRunEvent::NativeToolBatch(vec![LiveNativeTool {
            tool_use_id: "call_fixture".into(),
            name: "exec_command".into(),
            input,
        }])))
        .await
        .unwrap();
        drop(tx);
        let response = live_sse_response(
            rx,
            "msg_fixture".into(),
            "claude-fixture".into(),
            999_999,
            Some((monitor.clone(), "usage-tool".into())),
            false,
        );
        let response = wrap_anthropic_as_responses(response, "claude-fixture").await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = monitor_response_body(
            response,
            RequestMonitorGuard::new(Some(monitor), "usage-tool".into()),
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
            .await
            .unwrap();
        let terminal = String::from_utf8_lossy(&bytes)
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|data| serde_json::from_str::<serde_json::Value>(data).ok())
            .find(|event| event["type"] == "response.completed")
            .unwrap()["response"]
            .clone();
        assert_eq!(terminal["status"], "completed");
        assert_eq!(terminal["usage"], usage.responses_usage());
        assert_eq!(terminal["output"][0]["type"], "function_call");
        assert_eq!(terminal["output"][0]["name"], "exec_command");
        let completion = completions.try_recv().unwrap();
        assert_eq!(completion.input_tokens, usage.uncached_input());
        assert_eq!(completion.cache_read_tokens, usage.cache_read_tokens);
        assert_eq!(completion.cache_write_tokens, usage.cache_write_tokens);
        assert_eq!(completion.cursor_usage.as_ref().unwrap().complete(), counters.is_some());

        let message = acc.into_message_json("msg_fixture", "claude-fixture");
        if counters.is_none() {
            assert!(message["usage"]["cache_read_input_tokens"].is_null());
            assert!(message["usage"]["input_tokens"].is_u64());
        }
        let handle = CursorUsageHandle::default();
        handle.set(usage.clone());
        let mut response = Json(message).into_response();
        response.extensions_mut().insert(handle);
        let response = wrap_anthropic_as_responses(response, "claude-fixture").await;
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["usage"], terminal["usage"]);
        assert_eq!(json["output"][0]["name"], "exec_command");
    }
}

#[tokio::test]
async fn dropped_response_body_is_abandoned_not_failed() {
    let (monitor, mut completions) = MonitorHandle::with_completion_channel();
    let request_id = "client-cancelled";
    monitor.request_started(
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
fn configured_advertised_models_are_trimmed_and_deduplicated() {
    assert_eq!(
        parse_advertised_models(" claude-opus-4-7,claude-opus-4-8,claude-opus-4-7, claude-opus-5 ",),
        Some(vec![
            "claude-opus-4-7".to_string(),
            "claude-opus-4-8".to_string(),
            "claude-opus-5".to_string(),
        ])
    );
    assert_eq!(parse_advertised_models(" , , "), None);
    assert_eq!(advertised_surface_model("fable", "cursor"), "claude-fable-5-1[1m]");
    assert_eq!(advertised_surface_model("gpt-5.6-sol", "codex"), "gpt-5.6-sol");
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

#[tokio::test]
async fn wrap_anthropic_json_502_unpaid_invoice_becomes_429() {
    let response = json_error(
        StatusCode::BAD_GATEWAY,
        "api_error",
        "Connect error 429: ERROR_RATE_LIMITED: You have an unpaid invoice — pay your invoice. \
         [resource_exhausted]",
    );
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(wrapped.status(), StatusCode::TOO_MANY_REQUESTS);
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "rate_limit_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("unpaid invoice"),
        "{body}"
    );
}

#[tokio::test]
async fn wrap_anthropic_rate_limit_sse_becomes_http_429() {
    let sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"model\":",
        "\"cursor-grok-4.5-high-fast\"}}\n\n",
        "event: error\n",
        "data: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"Connect \
         error 429: ERROR_RATE_LIMITED: You have an unpaid invoice — pay your invoice. \
         [resource_exhausted]\"}}\n\n",
    );
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from(sse))
        .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(
        wrapped.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "grok-build treats streamed server_error as HTTP 500 'our side'"
    );
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "rate_limit_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("unpaid invoice"),
        "{body}"
    );
}

#[tokio::test]
async fn wrap_anthropic_json_502_geo_block_becomes_403() {
    let response = json_error(
        StatusCode::BAD_GATEWAY,
        "api_error",
        "Connect error 502: ERROR_OPENAI: This model is not available in your country or region \
         [internal]",
    );
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(wrapped.status(), StatusCode::FORBIDDEN);
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "permission_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("country or region"),
        "{body}"
    );
}

#[tokio::test]
async fn wrap_anthropic_json_502_unsupported_region_zh_becomes_403() {
    let response = json_error(
        StatusCode::BAD_GATEWAY,
        "api_error",
        "Connect error 502: 不支持的国家/区域 [internal]",
    );
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(wrapped.status(), StatusCode::FORBIDDEN);
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "permission_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("不支持的国家/区域"),
        "{body}"
    );
}

#[tokio::test]
async fn wrap_anthropic_geo_sse_becomes_http_403() {
    let sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"model\":",
        "\"cursor-grok-4.5-high-fast\"}}\n\n",
        "event: error\n",
        "data: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Connect error \
         502: This model is not available in your country or region [internal]\"}}\n\n",
    );
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from(sse))
        .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(wrapped.status(), StatusCode::FORBIDDEN);
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "permission_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("country or region"),
        "{body}"
    );
}

#[tokio::test]
async fn wrap_anthropic_delayed_geo_sse_becomes_http_403() {
    let first = "event: message_start\ndata: \
                 {\"type\":\"message_start\",\"message\":{\"model\":\"cursor-grok-4.5-high-fast\"\
                 }}\n\n";
    let second = "event: error\ndata: \
                  {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Connect \
                  error 502: This model is not available in your country or region \
                  [internal]\"}}\n\n";
    let (tx, rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
    tokio::spawn(async move {
        let _ = tx.send(bytes::Bytes::from(first)).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let _ = tx.send(bytes::Bytes::from(second)).await;
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|chunk| (Ok::<_, std::convert::Infallible>(chunk), rx))
    });
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from_stream(stream))
        .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(
        wrapped.status(),
        StatusCode::FORBIDDEN,
        "pre-output geo errors after message_start must still become HTTP 403, not streamed 200"
    );
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "permission_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("country or region"),
        "{body}"
    );
}

#[tokio::test]
async fn rewrite_preserves_retry_after_when_status_stays_429() {
    let response = Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::RETRY_AFTER, "7")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"rate_limit_error","message":"You have an unpaid invoice"}}"#,
            ))
            .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(wrapped.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        wrapped
            .headers()
            .get(http::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("7"),
        "grok-build honors Retry-After on 429"
    );
}

#[tokio::test]
async fn rewrite_preserves_retry_after_when_502_invoice_becomes_429() {
    let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::RETRY_AFTER, "5")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"api_error","message":"Connect error 429: You have an unpaid invoice"}}"#,
            ))
            .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(wrapped.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        wrapped
            .headers()
            .get(http::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("5")
    );
}

#[tokio::test]
async fn rewrite_classifies_detail_only_cursor_error() {
    let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"api_error","message":"Cursor upstream HTTP 502","detail":"Cursor error 429: ERROR_RESOURCE_EXHAUSTED: provider unavailable [resource_exhausted]"}}"#,
            ))
            .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(
        wrapped.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "detail-only Cursor status must not remain a generic 502"
    );
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("ERROR_RESOURCE_EXHAUSTED"),
        "detail text must be preserved: {body}"
    );
}

#[tokio::test]
async fn rewrite_classifies_detail_only_ambiguous_error_as_conflict() {
    let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"type":"error","error":{"type":"api_error","message":"Cursor upstream HTTP 502","detail":"Cursor stream produced no useful progress; upstream transport remained live, so completion is ambiguous"}}"#,
            ))
            .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(
        wrapped.status(),
        StatusCode::CONFLICT,
        "detail-only acceptance ambiguity must become HTTP 409"
    );
}

#[tokio::test]
async fn wrap_anthropic_live_open_timeout_sse_becomes_http_409() {
    let sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"model\":",
        "\"cursor-grok-4.5-high-fast\"}}\n\n",
        "event: error\n",
        "data: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Cursor error \
         504: Cursor live open timed out after 20s\"}}\n\n",
    );
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from(sse))
        .unwrap();
    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.5-high-fast").await;
    assert_eq!(
        wrapped.status(),
        StatusCode::CONFLICT,
        "ambiguous live open must be JSON 409 before SSE 200, not grok 500"
    );
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("timed out after 20s"),
        "{body}"
    );
}

#[tokio::test]
async fn wrap_anthropic_late_ambiguous_completion_is_non_retryable_after_http_200() {
    let first = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"model\":\"cursor-grok-4.6-xhigh-fast\"\
         }}\n\n",
        "event: ping\n",
        "data: {\"type\":\"ping\"}\n\n",
    );
    let second = concat!(
        "event: error\n",
        "data: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Cursor stream \
         produced no useful progress; upstream transport remained live, so completion is \
         ambiguous\"}}\n\n",
    );
    let (tx, rx) = tokio::sync::mpsc::channel::<bytes::Bytes>(2);
    tokio::spawn(async move {
        let _ = tx.send(bytes::Bytes::from(first)).await;
        tokio::time::sleep(Duration::from_millis(25)).await;
        let _ = tx.send(bytes::Bytes::from(second)).await;
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|chunk| (Ok::<_, std::convert::Infallible>(chunk), rx))
    });
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from_stream(stream))
        .unwrap();

    let wrapped = wrap_anthropic_as_responses(response, "cursor-grok-4.6-xhigh-fast").await;
    assert_eq!(
        wrapped.status(),
        StatusCode::OK,
        "HTTP status is immutable once keepalive streaming has begun"
    );
    let bytes = axum::body::to_bytes(wrapped.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(text.contains("\"type\":\"response.failed\""), "{text}");
    assert!(text.contains("\"code\":\"invalid_request\""), "{text}");
    assert!(
        !text.contains("\"code\":\"server_error\""),
        "late ambiguity must not enter grok-build's retryable HTTP-500 path: {text}"
    );
}
