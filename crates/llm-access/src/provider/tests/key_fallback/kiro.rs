//! Exercise Kiro native faults through the same model-chain and Usage owner as
//! Codex.
use llm_access_core::provider::ProviderType;

use super::*;

#[derive(Clone, Copy, Debug)]
enum Fault {
    Http(u16, &'static str),
    HeadersTimeout,
    StreamTimeout,
    PartialText,
    PartialTool,
}

async fn fixture_response(fault: Fault) -> Response {
    match fault {
        Fault::Http(status, message) => (
            StatusCode::from_u16(status).expect("status"),
            Json(json!({"error":{"message":message}})),
        )
            .into_response(),
        Fault::HeadersTimeout => {
            tokio::time::sleep(Duration::from_secs(1)).await;
            StatusCode::GATEWAY_TIMEOUT.into_response()
        },
        Fault::StreamTimeout | Fault::PartialText | Fault::PartialTool => {
            let mut frames = vec![kiro_event_frame(
                "reasoningContentEvent",
                &json!({"text":"reasoning", "signature":"signed-first"}),
            )];
            if matches!(fault, Fault::PartialText) {
                frames.push(kiro_event_frame(
                    "reasoningContentEvent",
                    &json!({"text":"more reasoning"}),
                ));
                frames.push(kiro_event_frame(
                    "assistantResponseEvent",
                    &json!({"content":"partial prefix "}),
                ));
            }
            if matches!(fault, Fault::PartialTool) {
                frames.push(kiro_event_frame("toolUseEvent", &json!({"toolUseId":"must-not-execute", "name":"Bash", "input":"{\"command\":\"echo should-not-run\"}", "stop":true})));
            }
            let bytes = Bytes::from(kiro_eventstream_body(frames));
            let stream = async_stream::stream! {
                yield Ok::<Bytes, std::io::Error>(bytes);
                if matches!(fault, Fault::StreamTimeout) {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                yield Ok(Bytes::from(kiro_eventstream_body(vec![kiro_model_temporarily_unavailable_frame()])));
            };
            (
                [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
                Body::from_stream(stream),
            )
                .into_response()
        },
    }
}

async fn exercise(
    fault: Fault,
    enabled: bool,
    stream: bool,
) -> (u16, String, Vec<serde_json::Value>, usize, Vec<llm_access_core::usage::UsageEvent>) {
    exercise_with_targets(fault, enabled, stream, TargetFixture {
        first_status: 503,
        second_status: 200,
        ..Default::default()
    })
    .await
}

async fn exercise_with_targets(
    fault: Fault,
    enabled: bool,
    stream: bool,
    fixture: TargetFixture,
) -> (u16, String, Vec<serde_json::Value>, usize, Vec<llm_access_core::usage::UsageEvent>) {
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let app = Router::new().route(
        "/generateAssistantResponse",
        post(move || {
            calls.fetch_add(1, Ordering::SeqCst);
            fixture_response(fault)
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let primary = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("primary");
    });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", url);
    let managed = fixture.calls.clone();
    let (mut state, store, fallback) = setup(fixture).await;
    store.codex_fallback.lock().expect("key config").enabled = enabled;
    let mut route = static_kiro_route();
    route.model_name_map_json = r#"{"claude-opus-5.5":"claude-opus-4-6"}"#.into();
    route.upstream_headers_timeout_ms = 50;
    route.stream_idle_timeout_ms = 50;
    route.request_max_concurrency = Some(1);
    state.route_store = Arc::new(StaticRouteStore {
        kiro_route: route,
        codex_route: codex_route_for_account("unused", "unused"),
    });
    let request = Request::builder()
        .method("POST")
        .uri("/api/kiro-gateway/v1/messages")
        .header(header::AUTHORIZATION, "Bearer valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"model":"claude-opus-5.5", "max_tokens":4096, "stream":stream,
            "thinking":{"type":"adaptive"}, "messages":[{"role":"user","content":"hello"}]})
            .to_string(),
        ))
        .expect("request");
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        super::super::super::provider_entry(state, request),
    )
    .await
    .expect("bounded request");
    let status = response.status().as_u16();
    let body =
        tokio::time::timeout(Duration::from_secs(10), to_bytes(response.into_body(), 1024 * 1024))
            .await
            .expect("bounded stream")
            .expect("body");
    wait_for_usage_event_count(&store, 1).await;
    let observed = managed
        .lock()
        .expect("managed calls")
        .iter()
        .map(|(_, body)| body.clone())
        .collect();
    let events = store.usage_events.lock().expect("usage").clone();
    primary.abort();
    fallback.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    (
        status,
        String::from_utf8(body.to_vec()).expect("utf8"),
        observed,
        count.load(Ordering::SeqCst),
        events,
    )
}

#[tokio::test]
async fn kiro_native_http_and_timeout_failures_reuse_cursor_then_gemini_chain() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for fault in [
        Fault::Http(502, "upstream unavailable"),
        Fault::Http(502, "tcp connect error: Connection refused (os error 111)"),
        Fault::Http(503, "upstream overloaded"),
        Fault::Http(403, "account is disabled"),
        Fault::HeadersTimeout,
        Fault::StreamTimeout,
    ] {
        let (status, body, calls, primary_count, events) = exercise(fault, true, true).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            calls
                .iter()
                .map(|body| body["model"].as_str().expect("model"))
                .collect::<Vec<_>>(),
            vec!["grok-4.7", "gemini-3.8-flash-tiered"],
            "{body}"
        );
        assert_eq!(
            primary_count, 1,
            "a configured next layer avoids repeated native header waits: {fault:?}"
        );
        assert_eq!(body.matches("event: message_start").count(), 1);
        assert_eq!(body.matches("event: message_stop").count(), 1);
        assert!(!body.contains("event: error"), "{body}");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].provider_type, ProviderType::Kiro);
        assert_eq!(events[0].model.as_deref(), Some("claude-opus-5.5"));
        assert_eq!(events[0].status_code, 200);
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts.len(), 3, "{attempts:?}");
        assert!(attempts[0]["status_code"].as_u64().expect("status") >= 400);
        assert_eq!(attempts[1]["status_code"], 503);
        assert_eq!(attempts[2]["status_code"], 200);
    }
}

#[tokio::test]
async fn kiro_partial_output_fallback_does_not_replay_failed_tools_or_break_block_lifecycle() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for fault in [Fault::PartialText, Fault::PartialTool] {
        let (_, body, calls, _, events) = exercise(fault, true, true).await;
        assert_eq!(calls.len(), 2, "{body}");
        assert!(!body.contains("must-not-execute"), "failed tool attempt must stay buffered");
        let mut open = std::collections::BTreeSet::new();
        let mut used = std::collections::BTreeSet::new();
        for line in body.lines().filter_map(|line| line.strip_prefix("data: ")) {
            let event: serde_json::Value = serde_json::from_str(line).expect("SSE JSON");
            let index = event["index"].as_i64().unwrap_or(-1);
            match event["type"].as_str() {
                Some("content_block_start") => {
                    assert!(used.insert(index));
                    assert!(open.insert(index));
                },
                Some("content_block_delta") => {
                    assert!(open.contains(&index), "delta after stop: {event}")
                },
                Some("content_block_stop") => assert!(open.remove(&index)),
                Some("message_stop") => assert!(open.is_empty()),
                _ => {},
            }
        }
        assert_eq!(events[0].status_code, 200);
        assert_eq!(request_attempts(&events[0]).len(), 3);
    }
}

#[tokio::test]
async fn kiro_content_policy_and_unclassified_permission_errors_are_terminal() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for (status, message) in
        [(403, "content policy refusal"), (503, "content policy refusal"), (403, "Forbidden")]
    {
        let (returned, body, calls, _, events) =
            exercise(Fault::Http(status, message), true, false).await;
        assert_eq!(returned, status, "{body}");
        assert!(calls.is_empty());
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, i64::from(status));
    }
}

#[tokio::test]
async fn kiro_json_fallback_preserves_anthropic_protocol() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, body, calls, _, events) =
        exercise(Fault::Http(502, "unavailable"), true, false).await;
    assert_eq!(status, 200);
    let body: serde_json::Value = serde_json::from_str(&body).expect("response JSON");
    assert_eq!(body["type"], "message");
    assert_eq!(body["content"][0]["text"], "hello");
    assert_eq!(calls.len(), 2);
    assert_eq!(request_attempts(&events[0]).len(), 3);
}

#[tokio::test]
async fn kiro_disabled_fallback_keeps_the_native_error() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, _, calls, _, events) =
        exercise(Fault::Http(502, "unavailable"), false, false).await;
    assert_eq!(status, 502);
    assert!(calls.is_empty());
    assert_eq!(events.len(), 1);
    assert!(!events[0]
        .routing_diagnostics_json
        .as_deref()
        .unwrap_or_default()
        .contains("codex_request_chain"));
}

#[tokio::test]
async fn kiro_node_terminal_errors_advance_to_the_next_model() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for (status, message) in [
        (403, "invalid_api_key"),
        (403, "quota_exceeded"),
        (400, "unsupported model parameter"),
        (404, "model unavailable"),
        (413, "Prompt is too long: input exceeds context window"),
        (422, "unsupported tool schema"),
    ] {
        let (returned, body, calls, count, events) =
            exercise(Fault::Http(status, message), true, false).await;
        assert_eq!(returned, 200, "{body}");
        assert_eq!(count, 1, "a node-terminal error must not retry the same node");
        assert_eq!(calls.len(), 2);
        assert_eq!(events.len(), 1);
        assert_eq!(request_attempts(&events[0])[0]["status_code"], status);
    }
}

#[tokio::test]
async fn kiro_admission_and_client_cancellation_do_not_enter_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let app = Router::new()
        .route("/generateAssistantResponse", post(|| fixture_response(Fault::StreamTimeout)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let primary = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("primary");
    });
    let fixture = TargetFixture {
        first_status: 503,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, fallback) = setup(fixture).await;
    let mut route = static_kiro_route();
    route.request_max_concurrency = Some(1);
    state.route_store = Arc::new(StaticRouteStore {
        kiro_route: route,
        codex_route: codex_route_for_account("unused", "unused"),
    });
    let request = |valid| {
        Request::builder().method("POST").uri("/api/kiro-gateway/v1/messages")
        .header(header::AUTHORIZATION,"Bearer valid-secret").header(header::CONTENT_TYPE,"application/json")
        .body(Body::from(if valid { json!({"model":"claude-opus-4-6","max_tokens":4096,"thinking":{"type":"adaptive"},"stream":true,"messages":[{"role":"user","content":"hello"}]}).to_string() } else { "{}".into() })).expect("request")
    };
    let invalid = super::super::super::provider_entry(state.clone(), request(false)).await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    drop(invalid);
    let first = super::super::super::provider_entry(state.clone(), request(true)).await;
    assert_eq!(first.status(), StatusCode::OK);
    let second = super::super::super::provider_entry(state, request(true)).await;
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(second);
    drop(first);
    wait_for_usage_event_count(&store, 3).await;
    let events = store.usage_events.lock().expect("usage").clone();
    assert!(events.iter().any(|event| event.status_code == 499));
    assert!(calls.lock().expect("fallback calls").is_empty());
    primary.abort();
    fallback.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn kiro_downstream_node_errors_advance_but_policy_denials_stop() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for status in [400, 403, 404, 413, 422] {
        let (status, body, calls, _, events) =
            exercise_with_targets(Fault::Http(502, "unavailable"), true, false, TargetFixture {
                first_status: status,
                first_error: (status == 403).then(|| "invalid_api_key".into()),
                second_status: 200,
                ..Default::default()
            })
            .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(calls.len(), 2);
        assert_eq!(request_attempts(&events[0]).len(), 3);
    }
    let (status, _, calls, _, events) =
        exercise_with_targets(Fault::Http(502, "unavailable"), true, false, TargetFixture {
            first_status: 503,
            first_error: Some("content policy refusal".into()),
            second_status: 200,
            ..Default::default()
        })
        .await;
    assert_eq!(status, 503);
    assert_eq!(calls.len(), 1);
    assert_eq!(request_attempts(&events[0]).len(), 2);
}

#[tokio::test]
async fn exhausted_kiro_fallback_context_error_still_triggers_client_compaction() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, body, calls, _, _) =
        exercise_with_targets(Fault::Http(413, "Prompt is too long"), true, false, TargetFixture {
            first_status: 413,
            second_status: 413,
            ..Default::default()
        })
        .await;
    assert_eq!(status, 413);
    assert_eq!(calls.len(), 2);
    let body: serde_json::Value = serde_json::from_str(&body).expect("error JSON");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(body["error"]["message"]
        .as_str()
        .expect("message")
        .contains("Prompt is too long"));
    assert!(body["error"]["message"]
        .as_str()
        .expect("message")
        .contains("context window"));
}
