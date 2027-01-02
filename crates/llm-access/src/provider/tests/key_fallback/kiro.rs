//! Exercise Kiro native faults through the shared fallback chain and usage
//! recorder.

use llm_access_core::provider::ProviderType;

use super::*;

#[derive(Clone, Copy, Debug)]
enum Fault {
    CatalogMiss,
    Success,
    Http(u16, &'static str),
    HeadersTimeout,
    StreamTimeout,
    ThinkingTimeout,
    HiddenThinkingStall,
    DisabledThinkingThenLateText,
    PartialText,
    PartialTool,
    TextTruncated,
    TextServiceError,
    TextTransportError,
    PreludeTimeout,
    PreludeServiceError,
    PreludeCapacityError,
    PreludeContextError,
    Refusal,
    LateRefusal,
    RefusalAfterToolResult,
}

async fn fixture_response(fault: Fault) -> Response {
    match fault {
        Fault::CatalogMiss => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        Fault::Success => (
            [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
            kiro_eventstream_body(vec![
                kiro_event_frame("assistantResponseEvent", &json!({"content":"native success"})),
                kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
            ]),
        )
            .into_response(),
        Fault::Http(status, message) => {
            let mut response = (
                StatusCode::from_u16(status).expect("status"),
                Json(json!({"error":{"message":message}})),
            )
                .into_response();
            if matches!(status, 429 | 503 | 504) {
                response.headers_mut().insert(
                    "x-amzn-kiro-ratelimit-retry-after",
                    header::HeaderValue::from_static("1"),
                );
            }
            response
        },
        Fault::Refusal | Fault::LateRefusal | Fault::RefusalAfterToolResult => {
            let stream = async_stream::stream! {
                if matches!(fault, Fault::LateRefusal) {
                    yield Ok::<Bytes, std::io::Error>(Bytes::from(kiro_event_frame(
                        "assistantResponseEvent", &json!({"content":"discarded native answer"}),
                    )));
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                yield Ok(Bytes::from(kiro_eventstream_body(vec![
                    kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
                    kiro_event_frame("metadataEvent", &json!({
                        "stopReason":"REFUSAL",
                        "stopDetails":{"refusal":{"category":"content_filter"}},
                        "tokenUsage":{"uncachedInputTokens":10,"outputTokens":2}
                    })),
                ])));
            };
            (
                [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
                Body::from_stream(stream),
            )
                .into_response()
        },
        Fault::HiddenThinkingStall | Fault::DisabledThinkingThenLateText => {
            let stream = async_stream::stream! {
                yield Ok::<Bytes, std::io::Error>(Bytes::from(kiro_event_frame(
                    "reasoningContentEvent", &json!({"text":"hidden reasoning"}),
                )));
                if matches!(fault, Fault::HiddenThinkingStall) {
                    std::future::pending::<()>().await;
                }
                tokio::time::sleep(Duration::from_secs(21)).await;
                yield Ok(Bytes::from(kiro_eventstream_body(vec![
                    kiro_event_frame("assistantResponseEvent", &json!({"content":"native success"})),
                    kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
                ])));
            };
            (
                [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
                Body::from_stream(stream),
            )
                .into_response()
        },
        Fault::HeadersTimeout => {
            tokio::time::sleep(Duration::from_secs(1)).await;
            StatusCode::GATEWAY_TIMEOUT.into_response()
        },
        Fault::PreludeTimeout
        | Fault::PreludeServiceError
        | Fault::PreludeCapacityError
        | Fault::PreludeContextError => {
            let stream = async_stream::stream! {
                yield Ok::<Bytes, std::io::Error>(Bytes::from(kiro_event_frame(
                    "metadataEvent", &json!({}),
                )));
                // Pass preflight without committing any user-visible output.
                tokio::time::sleep(Duration::from_millis(20)).await;
                match fault {
                    Fault::PreludeTimeout => tokio::time::sleep(Duration::from_secs(1)).await,
                    Fault::PreludeServiceError => yield Ok(Bytes::from(kiro_event_frame(
                        "serviceUnavailableError", &json!({"message":"temporarily unavailable"}),
                    ))),
                    Fault::PreludeCapacityError => yield Ok(Bytes::from(kiro_model_temporarily_unavailable_frame())),
                    Fault::PreludeContextError => yield Ok(Bytes::from(kiro_exception_frame(
                        "ContentLengthExceededException", "Input content length exceeds threshold.",
                    ))),
                    _ => unreachable!(),
                }
            };
            (
                [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
                Body::from_stream(stream),
            )
                .into_response()
        },
        Fault::TextTruncated | Fault::TextServiceError | Fault::TextTransportError => {
            let stream = async_stream::stream! {
                yield Ok::<Bytes, std::io::Error>(Bytes::from(kiro_event_frame(
                    "assistantResponseEvent", &json!({"content":"already visible "}),
                )));
                // Let the first output pass the native preflight before the fault.
                tokio::time::sleep(Duration::from_millis(20)).await;
                match fault {
                    Fault::TextServiceError => yield Ok(Bytes::from(kiro_event_frame(
                        "serviceUnavailableError", &json!({"message":"temporarily unavailable"}),
                    ))),
                    Fault::TextTransportError => yield Err(std::io::Error::other("connection lost")),
                    _ => {},
                }
            };
            (
                [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
                Body::from_stream(stream),
            )
                .into_response()
        },
        Fault::StreamTimeout | Fault::ThinkingTimeout | Fault::PartialText | Fault::PartialTool => {
            let mut frames = if matches!(fault, Fault::StreamTimeout) {
                vec![]
            } else {
                vec![kiro_event_frame(
                    "reasoningContentEvent",
                    &json!({"text":"reasoning", "signature":"signed-first"}),
                )]
            };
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
                if matches!(fault, Fault::StreamTimeout | Fault::ThinkingTimeout) {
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
    exercise_with_tool(fault, enabled, stream, fixture, None, false).await
}

async fn exercise_with_tool(
    fault: Fault,
    enabled: bool,
    stream: bool,
    fixture: TargetFixture,
    tool: Option<(&str, bool)>,
    restrict_unknown: bool,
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
    let app = app.route(
        "/List-Available-Models",
        axum::routing::get(|| async { axum::Json(json!({"models":[{"modelId":"other-model"}]})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let primary = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("primary");
    });
    if matches!(fault, Fault::CatalogMiss) {
        super::super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &url);
    }
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", url);
    let managed = fixture.calls.clone();
    let (mut state, store, fallback) = setup(fixture).await;
    state.block_unknown_with_system = restrict_unknown;
    store.fallback.lock().expect("key config").enabled = enabled;
    let mut route = static_kiro_route();
    route.model_name_map_json = r#"{"claude-opus-5.5":"claude-opus-4-6"}"#.into();
    route.upstream_headers_timeout_ms = 50;
    let delayed_first_output =
        matches!(fault, Fault::HiddenThinkingStall | Fault::DisabledThinkingThenLateText);
    route.stream_idle_timeout_ms = if delayed_first_output { 60_000 } else { 50 };
    route.request_max_concurrency = Some(1);
    state.route_store = Arc::new(StaticRouteStore {
        kiro_route: route,
    });
    let mut body = json!({
        "model":"claude-opus-5.5", "max_tokens":4096, "stream":stream,
        "system":"x-anthropic-billing-header: cch=volatile;\nKeep stable instructions.",
        "thinking":match fault {
            Fault::HiddenThinkingStall => json!({"type":"adaptive","display":"omitted"}),
            Fault::DisabledThinkingThenLateText => json!({"type":"disabled"}),
            _ => json!({"type":"adaptive"}),
        },
        "messages":[{"role":"user","content":"hello"}],
    });
    if let Some((name, probe)) = tool {
        body["tools"] = json!([{"name":name, "description":"Fixture tool",
            "input_schema":{"type":"object","properties":{}}}]);
        body["system"] = if probe {
            json!("You are a helpful assistant.")
        } else {
            json!(format!(
            "You are Codex, an agent based on GPT-6.\n<skills_instructions>\n- guide: {} (file: \
             r0/guide/SKILL.md)\n</skills_instructions>\nKeep our bilingual \
             index.\n<project-context>Keep stable instructions.</project-context>",
            "Verbose skill description. ".repeat(80)
        ))
        };
    }
    if matches!(fault, Fault::RefusalAfterToolResult) {
        body["tools"] = json!([{"name":"Read", "input_schema":{"type":"object"}}]);
        body["messages"] = json!([
            {"role":"user","content":"Read my landscape image metadata."},
            {"role":"assistant","content":[{"type":"tool_use","id":"image-read","name":"Read","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"image-read","content":"96x64 PNG"}]},
            {"role":"user","content":"Use that size for the video."},
        ]);
    }
    let request = Request::builder()
        .method("POST")
        .uri("/api/kiro-gateway/v1/messages")
        .header(header::AUTHORIZATION, "Bearer valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-session-id", "refusal-chain-session")
        .header(header::USER_AGENT, "Codex_CLI_RS/1.0 (private-machine)")
        .body(Body::from(body.to_string()))
        .expect("request");
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        super::super::super::provider_entry(state, request),
    )
    .await
    .expect("bounded request");
    let status = response.status().as_u16();
    if delayed_first_output {
        // Cross the first-output deadline while staying inside the idle budget.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(22)).await;
        tokio::time::resume();
    }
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
    if matches!(fault, Fault::Refusal | Fault::LateRefusal | Fault::RefusalAfterToolResult) {
        let attempts = request_attempts(&events[0]);
        let sends = attempts[0]["routing_diagnostics_json"]["protocol_attempts"]
            .as_array()
            .expect("native sends");
        assert_eq!(sends.len(), 1, "{fault:?} stream={stream} sends={sends:?}");
        assert_eq!(sends[0]["protocol"], "kiro_generate");
        assert_eq!(sends[0]["status_code"], 200, "HTTP success with a refusal in the body");
        assert!(store
            .moderation_records
            .lock()
            .expect("moderation records")
            .is_empty());
        assert!(!events[0].session_blocked);
    }
    if matches!(fault, Fault::CatalogMiss) {
        std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
        super::super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    }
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
async fn direct_availability_check_with_an_idle_tool_still_reaches_the_model() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, body, calls, primary, events) = exercise_with_tool(
        Fault::Http(502, "unavailable"),
        true,
        false,
        TargetFixture {
            first_status: 200,
            ..Default::default()
        },
        Some(("private_fixture_tool", true)),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(primary > 0);
    assert_eq!(calls.len(), 1);
    assert_eq!(events.len(), 1);
    let diagnostics: serde_json::Value = serde_json::from_str(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("json");
    assert_eq!(
        diagnostics["harness"]["unknown_policy"],
        json!({
            "source":"system", "blocked":false, "availability_probe":true
        })
    );
    assert!(calls[0]
        .to_string()
        .contains("You are a helpful assistant."));
}

#[tokio::test]
async fn original_harness_controls_compaction_across_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for (tool, id, restrict) in [
        ("exec_command", "codex", true),
        ("private_fixture_tool", "unknown", false),
        ("private_fixture_tool", "unknown", true),
    ] {
        let (status, body, calls, primary, events) = exercise_with_tool(
            Fault::Http(502, "unavailable"),
            true,
            false,
            TargetFixture {
                first_status: 503,
                second_status: 200,
                ..Default::default()
            },
            Some((tool, false)),
            restrict,
        )
        .await;
        if restrict && id == "unknown" {
            assert_eq!(status, 403, "{body}");
            assert_eq!(primary, 0);
            assert!(calls.is_empty());
            let [event] = events.as_slice() else { panic!("expected one local rejection") };
            assert_eq!(event.status_code, 403);
            assert_eq!(event.model.as_deref(), Some("claude-opus-5.5"));
            assert!(!event.session_blocked);
            assert!(event.usage_missing && event.credit_usage_missing);
            assert!(event.full_request_json.is_none() && event.client_request_body_json.is_none());
            let raw = event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics");
            let diagnostics: serde_json::Value = serde_json::from_str(raw).expect("diagnostics");
            assert_eq!(
                diagnostics["harness"]["unknown_policy"],
                json!({"source":"system","blocked":true})
            );
            assert_eq!(diagnostics["harness"]["client"]["id"], "codex");
            assert!(!raw.contains(tool) && !raw.contains("Verbose skill"));
            assert!(body.contains("unknown_harness_with_system"));
            continue;
        }
        assert_eq!(status, 200, "{body}");
        assert_eq!(calls.len(), 2);
        assert_eq!(events.len(), 1);
        let raw = events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics");
        let diagnostics: serde_json::Value = serde_json::from_str(raw).expect("json");
        let harness = &diagnostics["harness"];
        assert_eq!(harness["id"], id);
        assert_eq!(harness["tool_count"], 1);
        assert_eq!(harness["client"]["id"], "codex");
        assert!(!harness.to_string().contains("private-machine"));
        assert_eq!(harness["base_blocks"], usize::from(id == "codex"));
        let template = llm_access_core::client_instructions::preview(raw);
        assert_eq!(template.is_some(), id == "codex");
        if let Some(short) = &template {
            assert!(short.contains("Requested model: claude-opus-5.5"));
            assert!(!short.contains("grok"));
        }
        assert_eq!(harness["skill_blocks"], usize::from(id == "codex"));
        assert_eq!(harness["signature"].as_str().map(str::len), Some(24));
        assert!(!harness.to_string().contains(tool));
        assert_eq!(request_attempts(&events[0]).len(), 3);
        for call in calls {
            let wire = call.to_string();
            assert!(wire.contains("Keep stable instructions."));
            assert!(wire.contains("Keep our bilingual index."));
            assert_eq!(wire.matches("Requested model: claude-opus-5.5").count(), usize::from(id == "codex"));
            assert_eq!(wire.contains("based on GPT-6"), id == "unknown");
            assert!(!wire.contains("Requested model: grok"));
            assert!(wire.contains("grok-4."));
            assert_eq!(wire.contains("Verbose skill description."), id == "unknown");
            assert_eq!(wire.matches("r0/guide/SKILL.md").count(), 1);
        }
    }
}

#[tokio::test]
async fn kiro_upstream_refusal_advances_the_chain_without_banning_on_success() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for (fault, stream) in
        [(Fault::Refusal, false), (Fault::Refusal, true), (Fault::LateRefusal, false)]
    {
        let (status, body, calls, count, events) = exercise(fault, true, stream).await;
        assert_eq!(status, 200, "{fault:?}: {body}");
        assert_eq!(count, 1, "a content refusal must not rotate native accounts");
        assert_eq!(calls.len(), 2, "both configured fallback targets must run");
        assert!(!body.contains("discarded native answer"), "{body}");
        assert!(!body.contains("permission_error"), "{body}");
        assert_eq!(events[0].status_code, 200);
        assert!(!events[0].session_blocked);
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts.len(), 3);
        assert_eq!(attempts[0]["status_code"], 403);
        if matches!(fault, Fault::Refusal) && stream {
            assert_eq!(attempts[0]["credit_usage"], "0.25");
            assert_eq!(attempts[0]["output_tokens"], 2);
        }
        assert_eq!(attempts[1]["status_code"], 503);
        assert_eq!(attempts[2]["status_code"], 200);
        if stream {
            assert_eq!(body.matches("event: message_start").count(), 1);
            assert_eq!(body.matches("event: message_stop").count(), 1);
        }
    }
}

#[tokio::test]
async fn kiro_upstream_refusal_preserves_failed_fallback_without_banning() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for (fault, stream) in
        [(Fault::Refusal, false), (Fault::Refusal, true), (Fault::LateRefusal, false)]
    {
        let (_, body, calls, count, events) =
            exercise_with_targets(fault, true, stream, TargetFixture {
                first_status: 503,
                second_status: 502,
                ..Default::default()
            })
            .await;
        assert_eq!(count, 1);
        assert_eq!(calls.len(), 2, "the native refusal must not stop the chain: {body}");
        assert!(!body.contains("discarded native answer"));
        assert!(events[0].status_code >= 400);
        assert!(!events[0].session_blocked);
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts.len(), 3);
        assert_eq!(
            attempts[0]["routing_diagnostics_json"]["kiro_refusals"][0]["upstream_refused"],
            true
        );
        for attempt in &attempts[1..] {
            let fields = &attempt["routing_diagnostics_json"];
            assert!(fields.get("kiro_refusals").is_none());
            assert!(fields.get("kiro_policy_fallback").is_none());
            assert!(fields.get("kiro_context_compaction").is_none());
            assert!(fields.get("kiro_primary_failure").is_some());
        }
    }
}

#[tokio::test]
async fn kiro_refusal_after_emitted_output_terminates_that_stream() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (_, body, calls, count, events) = exercise(Fault::LateRefusal, true, true).await;
    assert_eq!(count, 1);
    assert!(calls.is_empty());
    assert!(body.contains("discarded native answer"), "{body}");
    assert!(body.contains(r#""stop_reason":"refusal""#), "{body}");
    assert_eq!(body.matches("event: message_stop").count(), 1, "{body}");
    assert_eq!(events[0].status_code, 403);
    assert!(!events[0].session_blocked);
    assert_eq!(events[0].stream.stream_completed_cleanly, Some(true));
    assert_eq!(request_attempts(&events[0]).len(), 1);
}

#[tokio::test]
async fn kiro_paired_tool_refusal_cools_once_and_reaches_external_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for stream in [false, true] {
        let (status, body, calls, count, events) =
            exercise(Fault::RefusalAfterToolResult, true, stream).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(count, 1);
        assert_eq!(calls.len(),2);
        assert_eq!(events[0].status_code,200);
        let attempts=request_attempts(&events[0]);
        assert_eq!(attempts.len(),3);
        let guard=&attempts[0]["routing_diagnostics_json"]["kiro_refusal_guard"];
        assert_eq!(guard["action"],"account_cooldown");
        assert_eq!(guard["sample"]["tool_results"],1);
        assert_eq!(guard["window_ms"],3_600_000);
        assert_eq!(attempts[0]["status_code"],403);
        assert!(attempts[1]["routing_diagnostics_json"].get("kiro_refusal_guard").is_none());
    }
}

#[tokio::test]
async fn kiro_first_output_deadline_advances_past_hidden_thinking() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (_, body, calls, count, events) = exercise(Fault::HiddenThinkingStall, true, true).await;
    assert_eq!(count, 1);
    assert_eq!(calls.len(), 2);
    assert!(!body.contains("hidden reasoning"), "{body}");
    assert_eq!(body.matches("event: message_start").count(), 1, "{body}");
    assert_eq!(body.matches("event: message_stop").count(), 1, "{body}");
    let attempts = request_attempts(&events[0]);
    assert_eq!(attempts[0]["status_code"], 504);
    assert_eq!(attempts[0]["account_name"], "kiro-a");
    assert_eq!(attempts[0]["error_class"], "kiro_first_output_timeout");
    assert_eq!(attempts[0]["downstream_disconnect"], false);
    assert_eq!(
        attempts[0]["routing_diagnostics_json"]["kiro_timeouts"]["events"][0]["phase"],
        "response_first_content"
    );
    assert_eq!(events[0].status_code, 200);
}

#[tokio::test]
async fn kiro_disabled_thinking_keeps_waiting_for_native_output() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, body, calls, count, events) =
        exercise(Fault::DisabledThinkingThenLateText, true, true).await;
    assert_eq!(status, 200);
    assert_eq!(count, 1);
    assert!(calls.is_empty());
    assert!(body.contains("native success"), "{body}");
    assert!(!body.contains("hidden reasoning"), "{body}");
    assert_eq!(body.matches("event: message_stop").count(), 1, "{body}");
    assert_eq!(events[0].status_code, 200);
    assert_eq!(request_attempts(&events[0]).len(), 1);
}

#[tokio::test]
async fn kiro_native_http_and_timeout_failures_reuse_cursor_then_secondary_chain() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for fault in [
        Fault::Http(429, "rate limit exceeded"),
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
            vec!["grok-4.7", "grok-4.6"],
            "{body}"
        );
        assert_eq!(
            primary_count,
            if matches!(fault, Fault::Http(429, _)) {
                4
            } else if matches!(fault, Fault::StreamTimeout | Fault::Http(502 | 503, _)) {
                3
            } else {
                1
            },
            "retryable transport/server errors recover on the same account before fallback: \
             {fault:?}"
        );
        assert_eq!(body.matches("event: message_start").count(), 1);
        assert_eq!(body.matches("event: message_stop").count(), 1);
        super::super::assert_public_response_model(&body, true, "claude-opus-5.5");
        assert!(!body.contains("event: error"), "{body}");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].provider_type, ProviderType::Kiro);
        assert_eq!(events[0].model.as_deref(), Some("claude-opus-5.5"));
        for call in &calls {
            assert!(!call.to_string().contains("x-anthropic-billing-header:"));
            assert!(call.to_string().contains("Keep stable instructions."));
        }
        let diagnostics: serde_json::Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_ref()
                .expect("Usage diagnostics"),
        )
        .expect("valid diagnostics JSON");
        assert_eq!(diagnostics["harness"]["id"], "no_tools");
        assert!(diagnostics["client_instruction_normalization"].get("harness").is_none());
        assert_eq!(
            diagnostics["client_instruction_normalization"]
                ["stripped_client_billing_metadata_lines"],
            1
        );
        assert_eq!(events[0].status_code, 200);
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts.len(), 3, "{attempts:?}");
        assert!(attempts[0]["status_code"].as_u64().expect("status") >= 400);
        if matches!(fault, Fault::HeadersTimeout) {
            assert_eq!(attempts[0]["status_code"], 504);
            assert_eq!(attempts[0]["retry"]["same_account_retry_count"], 0);
            assert_eq!(
                attempts[0]["routing_diagnostics_json"]["kiro_timeouts"]["events"][0]
                    ["retry_action"],
                "next_layer"
            );
        }
        assert_eq!(attempts[1]["status_code"], 503);
        assert_eq!(attempts[2]["status_code"], 200);
    }
}

#[tokio::test]
async fn kiro_native_recovery_never_replays_after_visible_text() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for fault in [Fault::TextTruncated, Fault::TextServiceError, Fault::TextTransportError] {
        let (_, body, calls, count, events) = exercise(fault, true, true).await;
        assert_eq!(count, 1, "native replay after output: {fault:?}: {body}");
        assert!(calls.is_empty(), "model fallback after output: {body}");
        assert_eq!(body.matches("already visible ").count(), 1, "{body}");
        assert!(body.contains("event: error"), "{body}");
        assert!(!body.contains("event: message_stop"), "{body}");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, 502, "{fault:?}");
        assert_eq!(events[0].retry.same_account_retry_count, 0);
        assert_eq!(events[0].stream.stream_completed_cleanly, Some(false));
        assert_eq!(request_attempts(&events[0]).len(), 1);
    }
}

#[tokio::test]
async fn kiro_output_commits_the_node_and_preserves_terminal_failure() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for fault in [Fault::ThinkingTimeout, Fault::PartialText, Fault::PartialTool] {
        let (_, body, calls, count, events) = exercise(fault, true, true).await;
        assert!(calls.is_empty(), "{body}");
        assert_eq!(count, 1);
        assert!(body.contains("thinking_delta"), "{body}");
        assert!(body.contains("event: error"), "{body}");
        assert!(!body.contains("event: message_stop"), "{body}");
        if matches!(fault, Fault::PartialTool) {
            assert!(body.contains("must-not-execute"), "tool frames are streamed directly");
        }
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
        assert!(events[0].status_code >= 400);
        assert_eq!(events[0].stream.stream_completed_cleanly, Some(false));
        assert_eq!(request_attempts(&events[0]).len(), 1);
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
    assert_eq!(body["model"], "claude-opus-5.5");
    assert_eq!(body["content"][0]["text"], "hello");
    assert_eq!(calls.len(), 2);
    assert_eq!(request_attempts(&events[0]).len(), 3);
}

#[tokio::test]
async fn kiro_configured_services_enable_fallback_without_legacy_opt_in() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, _, calls, _, events) =
        exercise(Fault::Http(502, "unavailable"), false, false).await;
    assert_eq!(status, 200);
    assert_eq!(calls.len(), 2);
    assert_eq!(events.len(), 1);
    assert_eq!(request_attempts(&events[0]).len(), 3);
}

#[tokio::test]
async fn kiro_node_terminal_errors_advance_to_the_next_model() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for (status, message) in [
        (403, "invalid_api_key"),
        (403, "quota_exceeded"),
        (400, "unsupported model parameter"),
        (404, "model unavailable"),
        (422, "unsupported tool schema"),
    ] {
        let (returned, body, calls, count, events) =
            exercise(Fault::Http(status, message), true, false).await;
        assert_eq!(returned, 200, "{body}");
        assert_eq!(count, if status == 403 { 2 } else { 1 }, "{status}: {message}");
        assert_eq!(calls.len(), 2);
        assert_eq!(events.len(), 1);
        assert_eq!(request_attempts(&events[0])[0]["status_code"], status);
    }
}

#[tokio::test]
async fn kiro_admission_and_client_cancellation_do_not_enter_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let app = Router::new()
        .route("/generateAssistantResponse", post(|| fixture_response(Fault::ThinkingTimeout)));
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
async fn kiro_context_error_stops_before_fallback_and_triggers_client_compaction() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for stream in [false, true] {
        let (status, body, calls, _, events) = exercise_with_targets(
            Fault::Http(413, "Prompt is too long"),
            true,
            stream,
            TargetFixture {
                first_status: 200,
                second_status: 200,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(status, 413, "{body}");
        assert!(calls.is_empty());
        let body: serde_json::Value = serde_json::from_str(&body).expect("error JSON");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        let message = body["error"]["message"].as_str().expect("message");
        assert!(message.starts_with("Prompt is too long"));
        assert!(message.contains("context window"));
        assert_eq!(events[0].status_code, 413);
        assert!(events[0]
            .error_message
            .as_deref()
            .expect("Usage error")
            .starts_with("Prompt is too long"));
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts[0]["status_code"], 413);
        assert_eq!(attempts.len(), 1);
    }
}

#[tokio::test]
async fn kiro_stream_context_error_stops_before_fallback_and_keeps_compaction_signal() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, body, calls, _, events) =
        exercise_with_targets(Fault::PreludeContextError, true, true, TargetFixture {
            first_status: 200,
            second_status: 200,
            ..Default::default()
        })
        .await;
    assert_eq!(status, 200, "SSE has already started: {body}");
    assert!(body.contains("invalid_request_error"));
    assert!(body.contains("Prompt is too long"));
    assert!(body.contains("context window"));
    assert!(calls.is_empty());
    assert_eq!(events[0].status_code, 413);
    assert_eq!(request_attempts(&events[0]).len(), 1);
}

fn kiro_request(stream: bool) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/kiro-gateway/v1/messages")
        .header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"model":"claude-opus-4-6","max_tokens":128,
            "messages":[{"role":"user","content":"hello"}],"stream":stream})
            .to_string(),
        ))
        .expect("request")
}

fn explicit_kiro_graph(native: bool, first_status_retry: bool) -> FallbackConfig {
    let mut stages = vec![
        json!({"id":"first","name":"First","next":if native {"native"} else {"last"},
        "nodes":[{"id":"cursor","name":"Cursor","provider_type":"cursor",
        "models":[{"model":"*","upstream_model":"grok-4.7"}],
        "policy":if first_status_retry {json!({"retries":1,"retry_delay_ms":1,"retry_statuses":[403]})} else {json!({})}}]}),
    ];
    if native {
        stages.push(json!({"id":"native","name":"Kiro","next":"last",
        "nodes":[{"id":"kiro","name":"Kiro","provider_type":"kiro","models":[{"model":"*"}]}]}));
    }
    stages.push(
        json!({"id":"last","name":"Last","nodes":[{"id":"secondary","provider_type":"cursor",
        "models":[{"model":"*","upstream_model":"grok-4.6"}]}]}),
    );
    serde_json::from_value(json!({"enabled":false,"targets":[],"graph":{"start_from_graph":true,
        "entry":"first","stages":stages}}))
    .expect("graph")
}

#[tokio::test]
async fn kiro_incompatible_tool_skips_only_the_native_pool_and_records_one_chain() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let primary = Arc::new(Mutex::new(Vec::new()));
    let _peer = super::super::kiro_native_tools::peer(false, primary.clone()).await;
    for stream in [false, true] {
        let fixture = TargetFixture {
            first_status: 200,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (mut state, store, server) = setup(fixture).await;
        state.kiro_native_tools = true;
        state.route_store = static_kiro_route_store();
        let (parts, _) = kiro_request(stream).into_parts();
        // The name alone must not turn an incompatible caller function into
        // Kiro's file reader or silently broaden it to another operation.
        let payload = json!({
            "model":"claude-opus-4-6", "max_tokens":128, "stream":stream,
            "messages":[{"role":"user","content":"Use the tool"}],
            "tools":[{"name":"read_file","description":"Read a fixture",
                "input_schema":{"type":"object","properties":{"fixture":{"type":"string"}},"required":["fixture"]}}]
        });
        let response = super::super::super::provider_entry(
            state,
            Request::from_parts(parts, Body::from(payload.to_string())),
        )
        .await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
        wait_for_usage_event_count(&store, 1).await;
        assert!(primary.lock().expect("primary").is_empty());
        let managed = calls.lock().expect("target");
        assert_eq!(managed.len(), 1);
        assert_eq!(managed[0].1["tools"][0]["name"], "read_file");
        assert!(managed[0].1["tools"][0].to_string().contains("fixture"));
        let events = store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 1);
        assert!(!events[0].session_blocked);
        let log: Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        let chain = log["request_chain"]["attempts"]
            .as_array()
            .expect("attempts");
        assert_eq!(chain.len(), 2, "{chain:?}");
        let first = &chain[0];
        assert_eq!(
            log["kiro_tool_catalog"]["entries"][0],
            json!(["read_file", "invalid", "schema"])
        );
        assert_eq!(log["kiro_tool_catalog"]["failure"]["position"], 1);
        assert_eq!(first["error_class"], "kiro_tool_incompatible");
        assert_eq!(
            first["routing_diagnostics_json"]["kiro_tool_policy"],
            json!({
                "version":1,"action":"skip","sent":false,"reason":"schema","declared":1,
            })
        );
        assert_eq!(first["routing_diagnostics_json"]["protocol_attempts"], json!([]));
        assert_eq!(chain[1]["status_code"], 200);
        server.abort();
    }
}

#[tokio::test]
async fn kiro_budget_compaction_exhaustion_stops_native_and_graph_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    for graph in [false, true] {
        for stream in [false, true] {
            let fixture = TargetFixture {
                first_status: if graph { 503 } else { 200 },
                second_status: 200,
                ..Default::default()
            };
            let calls = fixture.calls.clone();
            let (mut state, store, server) = setup(fixture).await;
            store
                .kiro_context_compaction_enabled
                .store(true, Ordering::SeqCst);
            if graph {
                *store.fallback.lock().expect("config") = explicit_kiro_graph(true, false);
            }
            state.route_store = Arc::new(StaticRouteStore {
                kiro_route: static_kiro_route(),
            });
            let (parts, _) = kiro_request(stream).into_parts();
            let response = super::super::super::provider_entry(
                state,
                Request::from_parts(
                    parts,
                    Body::from(
                        json!({"model":"claude-opus-4-6", "max_tokens":128, "stream":stream,
                    "messages":[{"role":"user","content":"x".repeat(1_100_000)}]})
                        .to_string(),
                    ),
                ),
            )
            .await;
            assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
            let bytes = to_bytes(response.into_body(), 4096)
                .await
                .expect("error body");
            let body: Value = serde_json::from_slice(&bytes).expect("error JSON");
            assert_eq!(body["error"]["type"], "invalid_request_error");
            let message = body["error"]["message"].as_str().expect("message");
            assert!(message.starts_with("Prompt is too long:"));
            assert!(message.contains("context window"));
            assert!(message.contains("after automatic budget compaction"));
            assert_eq!(calls.lock().expect("calls").len(), usize::from(graph));
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            let event = &events[0];
            assert_eq!(event.status_code, 413);
            assert_eq!(event.error_class.as_deref(), Some("kiro_context_compaction_cannot_fit"));
            assert!(message.starts_with(event.error_message.as_deref().expect("Usage message")));
            let attempts = request_attempts(event);
            assert_eq!(attempts.len(), 1 + usize::from(graph));
            let native = attempts.last().expect("native attempt");
            assert_eq!(native["status_code"], 413);
            assert_eq!(
                native["routing_diagnostics_json"]["kiro_context_compaction"]["outcome"],
                "cannot_fit"
            );
            server.abort();
        }
    }
    assert!(captured
        .requests
        .lock()
        .expect("generation requests")
        .is_empty());
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn kiro_graph_orders_external_native_external_and_preserves_billing() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let native_calls = Arc::new(AtomicUsize::new(0));
    let count = native_calls.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let native = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/generateAssistantResponse",
                post(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                    fixture_response(Fault::Http(502, "unavailable"))
                }),
            ),
        )
        .await
        .expect("native");
    });
    let fixture = TargetFixture {
        first_status: 503,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    *store.fallback.lock().expect("config") = explicit_kiro_graph(true, false);
    let mut route = static_kiro_route();
    route.request_max_concurrency = Some(1);
    state.route_store = Arc::new(StaticRouteStore {
        kiro_route: route,
    });
    let response = super::super::super::provider_entry(state, kiro_request(false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    let attempts = request_attempts(&events[0]);
    assert_eq!(
        attempts
            .iter()
            .map(|a| a["status_code"].as_u64().expect("status"))
            .collect::<Vec<_>>(),
        vec![503, 502, 200]
    );
    assert_eq!(native_calls.load(Ordering::SeqCst), 3);
    for (index, (protocol, count)) in
        [("anthropic_messages", 1), ("kiro_generate", 3), ("anthropic_messages", 1)]
            .into_iter()
            .enumerate()
    {
        let layer = &attempts[index];
        assert_eq!(layer["upstream_protocol"], protocol);
        let sends = layer["routing_diagnostics_json"]["protocol_attempts"]
            .as_array()
            .expect("physical requests");
        assert_eq!(sends.len(), count);
        for (offset, send) in sends.iter().enumerate() {
            assert_eq!(send["protocol"], protocol);
            assert_eq!(send["attempt"], offset + 1);
            assert_eq!(send["status_code"], layer["status_code"]);
        }
    }
    assert_eq!(calls.lock().expect("calls").len(), 2);
    assert_eq!(attempts[2]["billable_tokens"], 36, "Kiro fallback pricing is unchanged");
    assert_eq!(attempts[2]["credit_usage_missing"], true);
    assert_eq!(
        attempts[1]["routing_diagnostics_json"]["kiro_session"]["source"], "generated",
        "graph admission must preserve the caller's identity source"
    );
    native.abort();
    server.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn kiro_explicit_entry_keeps_route_validation_and_key_admission() {
    for valid_route in [false, true] {
        let fixture = TargetFixture {
            first_status: 200,
            second_status: 200,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (mut state, store, server) = setup(fixture).await;
        *store.fallback.lock().expect("config") = explicit_kiro_graph(false, false);
        if valid_route {
            state.route_store = Arc::new(StaticRouteStore {
                kiro_route: static_kiro_route(),
            });
        }
        let response = super::super::super::provider_entry(state, kiro_request(false)).await;
        assert_eq!(
            response.status(),
            if valid_route { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }
        );
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        assert_eq!(calls.lock().expect("calls").len(), usize::from(valid_route));
        server.abort();
    }
}

#[tokio::test]
async fn kiro_explicit_entry_rejects_invalid_requests_and_holds_one_key_permit() {
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    *store.fallback.lock().expect("config") = explicit_kiro_graph(false, false);
    let mut route = static_kiro_route();
    route.request_max_concurrency = Some(1);
    state.route_store = Arc::new(StaticRouteStore {
        kiro_route: route,
    });
    let mut invalid = kiro_request(true);
    *invalid.body_mut() = Body::from("{}");
    let invalid = super::super::super::provider_entry(state.clone(), invalid).await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert!(calls.lock().expect("calls").is_empty());
    let first = super::super::super::provider_entry(state.clone(), kiro_request(true)).await;
    assert_eq!(first.status(), StatusCode::OK);
    let second = super::super::super::provider_entry(state.clone(), kiro_request(true)).await;
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.lock().expect("calls").len(), 1);
    to_bytes(first.into_body(), 1024 * 1024)
        .await
        .expect("finish first");
    let third = super::super::super::provider_entry(state, kiro_request(false)).await;
    assert_eq!(third.status(), StatusCode::OK);
    to_bytes(third.into_body(), 1024 * 1024)
        .await
        .expect("finish third");
    assert_eq!(calls.lock().expect("calls").len(), 2);
    server.abort();
}

#[tokio::test]
async fn kiro_403_uses_configured_node_retry_before_advancing() {
    let fixture = TargetFixture {
        first_status: 403,
        first_error: Some("invalid_api_key".into()),
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    *store.fallback.lock().expect("config") = explicit_kiro_graph(false, true);
    state.route_store = Arc::new(StaticRouteStore {
        kiro_route: static_kiro_route(),
    });
    let response = super::super::super::provider_entry(state, kiro_request(false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    wait_for_usage_event_count(&store, 1).await;
    assert_eq!(calls.lock().expect("calls").len(), 3);
    assert_eq!(request_attempts(&store.usage_events.lock().expect("usage")[0]).len(), 3);
    server.abort();
}

#[tokio::test]
async fn kiro_direct_channels_preserve_each_attempt_and_final_usage() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let managed = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let upstream = tokio::spawn(async move {
        let app = Router::new().route("/v1/messages", post(move || {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                if first {
                    return (StatusCode::GATEWAY_TIMEOUT, Json(json!({"error":{"message":"timeout"}}))).into_response();
                }
                Json(json!({"type":"message","id":"m","role":"assistant","model":"claude-opus-4-6",
                    "content":[{"type":"text","text":"done"}],"stop_reason":"end_turn","usage":{"input_tokens":17,"output_tokens":9}})).into_response()
            }
        }));
        axum::serve(listener, app).await.expect("upstream");
    });
    let first = anthropic_upstream_route(url.clone(), "only");
    let mut second = first.clone();
    second.channel_name = "second".into();
    state.route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: static_kiro_route(),
        anthropic_pool_mode: "only".into(),
        anthropic_model_channel_preferences: Default::default(),
        anthropic_routes: vec![first, second],
    });
    let response = super::super::super::provider_entry(state, kiro_request(false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    let attempts = request_attempts(&events[0]);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["status_code"], 504, "{attempts:?}");
    assert_eq!(attempts[1]["status_code"], 200);
    assert_ne!(attempts[0]["id"], attempts[1]["id"]);
    assert_eq!(events[0].output_tokens, 9);
    assert_eq!(events[0].input_uncached_tokens, 17);
    assert!(managed.lock().expect("managed").is_empty());
    server.abort();
    upstream.abort();
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);
}

#[tokio::test]
async fn kiro_direct_channel_failure_then_native_has_distinct_usage_and_one_permit() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    std::env::set_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV, "1");
    let native = Arc::new(CapturedKiroUpstream::default());
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", spawn_fake_kiro_upstream(native.clone()).await);
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let managed = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let url = format!("http://{}", listener.local_addr().expect("address"));
    let upstream = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/v1/messages",
                post(|| async {
                    (StatusCode::GATEWAY_TIMEOUT, Json(json!({"error":{"message":"timeout"}})))
                }),
            ),
        )
        .await
        .expect("direct upstream");
    });
    let mode = "preferred_before_kiro";
    let mut direct = anthropic_upstream_route(url, mode);
    direct.request_max_concurrency = Some(1);
    let mut native_route = static_kiro_route();
    native_route.request_max_concurrency = Some(1);
    state.route_store = Arc::new(StaticKiroWithAnthropicRouteStore {
        kiro_route: native_route,
        anthropic_pool_mode: mode.into(),
        anthropic_model_channel_preferences: Default::default(),
        anthropic_routes: vec![direct],
    });
    let response = super::super::super::provider_entry(state, kiro_request(false)).await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    let attempts = request_attempts(&events[0]);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["status_code"], 504);
    assert_eq!(attempts[1]["status_code"], 200);
    assert_ne!(attempts[0]["id"], attempts[1]["id"]);
    assert_eq!(attempts[1]["account_name"], "kiro-a");
    assert_eq!(native.requests.lock().expect("native").len(), 1);
    assert!(managed.lock().expect("managed").is_empty());
    server.abort();
    upstream.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var(llm_access_anthropic_pool::ANTHROPIC_UPSTREAM_ALLOW_PRIVATE_HOSTS_ENV);
}

#[tokio::test]
async fn kiro_stream_timeout_after_text_does_not_change_account_or_model() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let captured = Arc::new(CapturedKiroUpstream::default());
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        spawn_fake_kiro_stream_idle_once_upstream(captured.clone()).await,
    );
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    let routes = ["first", "second"]
        .into_iter()
        .map(|name| {
            let mut route = kiro_route_for_account(name, &format!("token-{name}"));
            route.stream_idle_timeout_ms = 50;
            route
        })
        .collect();
    state.route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: routes,
    });
    let response = super::super::super::provider_entry(state, kiro_request(true)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    assert!(String::from_utf8_lossy(&bytes).contains("event: error"));
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    let attempts = request_attempts(&events[0]);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0]["status_code"], 504);
    assert_eq!(events[0].status_code, 504);
    assert_eq!(events[0].stream.stream_completed_cleanly, Some(false));
    assert_eq!(captured.requests.lock().expect("native calls").len(), 1);
    assert!(calls.lock().expect("fallback calls").is_empty());
    server.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}


async fn exercise_native_pool(
    faults: Vec<Fault>,
    blocked_rpm: usize,
    request: Request<Body>,
) -> (Vec<String>, Vec<serde_json::Value>, llm_access_core::usage::UsageEvent) {
    exercise_native_pool_with_config(faults, blocked_rpm, request, Default::default()).await
}

#[derive(Default)]
struct NativePoolConfig {
    fallback: Option<FallbackConfig>,
    account_limit: Option<u64>,
    failure_status: Option<i64>,
}

async fn exercise_native_pool_with_config(
    faults: Vec<Fault>,
    blocked_rpm: usize,
    request: Request<Body>,
    config: NativePoolConfig,
) -> (Vec<String>, Vec<serde_json::Value>, llm_access_core::usage::UsageEvent) {
    let native_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let calls = native_calls.clone();
    let native_sessions = Arc::new(Mutex::new(HashSet::<(String, String)>::new()));
    let sessions = native_sessions.clone();
    let mcp = request.headers().contains_key("x-test-mcp");
    let app = Router::new().route(
        if mcp { "/mcp" } else { "/generateAssistantResponse" },
        post(move |headers: HeaderMap, body: Bytes| {
            let body: serde_json::Value = serde_json::from_slice(&body).expect("Kiro wire JSON");
            if let Some(state) = body.get("conversationState") {
                sessions.lock().expect("sessions").insert((
                    state["conversationId"]
                        .as_str()
                        .expect("leaf ID")
                        .to_owned(),
                    state["rootConversationId"]
                        .as_str()
                        .expect("root ID")
                        .to_owned(),
                ));
            }
            let index = {
                let mut calls = calls.lock().expect("native calls");
                let index = calls.len();
                calls.push(
                    headers[header::AUTHORIZATION]
                        .to_str()
                        .expect("auth")
                        .to_owned(),
                );
                index
            };
            fixture_response(
                *faults
                    .get(index)
                    .unwrap_or_else(|| faults.last().expect("fault")),
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("addr")),
    );
    let primary = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("primary");
    });
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let managed_calls = fixture.calls.clone();
    let (mut state, store, fallback) = setup(fixture).await;
    if let Some(config) = config.fallback {
        *store.fallback.lock().expect("fallback config") = config;
    }
    if let Some(limit) = config.account_limit {
        let mut runtime = state
            .admin_config_store
            .get_admin_runtime_config()
            .await
            .expect("runtime");
        runtime.account_failure_retry_limit = limit;
        state.admin_config_store = Arc::new(StaticAdminConfigStore {
            config: runtime,
        });
    }
    let routes = (0..5)
        .map(|index| {
            let name = format!("native-{index}");
            let mut route = kiro_route_for_account(&name, &format!("token-{index}"));
            route.account_request_rpm_limit = if index < blocked_rpm { 1 } else { 100 };
            route.request_max_concurrency = Some(1);
            route.stream_idle_timeout_ms = 50;
            if index < blocked_rpm {
                state
                    .rpm_limiter
                    .try_reserve(&format!("kiro:{name}"), 1, Instant::now())
                    .expect("seed rpm")
                    .commit();
            }
            route
        })
        .collect();
    state.route_store = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: routes,
    });
    let response = tokio::time::timeout(
        Duration::from_secs(15),
        super::super::super::provider_entry(state, request),
    )
    .await
    .expect("bounded dispatch");
    assert_eq!(response.status(), StatusCode::OK);
    let body =
        tokio::time::timeout(Duration::from_secs(15), to_bytes(response.into_body(), 1024 * 1024))
            .await
            .expect("bounded stream")
            .expect("body");
    assert_eq!(
        String::from_utf8_lossy(&body).contains("event: error"),
        config.failure_status.is_some(),
        "{}",
        String::from_utf8_lossy(&body)
    );
    if String::from_utf8_lossy(&body).contains("event: message_start") {
        assert_eq!(
            String::from_utf8_lossy(&body)
                .matches("event: message_start")
                .count(),
            1
        );
        assert_eq!(
            String::from_utf8_lossy(&body)
                .matches("event: message_stop")
                .count(),
            1
        );
    }
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage").clone();
    assert_eq!(events.len(), 1, "one consolidated Usage for all retries and nodes");
    assert_eq!(events[0].status_code, config.failure_status.unwrap_or(200));
    assert!(
        native_sessions.lock().expect("sessions").len() <= 1,
        "native retries and account rotation must preserve conversation and root IDs"
    );
    let native = native_calls.lock().expect("native calls").clone();
    let managed = managed_calls
        .lock()
        .expect("fallback calls")
        .iter()
        .map(|(_, body)| body.clone())
        .collect();
    primary.abort();
    fallback.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    (native, managed, events.into_iter().next().expect("usage"))
}

#[tokio::test]
async fn kiro_preoutput_stream_failure_rotates_without_model_fallback_config() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for fault in [Fault::PreludeTimeout, Fault::PreludeCapacityError, Fault::PreludeServiceError] {
        let mut faults = vec![fault];
        if matches!(fault, Fault::PreludeServiceError | Fault::PreludeCapacityError) {
            faults.extend([fault, fault]);
        }
        faults.push(Fault::Success);
        let (native, managed, usage) =
            exercise_native_pool_with_config(faults, 0, kiro_request(true), NativePoolConfig {
                fallback: Some(FallbackConfig {
                    enabled: false,
                    targets: vec![],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await;
        let expected = if matches!(fault, Fault::PreludeServiceError | Fault::PreludeCapacityError)
        {
            vec!["Bearer token-0", "Bearer token-0", "Bearer token-0", "Bearer token-1"]
        } else {
            vec!["Bearer token-0", "Bearer token-1"]
        };
        assert_eq!(native, expected, "{fault:?}");
        assert!(managed.is_empty());
        assert_eq!(usage.status_code, 200);
        assert_eq!(usage.account_name.as_deref(), Some("native-1"));
    }
}

#[tokio::test]
async fn kiro_preoutput_account_rotation_does_not_reset_limits() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for account_limit in [1, 2, 10] {
        let (native, managed, usage) = exercise_native_pool_with_config(
            vec![Fault::PreludeTimeout],
            0,
            kiro_request(true),
            NativePoolConfig {
                fallback: Some(FallbackConfig {
                    enabled: false,
                    targets: vec![],
                    ..Default::default()
                }),
                account_limit: Some(account_limit),
                failure_status: Some(504),
            },
        )
        .await;
        let expected: Vec<_> = (0..account_limit.min(5))
            .map(|index| format!("Bearer token-{index}"))
            .collect();
        assert_eq!(native, expected);
        assert!(managed.is_empty());
        assert_eq!(request_attempts(&usage).len(), expected.len());
    }
    // The next dispatch's HTTP retry loop must share the account limit too.
    let (native, managed, usage) = exercise_native_pool_with_config(
        vec![Fault::PreludeTimeout, Fault::Http(429, "rate limit exceeded")],
        0,
        kiro_request(true),
        NativePoolConfig {
            account_limit: Some(2),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(native, [
        "Bearer token-0",
        "Bearer token-1",
        "Bearer token-1",
        "Bearer token-1",
        "Bearer token-1"
    ]);
    assert_eq!(managed.len(), 1);
    let attempts = request_attempts(&usage);
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0]["status_code"], 504);
    assert_eq!(attempts[1]["status_code"], 429);

    // With no external node, the second account's HTTP failure is emitted
    // inside the open SSE stream without losing its original status.
    for status in [429, 503, 504] {
        let (native, managed, usage) = exercise_native_pool_with_config(
            vec![Fault::PreludeTimeout, Fault::Http(status, "temporary upstream failure")],
            0,
            kiro_request(true),
            NativePoolConfig {
                fallback: Some(FallbackConfig {
                    targets: vec![],
                    ..Default::default()
                }),
                account_limit: Some(2),
                failure_status: Some(i64::from(status)),
            },
        )
        .await;
        assert_eq!(native[0], "Bearer token-0");
        assert!(native[1..].iter().all(|auth| auth == "Bearer token-1"));
        assert!(native.len() <= if status == 429 { 5 } else { 4 });
        assert!(managed.is_empty());
        assert_eq!(request_attempts(&usage).len(), 2);
    }

    // A local RPM rejection is not an upstream account failure.
    let (native, managed, _) = exercise_native_pool_with_config(
        vec![Fault::Success],
        1,
        kiro_request(true),
        NativePoolConfig {
            account_limit: Some(1),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(native, ["Bearer token-1"]);
    assert!(managed.is_empty());
}

#[tokio::test]
async fn kiro_preoutput_account_rotation_precedes_external_model_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (native, managed, usage) =
        exercise_native_pool(vec![Fault::PreludeTimeout], 0, kiro_request(true)).await;
    assert_eq!(native, [
        "Bearer token-0",
        "Bearer token-1",
        "Bearer token-2",
        "Bearer token-3",
        "Bearer token-4"
    ]);
    assert_eq!(managed.len(), 1);
    let attempts = request_attempts(&usage);
    assert_eq!(attempts.len(), 6);
    for attempt in &attempts[..5] {
        assert_eq!(attempt["status_code"], 504);
    }
    assert_eq!(attempts[5]["status_code"], 200);
}

#[tokio::test]
async fn kiro_unmatched_fallback_model_still_rotates_native_accounts() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let mut config = explicit_kiro_graph(false, false);
    let graph = config.graph.as_mut().expect("graph");
    graph.start_from_graph = false;
    for stage in &mut graph.stages {
        for node in &mut stage.nodes {
            node.models[0].model = "claude-sonnet-4-6".into();
        }
    }
    let (native, managed, _) = exercise_native_pool_with_config(
        vec![Fault::PreludeTimeout, Fault::Success],
        0,
        kiro_request(true),
        NativePoolConfig {
            fallback: Some(config),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(native, ["Bearer token-0", "Bearer token-1"]);
    assert!(managed.is_empty());
}

#[tokio::test]
async fn kiro_local_rpm_full_accounts_are_skipped_without_spending_retry_budget() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for stream in [false, true] {
        for saturated in [1, 4] {
            let (native, managed, usage) =
                exercise_native_pool(vec![Fault::Success], saturated, kiro_request(stream)).await;
            assert_eq!(native, [format!("Bearer token-{saturated}")]);
            assert!(managed.is_empty(), "available native capacity precedes model fallback");
            assert_eq!(
                usage.quota_failover_count, 0,
                "admission filtering is not an upstream retry"
            );
            assert_eq!(usage.account_name.as_deref(), Some(format!("native-{saturated}").as_str()));
        }
    }
}

#[tokio::test]
async fn kiro_same_account_recovery_and_account_rotation_share_ten_attempts() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    for stream in [false, true] {
        let (native, managed, usage) = exercise_native_pool(
            vec![Fault::Http(503, "temporary"), Fault::Success],
            0,
            kiro_request(stream),
        )
        .await;
        assert_eq!(native, ["Bearer token-0", "Bearer token-0"]);
        assert!(managed.is_empty());
        assert_eq!(usage.retry.same_account_retry_count, 1);

        let (native, managed, usage) = exercise_native_pool(
            vec![
                Fault::Http(429, "throttled"),
                Fault::Http(429, "throttled"),
                Fault::Http(503, "temporary"),
                Fault::Success,
            ],
            0,
            kiro_request(stream),
        )
        .await;
        assert_eq!(native, [
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-0"
        ]);
        assert!(managed.is_empty());
        assert_eq!(usage.retry.same_account_retry_count, 3);
        assert_eq!(usage.retry.same_account_retry_reasons, ["rate_limited", "retryable_status"]);

        let (native, managed, usage) =
            exercise_native_pool(vec![Fault::Http(503, "temporary")], 0, kiro_request(stream))
                .await;
        assert_eq!(native, [
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-1",
            "Bearer token-1",
            "Bearer token-1",
            "Bearer token-2",
            "Bearer token-2",
            "Bearer token-2",
            "Bearer token-3"
        ]);
        assert_eq!(managed.len(), 1);
        let attempts = request_attempts(&usage);
        assert_eq!(attempts[0]["retry"]["same_account_retry_count"], 6);
        assert_eq!(attempts[0]["quota_failover_count"], 3);

        let (native, managed, usage) = exercise_native_pool(
            vec![Fault::Http(429, "rate limit exceeded")],
            0,
            kiro_request(stream),
        )
        .await;
        assert_eq!(native, [
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-0",
            "Bearer token-1",
            "Bearer token-1",
            "Bearer token-1",
            "Bearer token-1",
            "Bearer token-2",
            "Bearer token-2"
        ]);
        assert_eq!(request_attempts(&usage)[0]["retry"]["same_account_retry_count"], 7);
        assert_eq!(managed.len(), 1);
        assert_eq!(request_attempts(&usage)[0]["quota_failover_count"], 2);
    }
}

#[tokio::test]
async fn kiro_preoutput_timeouts_do_not_reset_native_retry_budget() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (native, managed, usage) = exercise_native_pool(
        vec![Fault::Http(503, "temporary"), Fault::Http(503, "temporary"), Fault::StreamTimeout],
        0,
        kiro_request(true),
    )
    .await;
    assert_eq!(native, [
        "Bearer token-0",
        "Bearer token-0",
        "Bearer token-0",
        "Bearer token-1",
        "Bearer token-1",
        "Bearer token-1",
        "Bearer token-2",
        "Bearer token-2",
        "Bearer token-2",
        "Bearer token-3"
    ]);
    assert_eq!(managed.len(), 1);
    let attempts = request_attempts(&usage);
    assert_eq!(attempts.len(), 2, "one native pool observation and one fallback: {attempts:?}");
    assert_eq!(attempts[0]["retry"]["same_account_retry_count"], 6);
    assert_eq!(attempts[0]["status_code"], 504);
    assert_eq!(attempts[0]["quota_failover_count"], 3);
    assert_eq!(attempts[1]["status_code"], 200);
}


#[tokio::test]
async fn kiro_mcp_cloned_metadata_shares_account_and_same_account_retry_budget() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let request = Request::builder()
        .method("POST")
        .uri("/api/kiro-gateway/v1/messages")
        .header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-test-mcp", "1")
        .body(Body::from(
            json!({"model":"claude-opus-4-6","max_tokens":128,
                "tools":[{"type":"web_search_20250305","name":"web_search","max_uses":8}],
                "messages":[{"role":"user","content":"Perform a web search for the query: test"}]
            })
            .to_string(),
        ))
        .expect("request");
    let (native, managed, usage) =
        exercise_native_pool(vec![Fault::Http(503, "temporary")], 1, request).await;
    assert_eq!(native, [
        "Bearer token-1",
        "Bearer token-1",
        "Bearer token-1",
        "Bearer token-2",
        "Bearer token-2",
        "Bearer token-2",
        "Bearer token-3",
        "Bearer token-3",
        "Bearer token-3",
        "Bearer token-4"
    ]);
    assert_eq!(managed.len(), 1);
    let attempts = request_attempts(&usage);
    assert_eq!(attempts[0]["retry"]["same_account_retry_count"], 6);
    assert_eq!(attempts[0]["quota_failover_count"], 3);
}

#[tokio::test]
async fn corrupt_image_is_a_local_400_even_with_key_fallback_enabled() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    let fixture = TargetFixture::default();
    let calls = fixture.calls.clone();
    let (mut state, store, fallback) = setup(fixture).await;
    state.route_store = static_kiro_route_store();
    let mut png = SAMPLE_PNG_BYTES.to_vec();
    // Change the payload of a small IDAT without changing its CRC or
    // dimensions.
    png[44] ^= 1;
    let data = base64::engine::general_purpose::STANDARD.encode(png);
    for stream in [false, true] {
        let mut req = kiro_request(stream);
        *req.body_mut() = Body::from(json!({
            "model":"claude-opus-4-6","max_tokens":128,"stream":stream,
            "messages":[{"role":"user","content":[{"type":"text","text":"Inspect"},
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":data}}]}]
        }).to_string());
        let response = super::super::super::provider_entry(state.clone(), req).await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 4096)
            .await
            .expect("error response");
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}", String::from_utf8_lossy(&bytes));
        let body: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON error");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        let message = body["error"]["message"].as_str().expect("message");
        assert!(
            message.contains("messages.0.content.1.image")
                && message.contains("PNG IDAT chunk CRC mismatch"),
            "{message}"
        );
        assert!(!message.contains(&data));
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    fallback.abort();
    assert!(captured.requests.lock().expect("native calls").is_empty());
    assert!(calls.lock().expect("fallback calls").is_empty());
    wait_for_usage_event_count(&store, 2).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 2);
    for event in events.iter() {
        assert_eq!(event.status_code, 400);
        assert!(event
            .error_message
            .as_deref()
            .is_some_and(|s| s.contains("IDAT chunk CRC mismatch")));
    }
}

#[tokio::test]
async fn catalog_miss_retains_account_before_external_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, _, _, calls, events) = exercise(Fault::CatalogMiss, true, false).await;
    assert_eq!(calls, 0);
    assert_eq!(status, 200);
    assert_eq!(events.len(), 1);
    let attempts = request_attempts(&events[0]);
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0]["status_code"], 400);
    assert_eq!(attempts[0]["account_name"], "kiro-a");
    let selection = &attempts[0]["routing_diagnostics_json"]["kiro_cache_routing"]["attempts"][0];
    assert_eq!(selection["selected_account"], "kiro-a");
    assert_eq!(selection["capability"], "not_listed");
    assert_eq!(attempts[1]["status_code"], 503);
    assert_eq!(attempts[2]["status_code"], 200);
    for target in &attempts[1..] {
        assert!(target["routing_diagnostics_json"].get("kiro_model_cooldown").is_none());
        assert!(target["routing_diagnostics_json"]
            .get("kiro_cache_routing")
            .is_none());
    }
}
