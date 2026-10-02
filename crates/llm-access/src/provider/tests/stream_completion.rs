//! Drop the real response body at protocol boundaries, without a final EOF
//! poll.
use llm_access_core::usage::UsageEvent;

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Exhaust,
    AfterTerminal,
    BeforeTerminal,
    Early,
    DuringRecord,
    AfterError,
}

fn accounting(event: &UsageEvent) -> serde_json::Value {
    json!({
        "uncached":event.input_uncached_tokens, "cached":event.input_cached_tokens,
        "output":event.output_tokens, "billable":event.billable_tokens,
        "credits":event.credit_usage, "usage_missing":event.usage_missing,
        "credit_usage_missing":event.credit_usage_missing,
    })
}

async fn consume(
    store: Arc<RecordingControlStore>,
    routes: Arc<dyn ProviderRouteStore>,
    endpoint: &str,
    stop: Stop,
) -> UsageEvent {
    let kiro = endpoint.contains("kiro");
    let request = if endpoint.ends_with("/responses") {
        json!({"model":"gpt-5.5","stream":true,"input":[{"role":"user","content":"hello"}]})
    } else {
        json!({"model":if kiro {"claude-sonnet-4-6"} else {"gpt-5.5"},"stream":true,"max_tokens":128,"messages":[{"role":"user","content":"hello"}]})
    };
    let secret = if kiro { "valid-secret" } else { "codex-secret" };
    let response = super::super::provider_entry(
        super::super::ProviderState::new(store.clone(), routes),
        Request::builder()
            .method("POST")
            .uri(endpoint)
            .header(header::AUTHORIZATION, format!("Bearer {secret}"))
            .header("x-api-key", secret)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(request.to_string()))
            .expect("stream request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let terminal = if endpoint.ends_with("/responses") {
        "event: response.completed"
    } else if endpoint.ends_with("/chat/completions") {
        "data: [DONE]"
    } else {
        "event: message_stop"
    };
    let before_terminal = if endpoint.ends_with("/chat/completions") {
        "\"finish_reason\":\"stop\""
    } else {
        "event: message_delta"
    };
    let mut observed_bytes = 0;
    let mut reached_stop = false;
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(3), body.next())
        .await
        .expect("stream progress")
    {
        let chunk = chunk.expect("SSE chunk");
        observed_bytes += chunk.len() as i64;
        let text = String::from_utf8_lossy(&chunk);
        if (matches!(stop, Stop::AfterTerminal | Stop::DuringRecord) && text.contains(terminal))
            || (stop == Stop::BeforeTerminal && text.contains(before_terminal))
            || (stop == Stop::Early && text.contains("hello "))
            || (stop == Stop::AfterError && text.contains("event: error"))
        {
            reached_stop = true;
            break;
        }
    }
    assert!(stop == Stop::Exhaust || reached_stop, "stop={stop:?}, endpoint={endpoint}");
    if stop == Stop::DuringRecord {
        let started = store
            .usage_write_started
            .as_ref()
            .expect("write notification");
        tokio::select! {
            _ = started.notified() => {},
            end = body.next() => {
                // The consolidated stream owner may finish the client body
                // while its single Usage write is still in progress.
                assert!(kiro && end.is_none(), "write should be blocked: {end:?}");
                tokio::time::timeout(Duration::from_secs(3), started.notified())
                    .await.expect("consolidated write started");
            },
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("write did not start"),
        }
    }
    // No next() after the stopping chunk: this deterministically reproduces
    // cancellation at async_stream's final yield instead of relying on TCP timing.
    drop(body);
    if let Some(gate) = &store.usage_write_gate {
        gate.add_permits(2);
    }
    wait_for_usage_event_count(&store, 1).await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1, "usage must be recorded once: {stop:?} {endpoint}");
    let event = events[0].clone();
    let completed = matches!(stop, Stop::Exhaust | Stop::AfterTerminal | Stop::DuringRecord);
    assert_eq!(event.stream.stream_completed_cleanly, Some(completed), "{stop:?} {endpoint}");
    assert_eq!(
        event.stream.downstream_disconnect,
        Some(matches!(stop, Stop::Early | Stop::BeforeTerminal)),
        "{stop:?} {endpoint}"
    );
    if kiro && matches!(stop, Stop::Early | Stop::BeforeTerminal) {
        assert_eq!(event.status_code, 499);
        assert_eq!(event.error_class.as_deref(), Some("downstream_disconnected"));
    }
    if stop == Stop::AfterError {
        // The outer error envelope appends the usage ID after the provider's
        // byte counter. Successful streams are relayed without this rewrite.
        assert!(event
            .stream
            .bytes_streamed
            .is_some_and(|bytes| bytes > 0 && bytes <= observed_bytes));
    } else {
        assert_eq!(event.stream.bytes_streamed, Some(observed_bytes));
    }
    assert!(event.timing.stream_finish_ms.is_some());
    let diagnostics: serde_json::Value = event
        .routing_diagnostics_json
        .as_deref()
        .map(|raw| serde_json::from_str(raw).expect("diagnostics"))
        .unwrap_or_default();
    if completed {
        assert!(event.timing.post_headers_body_ms.is_some());
        assert!(diagnostics.get("downstream_disconnect_reason").is_none());
    } else {
        let reason =
            if stop == Stop::AfterError { "internal_stream_error" } else { "client_disconnect" };
        assert_eq!(diagnostics["downstream_disconnect_reason"], reason);
    }
    event
}

async fn assert_drop_accounting(endpoint: &str, routes: Arc<dyn ProviderRouteStore>) {
    let baseline = consume(
        Arc::new(RecordingControlStore::default()),
        routes.clone(),
        endpoint,
        Stop::Exhaust,
    )
    .await;
    assert!(baseline.output_tokens > 0);
    for stop in [Stop::AfterTerminal, Stop::Early, Stop::DuringRecord] {
        let store = Arc::new(RecordingControlStore {
            usage_write_started: (stop == Stop::DuringRecord).then(|| Arc::new(Notify::new())),
            usage_write_gate: (stop == Stop::DuringRecord)
                .then(|| Arc::new(tokio::sync::Semaphore::new(0))),
            ..Default::default()
        });
        let event = consume(store, routes.clone(), endpoint, stop).await;
        if stop != Stop::Early {
            assert_eq!(accounting(&event), accounting(&baseline), "{stop:?} {endpoint}");
            assert_eq!(event.stream, baseline.stream);
        }
    }
    if !endpoint.ends_with("/responses") {
        // For Codex-to-Anthropic, response.completed has already been parsed,
        // but its message_stop chunk has not yet been handed downstream.
        consume(Arc::new(RecordingControlStore::default()), routes, endpoint, Stop::BeforeTerminal)
            .await;
    }
}

#[tokio::test]
async fn codex_stream_drop_classification_and_usage_match_full_consumption() {
    let _env = crate::CODEX_UPSTREAM_ENV_LOCK.lock().expect("Codex env");
    let upstream = spawn_codex_test_upstream(
        Arc::new(CapturedCodexUpstream::default()),
        post(fake_codex_responses),
    )
    .await;
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", upstream);
    for endpoint in ["/v1/responses", "/v1/chat/completions", "/api/llm-gateway/v1/messages"] {
        assert_drop_accounting(endpoint, static_codex_route_store()).await;
    }
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn codex_preflight_terminal_drop_records_success_with_usage() {
    let _env = crate::CODEX_UPSTREAM_ENV_LOCK.lock().expect("Codex env");
    let upstream = spawn_codex_test_upstream(Arc::new(CapturedCodexUpstream::default()), post(|| async {
        Response::builder().header(header::CONTENT_TYPE,"text/event-stream").body(Body::from(format!(
            "event: response.completed\ndata: {}\n\n", json!({"type":"response.completed","response":{
                "id":"resp_1", "model":"gpt-5.5", "output":[], "usage":{"input_tokens":12,"output_tokens":3}
            }})
        ))).expect("terminal-only fixture")
    })).await;
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", upstream);
    let event = consume(
        Arc::new(RecordingControlStore::default()),
        static_codex_route_store(),
        "/v1/responses",
        Stop::AfterTerminal,
    )
    .await;
    assert_eq!(event.output_tokens, 3);
    assert_eq!(event.input_uncached_tokens, 12);
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn kiro_stream_drop_classification_and_usage_match_full_consumption() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let upstream = spawn_fake_kiro_upstream(Arc::new(CapturedKiroUpstream::default())).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    assert_drop_accounting("/api/kiro-gateway/v1/messages", static_kiro_route_store()).await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn explicit_stream_failure_is_not_hidden_by_a_prior_terminal_event() {
    let store = Arc::new(RecordingControlStore::default());
    let mut guard = super::super::CodexStreamRecordGuard {
        prepared: llm_access_codex::request::prepare_gateway_request_from_bytes(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &HeaderMap::new(),
            Bytes::from_static(br#"{"model":"gpt-5.5","stream":true,"input":"hello"}"#),
            4096,
        )
        .expect("prepared request"),
        key: store
            .authenticate_bearer_secret("codex-secret")
            .await
            .expect("auth")
            .expect("key"),
        route: codex_route_for_account("codex-a", "upstream-token"),
        control_store: store.clone(),
        affinity_config: CodexAffinityRuntimeConfig::default(),
        status: StatusCode::OK,
        usage_meta: usage_meta_for_retry_test(),
        usage_collector: llm_access_codex::response::SseUsageCollector::default(),
        state: super::super::StreamRecordState::Pending,
        record_committed: false,
    };
    guard.usage_collector.observe_event(&eventsource_stream::Event {
        event: "response.completed".into(),
        data: json!({"type":"response.completed","response":{"usage":{"input_tokens":12,"output_tokens":3}}}).to_string(),
        ..Default::default()
    });
    guard.mark_completed();
    guard.mark_upstream_failure(
        StatusCode::BAD_GATEWAY,
        "trailing transport failure",
        &Bytes::new(),
    );
    drop(guard);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 502);
    assert_eq!(events[0].stream.stream_completed_cleanly, Some(false));
    assert_eq!(events[0].stream.downstream_disconnect, Some(false));
    let diagnostics: serde_json::Value = serde_json::from_str(
        events[0]
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diagnostics["downstream_disconnect_reason"], "internal_stream_error");
}

#[tokio::test]
async fn kiro_error_chunk_drop_records_upstream_failure_not_client_disconnect() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let upstream = spawn_fake_kiro_model_temporarily_unavailable_after_partial_upstream(Arc::new(
        CapturedKiroUpstream::default(),
    ))
    .await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    let event = consume(
        Arc::new(RecordingControlStore::default()),
        static_kiro_route_store(),
        "/api/kiro-gateway/v1/messages",
        Stop::AfterError,
    )
    .await;
    assert!(event.status_code >= 400);
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}
