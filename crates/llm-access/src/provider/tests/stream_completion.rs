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
    let request = if endpoint.ends_with("/responses") {
        json!({"model":"claude-sonnet-4-6","stream":true,"input":[{"role":"user","content":"hello"}]})
    } else {
        json!({"model":"claude-sonnet-4-6","stream":true,"max_tokens":128,"messages":[{"role":"user","content":"hello"}]})
    };
    let secret = "valid-secret";
    let response = super::super::provider_entry(
        super::super::ProviderState::new(store.clone(), routes),
        Request::builder()
            .method("POST")
            .uri(endpoint)
            .header(header::AUTHORIZATION, format!("Bearer {secret}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(request.to_string()))
            .expect("stream request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let terminal = if endpoint.ends_with("/responses") {
        "event: response.completed"
    } else {
        "event: message_stop"
    };
    let before_terminal = "event: message_delta";
    let mut observed_bytes = 0;
    let mut frames = Vec::new();
    let mut reached_stop = false;
    while let Some(chunk) = tokio::time::timeout(Duration::from_secs(3), body.next())
        .await
        .expect("stream progress")
    {
        let chunk = chunk.expect("SSE chunk");
        observed_bytes += chunk.len() as i64;
        if endpoint.ends_with("/responses"){frames.extend_from_slice(&chunk);}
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
                assert!(end.is_none(), "write should be blocked: {end:?}");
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
    if endpoint.ends_with("/responses") {
        assert_eq!(event.endpoint, "/v1/responses");
        assert_eq!(event.protocol_family, llm_access_core::provider::ProtocolFamily::OpenAi);
        if stop == Stop::Exhaust {
            let wire = std::str::from_utf8(&frames).expect("Responses SSE");
            assert!(!wire.contains("[DONE]"));
            let mut kinds = Vec::new();
            for frame in wire
                .split("\n\n")
                .filter(|frame| frame.starts_with("event: "))
            {
                let (name, data) = frame.split_once("\ndata: ").expect("named SSE");
                let value: serde_json::Value =
                    serde_json::from_str(data).expect("valid Responses event");
                assert_eq!(value["type"], &name[7..]);
                assert_eq!(value["sequence_number"], kinds.len());
                kinds.push(&name[7..]);
            }
            assert_eq!(kinds.first(), Some(&"response.created"));
            assert!(kinds.contains(&"response.output_text.delta"));
            assert_eq!(kinds.last(), Some(&"response.completed"));
        }
    }
    let completed = matches!(stop, Stop::Exhaust | Stop::AfterTerminal | Stop::DuringRecord);
    assert_eq!(event.stream.stream_completed_cleanly, Some(completed), "{stop:?} {endpoint}");
    assert_eq!(
        event.stream.downstream_disconnect,
        Some(matches!(stop, Stop::Early | Stop::BeforeTerminal)),
        "{stop:?} {endpoint}"
    );
    if matches!(stop, Stop::Early | Stop::BeforeTerminal) {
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
        consume(Arc::new(RecordingControlStore::default()), routes, endpoint, Stop::BeforeTerminal)
            .await;
    }
}



#[tokio::test]
async fn kiro_stream_drop_classification_and_usage_match_full_consumption() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let upstream = spawn_fake_kiro_upstream(Arc::new(CapturedKiroUpstream::default())).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    assert_drop_accounting("/api/kiro-gateway/v1/messages", static_kiro_route_store()).await;
    assert_drop_accounting("/v1/responses", static_kiro_route_store()).await;
    let store = Arc::new(RecordingControlStore::default());
    for (endpoint, json, status) in [
        (
            "/api/kiro-gateway/v1/responses",
            json!({"model":"claude-sonnet-4-6","store":false,"instructions":"Be concise","input":"hello","max_output_tokens":128}),
            StatusCode::OK,
        ),
        (
            "/api/llm-access/v1/responses",
            json!({"model":"claude-sonnet-4-6","previous_response_id":"resp_prior","input":"hello"}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let response = super::super::provider_entry(
            super::super::ProviderState::new(store.clone(), static_kiro_route_store()),
            Request::builder()
                .method("POST")
                .uri(endpoint)
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json.to_string()))
                .expect("request"),
        )
        .await;
        let actual = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body");
        let value: serde_json::Value = serde_json::from_slice(&bytes).expect("Responses JSON");
        assert_eq!(actual, status, "{value}");
        if status.is_success() {
            assert_eq!(value["object"], "response");
            assert_eq!(value["status"], "completed");
            assert!(value["id"]
                .as_str()
                .expect("response ID")
                .starts_with("resp_"));
            assert_eq!(value["output"][0]["content"][0]["text"], "hello back");
            assert_eq!(value["usage"]["output_tokens"], 3);
        } else {
            assert_eq!(value["error"]["param"], "previous_response_id");
        }
    }
    wait_for_usage_event_count(&store, 2).await;
    let events = store.usage_events.lock().expect("events");
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].endpoint, "/v1/responses");
    assert!(events[0].output_tokens > 0);
    assert_eq!(events[1].status_code, 400);
    drop(events);
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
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
