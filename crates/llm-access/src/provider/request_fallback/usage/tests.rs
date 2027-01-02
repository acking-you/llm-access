use axum::{response::IntoResponse, Json};
use llm_access_core::store::AnthropicUpstreamChannelUsageDelta;

use super::*;
use crate::provider::request_usage::{RequestUsage, RequestUsageStore, CURRENT};

#[derive(Default)]
struct Store {
    events: Mutex<Vec<UsageEvent>>,
    persisted: tokio::sync::Notify,
}
impl llm_access_core::store::native::ControlStore for Store {
    async fn authenticate_bearer_secret(
        &self,
        _: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        Ok(None)
    }
    async fn record_anthropic_upstream_channel_usage(
        &self,
        _: &str,
        _: AnthropicUpstreamChannelUsageDelta,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn apply_usage_rollup(&self, event: &UsageEvent) -> anyhow::Result<()> {
        self.events.lock().push(event.clone());
        self.persisted.notify_one();
        Ok(())
    }
}

fn fixture() -> (Arc<Store>, Arc<RequestUsage>, Arc<ChainStore>) {
    let store = Arc::new(Store::default());
    let context = RequestUsage::new(axum::http::Method::POST, "/v1/messages".parse().expect("uri"));
    let root = UsageRequestChain {
        chain_id: "chain".into(),
        request_usage_event_id: context.id.clone(),
        attempt_usage_event_ids: vec![context.id.clone(), "attempt-1".into()],
        attempt: 0,
        attempt_offset: 0,
        previous_usage_event_id: None,
    };
    let collector = Arc::new(ChainStore {
        affinity:None,
        liftgate:Default::default(),
        observed_tools: Mutex::default(),
        protocol_trace: Default::default(),
        inner: Arc::new(RequestUsageStore {
            inner: store.clone(),
            context: context.clone(),
            key_id: "key".into(),
        }),
        original: Bytes::from_static(
            br#"{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hello"}]}"#,
        ),
        key_id: "key".into(),
        planned_ids: Arc::new(Mutex::new(root.attempt_usage_event_ids.clone())),
        root,
        observed: Mutex::default(),
        observed_notify: tokio::sync::Notify::new(),
        relay_failure: Mutex::default(),
        summary_windows: Mutex::default(),
        progress: Arc::default(),
        events: Mutex::default(),
        outcome: Mutex::default(),
        started: Instant::now(),
        base: UsageEvent {
            event_id: context.id.clone(),
            key_id: "key".into(),
            provider_type: ProviderType::Kiro,
            model: Some("claude-sonnet-4-6".into()),
            created_at_ms: 1,
            request_method: "POST".into(),
            endpoint: "/v1/messages".into(),
            ..Default::default()
        },
    });
    (store, context, collector)
}

async fn recorded(store: &Store) -> UsageEvent {
    tokio::time::timeout(Duration::from_secs(2), store.persisted.notified())
        .await
        .expect("request recorded");
    let events = store.events.lock();
    assert_eq!(events.len(), 1);
    events[0].clone()
}

fn kiro_context_fixture() -> (Arc<Store>, Arc<RequestUsage>, Arc<ChainStore>) {
    let (store, context, mut collector) = fixture();
    let chain = Arc::get_mut(&mut collector).expect("sole collector");
    chain.base.provider_type = ProviderType::Kiro;
    chain.base.model = Some("claude-opus-5.5".into());
    let mut native = chain.base.clone();
    native.status_code = 413;
    native.error_class = Some("kiro_context_compaction_cannot_fit".into());
    native.error_message =
        Some("Prompt is too long: protected content cannot fit the model context window.".into());
    let mut fallback = chain.base.clone();
    fallback.event_id = "attempt-1".into();
    fallback.mapped_model = Some("grok-4.7".into());
    fallback.status_code = 503;
    fallback.error_class = Some("moderation_fallback_upstream".into());
    fallback.error_message = Some("Cursor KV blob store limit exceeded".into());
    fallback.error_body = Some("fallback body".into());
    chain.events.get_mut().insert(0, native);
    chain.events.get_mut().insert(1, fallback);
    (store, context, collector)
}

#[tokio::test]
async fn rejected_route_keeps_last_send_when_final_attempt_is_a_local_limit() {
    let (store, _, collector) = kiro_context_fixture();
    {
        let mut attempts = collector.events.lock();
        for (index, event) in attempts.iter_mut() {
            let mut detail = json!({"review_fallback":{"trigger":"content_review","source":"existing_review","allowed":true}});
            if *index == 0 {
                detail["review_dispatch"] =
                    json!({"started":true,"receiver":"grok_build","model":"grok-4.7"});
            } else {
                event.status_code = 402;
                event.error_class = Some("grok_balance_skipped".into());
            }
            event.routing_diagnostics_json = Some(detail.to_string());
        }
    }
    collector.outcome.lock().status = 402;
    drop(collector);
    let event = recorded(&store).await;
    let data: Value = serde_json::from_str(
        event
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("json");
    assert_eq!(data["review_dispatch"]["count"], 1);
    assert_eq!(data["review_dispatch"]["receiver"], "grok_build");
    assert_eq!(data["review_dispatch"]["grok_build"], true);
    assert_eq!(data["request_chain"]["attempt_count"], 2);
    assert!(data["request_chain"]["attempts"][1]["routing_diagnostics_json"]["review_dispatch"]
        .is_null());
}

#[tokio::test]
async fn final_preflight_does_not_erase_or_duplicate_the_last_actual_protocol() {
    use crate::provider::upstream_protocol::{SendInfo, Wire};

    let (store, _, collector) = kiro_context_fixture();
    drop(collector.protocol_trace.at(0).start(SendInfo {
        protocol: Wire::KiroResponses,
        scope: "inference",
        account: "a",
        model: Some("claude-opus-5.5"),
    }));
    collector.outcome.lock().status = 503;
    drop(collector);
    let event = recorded(&store).await;
    let json: Value =
        serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("details"))
            .expect("JSON");
    let layers = &json["request_chain"]["attempts"];
    assert_eq!(json["upstream_protocol"], "kiro_responses");
    assert_eq!(
        layers[0]["routing_diagnostics_json"]["protocol_attempts"][0]["outcome"],
        "cancelled"
    );
    assert_eq!(layers[1]["routing_diagnostics_json"]["protocol_attempts"], json!([]));
    assert!(layers[1]["upstream_protocol"].is_null());
}

#[tokio::test]
async fn exhausted_fallback_returns_and_records_the_native_compaction_error() {
    for status in [400, 401, 403, 413, 429, 502, 503] {
        let (store, context, collector) = kiro_context_fixture();
        collector
            .events
            .lock()
            .get_mut(&1)
            .expect("fallback")
            .status_code = status;
        let completion = CURRENT
            .scope(context, async { Completion::new(collector.clone()) })
            .await;
        let response = completion.respond((StatusCode::from_u16(status as u16).expect("status"),
            Json(json!({"type":"error","error":{"type":"api_error","message":"fallback failed"}}))).into_response());
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let bytes = to_bytes(response.into_body(), 4096).await.expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("JSON");
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert!(body["error"]["message"]
            .as_str()
            .expect("message")
            .starts_with("Prompt is too long"));
        drop(collector);
        let event = recorded(&store).await;
        assert_eq!(event.status_code, 413);
        assert_eq!(event.error_class.as_deref(), Some("kiro_context_compaction_cannot_fit"));
        assert_eq!(event.error_message.as_deref(), body["error"]["message"].as_str());
        assert_eq!(event.error_body.as_deref(), std::str::from_utf8(&bytes).ok());
        let diag: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diag["request_chain"]["attempts"][0]["status_code"], 413);
        assert_eq!(diag["request_chain"]["attempts"][1]["status_code"], status);
        assert_eq!(diag["client_compaction_error"]["terminal_attempt_status_code"], status);
    }
}

#[tokio::test]
async fn compaction_does_not_replace_success_cancellation_or_non_context_errors() {
    for (status, message, native_status, provider) in [
        (200, "success", 413, ProviderType::Kiro),
        (499, "Client disconnected", 413, ProviderType::Kiro),
        (503, "fallback failed", 400, ProviderType::Kiro),
        (503, "fallback failed", 413, ProviderType::Cursor),
    ] {
        let (store, context, mut collector) = kiro_context_fixture();
        let chain = Arc::get_mut(&mut collector).expect("sole collector");
        chain.base.provider_type = provider;
        chain
            .events
            .get_mut()
            .get_mut(&0)
            .expect("native")
            .status_code = native_status;
        let fallback = chain.events.get_mut().get_mut(&1).expect("fallback");
        fallback.status_code = status;
        fallback.error_message = Some(message.into());
        let completion = CURRENT
            .scope(context, async { Completion::new(collector.clone()) })
            .await;
        let response = completion.respond(
            (StatusCode::from_u16(status as u16).expect("status"), message).into_response(),
        );
        assert_eq!(response.status().as_u16(), status as u16);
        drop(response);
        drop(collector);
        assert_eq!(recorded(&store).await.status_code, status);
    }
}

#[tokio::test]
async fn fragmented_sse_errors_keep_compaction_signal_and_exact_usage_bytes() {
    for status in [403, 503] {
        let wire = format!(
            "{}event: error\ndata: {}\n\n",
            concat!(
                ": keepalive\n\n",
                "data: {\"type\":\"message_start\",\"message\":{\"content\":[]}}\n\n",
            ),
            json!({
                "type":"error", "status":status,
                "error":{"type":"api_error", "message":"fallback permission denied"}
            })
        );
        for chunk_size in [1, 2, 7, wire.len()] {
            let (store, context, collector) = kiro_context_fixture();
            collector
                .events
                .lock()
                .get_mut(&1)
                .expect("fallback")
                .status_code = status;
            let completion = CURRENT
                .scope(context, async { Completion::new(collector.clone()) })
                .await;
            let chunks: Vec<_> = wire
                .as_bytes()
                .chunks(chunk_size)
                .map(Bytes::copy_from_slice)
                .collect();
            let response = completion.respond(
                (
                    [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(futures_util::stream::iter(
                        chunks.into_iter().map(Ok::<_, std::io::Error>),
                    )),
                )
                    .into_response(),
            );
            let bytes = to_bytes(response.into_body(), 4096).await.expect("stream");
            let mut decoder = llm_access_support::sse::SseDecoder::default();
            let frames = decoder.push(&bytes).expect("valid SSE");
            decoder.finish().expect("frame boundary");
            let error: Value =
                serde_json::from_str(&frames.last().expect("error").data).expect("JSON");
            assert_eq!(error["status"], 413);
            assert_eq!(error["error"]["type"], "invalid_request_error");
            assert!(error["error"]["message"]
                .as_str()
                .expect("message")
                .starts_with("Prompt is too long"));
            drop(collector);
            let event = recorded(&store).await;
            assert_eq!(event.status_code, 413);
            assert_eq!(event.stream.bytes_streamed, Some(bytes.len() as i64));
            assert_eq!(event.stream.downstream_disconnect, Some(false));
            assert!(event.timing.first_sse_write_ms.is_none());
        }
    }
}

#[tokio::test]
async fn sse_compaction_does_not_rewrite_after_output() {
    for message in ["fallback failed", "safety refusal"] {
        let prefix = concat!(
            "data: ",
            r#"{"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}"#,
            "\n\n"
        );
        let (store, context, collector) = kiro_context_fixture();
        let completion = CURRENT
            .scope(context, async { Completion::new(collector.clone()) })
            .await;
        let error = json!({"type":"error","status":503,"error":{"type":"overloaded_error","message":message}});
        let frame = llm_access_support::sse::encode_json_sse("error", &error);
        let response = completion.respond(
            (
                [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                format!("{prefix}{}", std::str::from_utf8(&frame).expect("UTF-8")),
            )
                .into_response(),
        );
        let bytes = to_bytes(response.into_body(), 4096).await.expect("stream");
        assert!(!String::from_utf8_lossy(&bytes).contains("Prompt is too long"));
        assert!(String::from_utf8_lossy(&bytes).contains(message));
        drop(collector);
        assert_eq!(recorded(&store).await.status_code, 503);
    }
}

#[tokio::test]
async fn failed_stream_preludes_retain_context_errors_but_cancellation_stays_499() {
    for failure in 0..3 {
        let (store, context, collector) = kiro_context_fixture();
        let completion = CURRENT
            .scope(context, async { Completion::new(collector.clone()) })
            .await;
        let chunks = match failure {
            0 => vec![Err(std::io::Error::other("upstream transport closed"))],
            1 => vec![Ok(Bytes::from_static(b"data: {\"type\":\"error\""))],
            _ => vec![Ok(Bytes::from_static(b"data: \xff\n\n"))],
        };
        let response = completion.respond(
            (
                [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(futures_util::stream::iter(chunks)),
            )
                .into_response(),
        );
        let bytes = to_bytes(response.into_body(), 4096)
            .await
            .expect("compaction SSE");
        assert!(String::from_utf8_lossy(&bytes).contains("Prompt is too long"));
        drop(collector);
        assert_eq!(recorded(&store).await.status_code, 413);
    }
    let (store, context, collector) = kiro_context_fixture();
    let completion = CURRENT
        .scope(context, async { Completion::new(collector.clone()) })
        .await;
    drop(completion.respond(
        ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], "data: {}\n\n").into_response(),
    ));
    drop(collector);
    assert_eq!(recorded(&store).await.status_code, 499);
}

#[tokio::test]
async fn unclassified_upstream_context_errors_keep_details_private() {
    let (_store, context, collector) = kiro_context_fixture();
    {
        let mut events = collector.events.lock();
        let native = events.get_mut(&0).expect("native");
        native.error_class = None;
        native.error_message = Some("Prompt is too long: private upstream detail".into());
    }
    let completion = CURRENT
        .scope(context, async { Completion::new(collector.clone()) })
        .await;
    let response = completion.respond(StatusCode::BAD_GATEWAY.into_response());
    let bytes = to_bytes(response.into_body(), 4096).await.expect("body");
    let body = String::from_utf8_lossy(&bytes);
    assert!(body.contains("Prompt is too long"));
    assert!(!body.contains("private upstream detail"));
}

#[tokio::test]
async fn first_output_timing_is_observed_at_the_final_relay_and_ignores_heartbeats() {
    let (store, context, collector) = fixture();
    let completion = CURRENT
        .scope(context, async { Completion::new(collector.clone()) })
        .await;
    let frames = [
        ": keepalive\n\n",
        "data: {\"type\":\"message_start\",\"message\":{\"content\":[]}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"thinking_delta\",\"\
         thinking\":\"working\"}}\n\n",
        "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"busy\"\
         }}\n\n",
    ];
    let response = completion.respond(
        (
            [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
            Body::from_stream(futures_util::stream::iter(
                frames.map(|frame| Ok::<_, std::io::Error>(Bytes::from_static(frame.as_bytes()))),
            )),
        )
            .into_response(),
    );
    let mut stream = response.into_body().into_data_stream();
    for _ in 0..2 {
        stream.next().await.expect("frame").expect("bytes");
        assert!(collector.outcome.lock().first_output_ms.is_none());
    }
    stream.next().await.expect("thinking").expect("bytes");
    let first = collector
        .outcome
        .lock()
        .first_output_ms
        .expect("output time");
    stream.next().await.expect("error").expect("bytes");
    drop(stream);
    drop(collector);
    let event = recorded(&store).await;
    assert_eq!(event.timing.first_sse_write_ms, Some(first));
    assert_eq!(event.status_code, 503);
    assert_eq!(event.stream.stream_completed_cleanly, Some(false));
}

#[tokio::test]
async fn retryable_failures_drop_payloads_before_collection_and_final_record() {
    for status in [429, 503] {
        let (_store, _context, mut collector) = fixture();
        let mut attempt = collector.base.clone();
        attempt.status_code = status;
        attempt.error_class = Some("retryable_upstream".into());
        attempt.error_message = Some("upstream unavailable".into());
        attempt.error_body = Some("raw error".into());
        attempt.response_body = Some("raw response".into());
        attempt.full_request_json = Some("raw request".into());
        attempt.last_message_content = Some("prompt".into());
        attempt.billable_tokens = 17;
        collector
            .apply_usage_rollup_owned(attempt)
            .await
            .expect("attempt");
        {
            let events = collector.events.lock();
            let retained = events.values().next().expect("retained attempt");
            assert!(retained.error_body.is_none());
            assert!(retained.response_body.is_none());
            assert!(retained.last_message_content.is_none());
        }
        let collector = Arc::get_mut(&mut collector).expect("sole collector");
        collector.outcome.get_mut().status = status as u16;
        collector.outcome.get_mut().error = None;
        let event = collector.complete_usage().expect("completed usage");
        assert!(event.full_request_json.is_none(), "original body must not be reattached");
        assert!(event.error_body.is_none());
        assert!(event.response_body.is_none());
        assert_eq!(event.status_code, status);
        assert_eq!(event.billable_tokens, 17);
        assert_eq!(event.error_message.as_deref(), Some("upstream unavailable"));
        let diag: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diag["request_chain"]["attempts"][0]["status_code"], status);
    }
}

#[tokio::test]
async fn late_provider_finalizer_is_included_once_with_separate_account_costs() {
    let (store, context, collector) = fixture();
    let completion = CURRENT
        .scope(context.clone(), async { Completion::new(collector.clone()) })
        .await;
    let mut first = collector.base.clone();
    first.account_name = Some("a".into());
    first.status_code = 502;
    first.credit_usage = None;
    first.credit_usage_missing = true;
    first.input_uncached_tokens = 280_000;
    first.output_tokens = 10;
    first.billable_tokens = 280_010;
    first.routing_diagnostics_json =
        Some(json!({"request_chain":collector.root,"kiro_cache_routing":{"attempts":[{"selected_account":"a","capability":"listed","exit_reason":"retry_next"}]}}).to_string());
    let mut placeholder = first.clone();
    placeholder.input_uncached_tokens = 0;
    placeholder.output_tokens = 0;
    placeholder.billable_tokens = 0;
    placeholder.routing_diagnostics_json =
        Some(json!({"request_chain":collector.root, "chain_synthetic":true}).to_string());
    collector
        .apply_usage_rollup(&placeholder)
        .await
        .expect("placeholder");
    collector
        .apply_usage_rollup(&placeholder)
        .await
        .expect("duplicate ignored");
    let mut chain = collector.root.clone();
    chain.attempt = 1;
    let second = UsageEvent {
        account_name: Some("b".into()),
        status_code: 200,
        input_uncached_tokens: 100,
        output_tokens: 20,
        billable_tokens: 120,
        credit_usage: Some("0.125".into()),
        credit_usage_missing: false,
        routing_diagnostics_json: Some(json!({"request_chain":chain}).to_string()),
        ..first.clone()
    };
    collector
        .apply_usage_rollup_owned(second)
        .await
        .expect("second");
    let (release, wait) = tokio::sync::oneshot::channel();
    let finalizer = tokio::spawn(async move {
        wait.await.expect("released");
        collector
            .apply_usage_rollup(&first)
            .await
            .expect("late actual usage");
        collector
            .apply_usage_rollup(&first)
            .await
            .expect("duplicate real usage ignored");
    });
    drop(completion.respond(Json(json!({"status":"completed"})).into_response()));
    context
        .record_unhandled(store.clone(), None, StatusCode::BAD_GATEWAY)
        .await;
    assert!(
        store.events.lock().is_empty(),
        "wait for actual finalizer; generic audit must not duplicate"
    );
    release.send(()).expect("release");
    finalizer.await.expect("finalizer");
    let event = recorded(&store).await;
    assert_eq!(event.event_id, context.id);
    assert_eq!(event.status_code, 200);
    assert_eq!(event.output_tokens, 30);
    assert_eq!(event.credit_usage.as_deref(), Some("0.125"));
    assert!(event.credit_usage_missing);
    assert!(event.error_message.is_none());
    let diag: Value = serde_json::from_str(
        event
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diag["request_chain"]["attempt_count"], 2);
    let attempts = &diag["request_chain"]["attempts"];
    assert_eq!(
        attempts[0]["routing_diagnostics_json"]["kiro_cache_routing"]["attempts"][0]["exit_reason"],
        "retry_next"
    );
    assert_eq!(attempts[1]["account_name"], "b");
    let batch =
        UsageRollupBatch::from_usage_events("test".into(), None, 2, &[event]).expect("billing");
    assert_eq!(batch.source_event_count, 1);
    assert_eq!(batch.account_model_deltas.len(), 2);
    assert_eq!(batch.deltas[0].billable_tokens, 280_130);
    let accounts: std::collections::BTreeMap<_, _> = batch
        .account_model_deltas
        .iter()
        .map(|delta| (delta.account_name.as_str(), (delta.billable_tokens, delta.output_tokens)))
        .collect();
    assert_eq!(accounts.get("a"), Some(&(280_010, 10)));
    assert_eq!(accounts.get("b"), Some(&(120, 20)));
    assert!(batch
        .account_model_deltas
        .iter()
        .all(|delta| delta.provider_type == "kiro" && delta.pricing_tier == "standard"));
}

#[tokio::test]
async fn disconnect_and_stream_terminal_paths_record_one_final_outcome() {
    for (frame, consume, expected) in [
        ("data: {\"type\":\"response.completed\"}\n\n", false, 499),
        ("data: {\"type\":\"response.completed\"}\n\n", true, 200),
        (
            concat!(
                "data: ",
                r#"{"type":"response.failed","response":{"error":{"code":"server_error","message":"failed"}}}"#,
                "\n\n"
            ),
            true,
            502,
        ),
        ("data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n", true, 499),
    ] {
        let (store, context, collector) = fixture();
        let completion = CURRENT
            .scope(context.clone(), async { Completion::new(collector) })
            .await;
        let response = completion.respond(
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], frame).into_response(),
        );
        let mut stream = response.into_body().into_data_stream();
        if consume {
            stream.next().await.expect("chunk").expect("bytes");
        }
        drop(stream);
        let event = recorded(&store).await;
        assert_eq!(event.event_id, context.id);
        assert_eq!(event.status_code, expected, "{frame}");
        assert_eq!(event.stream.downstream_disconnect, Some(expected == 499));
    }
    let (store, context, collector) = fixture();
    let completion = CURRENT
        .scope(context, async { Completion::new(collector) })
        .await;
    let response = completion.respond(
        ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], "data: {}\n\n").into_response(),
    );
    to_bytes(response.into_body(), 1000).await.expect("body");
    assert_eq!(recorded(&store).await.status_code, 502, "truncated upstream stream");
}

#[tokio::test]
async fn cancellation_before_response_is_recorded_once() {
    let (store, context, collector) = fixture();
    let completion = CURRENT
        .scope(context.clone(), async { Completion::new(collector) })
        .await;
    drop(completion);
    context
        .record_unhandled(store.clone(), None, StatusCode::BAD_GATEWAY)
        .await;
    let event = recorded(&store).await;
    assert_eq!(event.event_id, context.id);
    assert_eq!(event.status_code, 499);
}

#[tokio::test]
async fn large_fallback_payload_is_retained_once_only_when_requested() {
    for logging in [false, true] {
        let (store, context, mut collector) = fixture();
        let original = Bytes::from(format!(r#"{{"input":"{}"}}"#, "x".repeat(1_000_000)));
        Arc::get_mut(&mut collector)
            .expect("sole collector")
            .original = original.clone();
        let completion = CURRENT
            .scope(context, async { Completion::new(collector.clone()) })
            .await;
        for index in 0..2 {
            let mut chain = collector.root.clone();
            chain.attempt = index;
            let capture = index == 0 || logging;
            collector
                .apply_usage_rollup_owned(UsageEvent {
                    status_code: if index == 0 { 413 } else { 200 },
                    input_uncached_tokens: 7,
                    billable_tokens: 7,
                    full_request_json: capture.then(|| UsageBody::from_bytes(original.clone())),
                    client_request_body_json: capture
                        .then(|| UsageBody::from_bytes(original.clone())),
                    upstream_request_body_json: capture
                        .then(|| UsageBody::from_bytes(original.clone())),
                    response_body: (index == 1 && logging).then(|| "final response".into()),
                    routing_diagnostics_json: Some(
                        json!({
                            "request_chain":chain,
                            "moderation_fallback_chain":{"previous_attempts":[{"status_code":413}]}
                        })
                        .to_string(),
                    ),
                    ..collector.base.clone()
                })
                .await
                .expect("attempt");
        }
        assert!(store.events.lock().is_empty(), "attempts must not enter the queue");
        drop(completion.respond(Json(json!({"ok":true})).into_response()));
        drop(collector);
        let event = recorded(&store).await;
        assert_eq!(event.full_request_json.is_some(), logging);
        assert!(event.client_request_body_json.is_none());
        assert!(event.upstream_request_body_json.is_none());
        assert_eq!(event.response_body.as_deref(), logging.then_some("final response"));
        assert_eq!(event.billable_tokens, 14);
        let encoded = serde_json::to_vec(&event).expect("queue payload");
        assert!(encoded.len() < if logging { 1_020_000 } else { 20_000 });
        let diagnostics: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("diagnostic JSON");
        assert_eq!(
            diagnostics["moderation_fallback_chain"]["previous_attempts"]
                .as_array()
                .expect("previous attempts")
                .len(),
            1
        );
        let attempts = diagnostics["request_chain"]["attempts"]
            .as_array()
            .expect("attempts");
        assert_eq!(attempts.len(), 2);
        assert!(attempts.iter().all(|attempt| {
            attempt["routing_diagnostics_json"]["moderation_fallback_chain"]["previous_attempts"]
                .is_null()
        }));
    }
}

#[tokio::test]
async fn client_reply_observes_only_final_output_and_preserves_receipt_consistency() {
    for (source, stream, consume) in [
        ("grok", false, true),
        ("kiro", true, true),
        ("liftgate", true, true),
        ("grok", true, false),
        ("grok", false, false),
    ] {
        let ledger = llm_access_handoff::Ledger::default();
        let (store, context, collector) = fixture();
        let headers = axum::http::HeaderMap::new();
        let mut body = json!({"messages":[{"role":"user","content":"hello"}]});
        let issuer = ledger.issuer("key", &headers, &body).await;
        *collector.observed_tools.lock() = Some((issuer, Default::default()));
        let completion = CURRENT
            .scope(context.clone(), async { Completion::new(collector.clone()) })
            .await;
        let model = match source {
            "grok" => "grok-4.7",
            "kiro" => "claude-opus-5-5",
            _ => "claude-sonnet-5-6",
        };
        let mut diag = json!({"request_chain":collector.root});
        if source != "kiro" {
            diag["moderation_fallback"] = json!({"attempted":true,"target_provider":if source=="grok"{"cursor"}else{crate::provider::liftgate::PROVIDER},"target_model":model});
        }
        if source == "liftgate" {
            diag["liftgate_recovery"] = json!({"receipt_verified":true,"stage":"P2","stream_finished":true,"status":"running","files":"reclaimed"});
        }
        let mut event = collector.base.clone();
        event.mapped_model = Some(model.to_owned());
        event.status_code = 200;
        event.routing_diagnostics_json = Some(diag.to_string());
        collector
            .apply_usage_rollup(&event)
            .await
            .expect("physical event");
        drop(collector);
        let call =
            json!({"type":"tool_use","id":"toolu_repeat","name":"read","input":{"path":"test"}});
        let output = json!({"type":"message","role":"assistant","content":[call]});
        let response = if stream {
            let mut bytes = String::new();
            for v in [
                json!({"type":"content_block_start","index":0,"content_block":call}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_stop"}),
            ] {
                bytes.push_str(&format!(
                    "event: {}\ndata: {v}\n\n",
                    v["type"].as_str().expect("type")
                ));
            }
            ([(axum::http::header::CONTENT_TYPE, "text/event-stream")], bytes).into_response()
        } else {
            Json(output.clone()).into_response()
        };
        let response = completion.respond(response);
        if consume {
            let bytes = to_bytes(response.into_body(), 65536).await.expect("body");
            if !stream {
                assert_eq!(serde_json::from_slice::<Value>(&bytes).expect("json"), output);
            }
        } else {
            drop(response);
        }
        let event = recorded(&store).await;
        let detail: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("request chain"),
        )
        .expect("json");
        let layer = &detail["request_chain"]["attempts"][0]["routing_diagnostics_json"];
        assert_eq!(event.status_code, if consume { 200 } else { 499 });
        if source == "liftgate" {
            assert_eq!(detail["liftgate_recovery"]["status"], "waiting");
            assert_eq!(detail["liftgate_recovery"], layer["liftgate_recovery"]);
        }
        body["messages"].as_array_mut().expect("messages").extend([output,
            json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_repeat","content":"done"}]})]);
        let link = ledger
            .link("key", &headers, &body, &context.id, model)
            .await;
        let result = link.pending(model, "anthropic_messages");
        assert_eq!(result["source"], if consume { source } else { "unknown" });
        if consume {
            assert_eq!(result["source_model"], model);
            assert_eq!(result["source_usage_id"], context.id);
        }
    }
}
