use axum::Json;
use llm_access_core::store::{AnthropicUpstreamChannelUsageDelta, CodexSessionSnapshot};

use super::*;
use crate::provider::request_usage::{RequestUsage, RequestUsageStore, CURRENT};

#[derive(Default)]
struct Store {
    events: Mutex<Vec<UsageEvent>>,
    persisted: tokio::sync::Notify,
}
#[async_trait]
impl ControlStore for Store {
    async fn resolve_codex_identity_aliases(
        &self,
        proposed: &[llm_access_core::store::CodexIdentityAlias],
    ) -> anyhow::Result<Vec<llm_access_core::store::CodexIdentityAlias>> {
        Ok(proposed.to_vec())
    }
    async fn load_codex_session_snapshots(&self) -> anyhow::Result<Vec<CodexSessionSnapshot>> {
        Ok(vec![])
    }
    async fn save_codex_session_snapshots(&self, _: &[CodexSessionSnapshot]) -> anyhow::Result<()> {
        Ok(())
    }
    async fn authenticate_bearer_secret(
        &self,
        _: &str,
    ) -> anyhow::Result<Option<AuthenticatedKey>> {
        Ok(None)
    }
    async fn record_codex_image_key_usage(
        &self,
        _: &str,
        _: Option<u64>,
        _: i64,
    ) -> anyhow::Result<()> {
        Ok(())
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
    let context =
        RequestUsage::new(axum::http::Method::POST, "/v1/responses".parse().expect("uri"));
    let root = UsageRequestChain {
        chain_id: "chain".into(),
        request_usage_event_id: context.id.clone(),
        attempt_usage_event_ids: vec![context.id.clone(), "attempt-1".into()],
        attempt: 0,
        attempt_offset: 0,
        previous_usage_event_id: None,
    };
    let collector = Arc::new(ChainStore {
        inner: Arc::new(RequestUsageStore {
            inner: store.clone(),
            context: context.clone(),
            key_id: "key".into(),
        }),
        original: Bytes::from_static(br#"{"model":"gpt-6-astra","input":"hello"}"#),
        key_id: "key".into(),
        planned_ids: Arc::new(Mutex::new(root.attempt_usage_event_ids.clone())),
        root,
        observed: Mutex::default(),
        observed_notify: tokio::sync::Notify::new(),
        relay_failure: Mutex::default(),
        progress: Arc::default(),
        events: Mutex::default(),
        outcome: Mutex::default(),
        started: Instant::now(),
        base: UsageEvent {
            event_id: context.id.clone(),
            key_id: "key".into(),
            provider_type: ProviderType::Codex,
            model: Some("gpt-6-astra".into()),
            created_at_ms: 1,
            request_method: "POST".into(),
            endpoint: "/v1/responses".into(),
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
        assert_eq!(diag["codex_request_chain"]["attempts"][0]["status_code"], status);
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
    first.input_uncached_tokens = 280_000;
    first.output_tokens = 10;
    first.billable_tokens = 280_010;
    first.routing_diagnostics_json =
        Some(json!({"codex_request_chain":collector.root}).to_string());
    let mut placeholder = first.clone();
    placeholder.input_uncached_tokens = 0;
    placeholder.output_tokens = 0;
    placeholder.billable_tokens = 0;
    placeholder.routing_diagnostics_json = Some(
        json!({"codex_request_chain":collector.root, "codex_chain_synthetic":true}).to_string(),
    );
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
        routing_diagnostics_json: Some(json!({"codex_request_chain":chain}).to_string()),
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
    assert!(event.error_message.is_none());
    let diag: Value = serde_json::from_str(
        event
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    assert_eq!(diag["codex_request_chain"]["attempt_count"], 2);
    let batch =
        UsageRollupBatch::from_usage_events("test".into(), None, 2, &[event]).expect("billing");
    assert_eq!(batch.source_event_count, 1);
    assert_eq!(batch.account_model_deltas.len(), 2);
    assert_eq!(batch.deltas[0].billable_tokens, 280_130);
    assert_ne!(
        batch.account_model_deltas[0].pricing_tier,
        batch.account_model_deltas[1].pricing_tier
    );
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
                            "codex_request_chain":chain,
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
        let attempts = diagnostics["codex_request_chain"]["attempts"]
            .as_array()
            .expect("attempts");
        assert_eq!(attempts.len(), 2);
        assert!(attempts
            .iter()
            .all(|attempt| attempt["routing_diagnostics_json"]["moderation_fallback_chain"]
                ["previous_attempts"]
                .is_null()));
    }
}
