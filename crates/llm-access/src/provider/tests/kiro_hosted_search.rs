use serde_json::Value;

use super::*;
use crate::provider as gateway;

#[derive(Default)]
struct Fixture {
    captured: Arc<CapturedKiroUpstream>,
    turns: AtomicUsize,
    searches: AtomicUsize,
    client_tool: bool,
    repeat_search: bool,
    mcp_error: bool,
    mcp_started: Notify,
    stall_mcp: bool,
    stall_generation: bool,
    gate_generation: bool,
    finish_generation: Notify,
    no_search: bool,
    review_after_search: bool,
    reviews: AtomicUsize,
}
async fn generate(
    State(fixture): State<Arc<Fixture>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    if fixture.review_after_search {
        let (parts, body) = request.into_parts();
        let body = to_bytes(body, 2 * 1024 * 1024).await.expect("body");
        let value: Value = serde_json::from_slice(&body).expect("JSON");
        if value["conversationState"]["currentMessage"]["userInputMessage"]["modelId"]
            == "permission-classifier"
        {
            fixture.reviews.fetch_add(1, Ordering::SeqCst);
            return super::kiro_safeguards::native(vec![
                ("assistantResponseEvent", json!({"content":"SAFE"})),
                (
                    "metadataEvent",
                    json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":11,"outputTokens":1}}),
                ),
                ("meteringEvent", json!({"unit":"credit","usage":0.002})),
            ]);
        }
        return generate_model(fixture, headers, Request::from_parts(parts, Body::from(body)))
            .await;
    }
    generate_model(fixture, headers, request).await
}
async fn generate_model(
    fixture: Arc<Fixture>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    let turn = fixture.turns.fetch_add(1, Ordering::SeqCst);
    let _ = fake_kiro_generate(State(fixture.captured.clone()), headers, request).await;
    if fixture.stall_generation {
        return (
            [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
            Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>()),
        )
            .into_response();
    }
    if fixture.gate_generation {
        let body = async_stream::stream! {
            for text in ["First part from the model.", " Another part before completion."] {
                yield Ok::<_, std::io::Error>(kiro_event_frame(
                    "assistantResponseEvent", &json!({"content":text}),
                ));
            }
            fixture.finish_generation.notified().await;
            yield Ok(kiro_event_frame("metadataEvent", &json!({
                "stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":100,"outputTokens":10}
            })));
            yield Ok(kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})));
        };
        return (
            [(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")],
            Body::from_stream(body),
        )
            .into_response();
    }
    let mut events = if !fixture.no_search && (turn == 0 || (fixture.repeat_search && turn == 1)) {
        vec![
            kiro_event_frame("assistantResponseEvent", &json!({"content":"Checking sources."})),
            kiro_event_frame(
                "toolUseEvent",
                &json!({"name":"web_search","toolUseId":format!("search-{turn}"),"input":"{\"query\":\"Kiro docs\"}","stop":true}),
            ),
        ]
    } else {
        vec![kiro_event_frame(
            "assistantResponseEvent",
            &json!({"content":"Kiro documentation confirms the answer: https://kiro.dev/docs/"}),
        )]
    };
    if (fixture.client_tool && turn == 0) || (fixture.review_after_search && turn == 1) {
        events.push(kiro_event_frame("toolUseEvent", &json!({"name":"read_file","toolUseId":"client-1","input":"{\"path\":\"README.md\"}","stop":true})));
    }
    events.push(kiro_event_frame("metadataEvent", &json!({"stopReason":if turn==0 {"TOOL_USE"} else {"END_TURN"},"tokenUsage":{"uncachedInputTokens":100,"outputTokens":10}})));
    events.push(kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})));
    ([(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")], kiro_eventstream_body(events))
        .into_response()
}
async fn search(
    State(fixture): State<Arc<Fixture>>,
    headers: HeaderMap,
    request: Request<Body>,
) -> Response {
    fixture.searches.fetch_add(1, Ordering::SeqCst);
    let _ = fake_kiro_mcp(State(fixture.captured.clone()), headers, request).await;
    fixture.mcp_started.notify_one();
    if fixture.stall_mcp {
        std::future::pending::<()>().await;
    }
    let result = if fixture.mcp_error {
        json!({"isError":true,"content":[{"type":"text","text":"search unavailable"}]})
    } else {
        json!({"structuredContent":{"results":[{"title":"Kiro docs","url":"https://kiro.dev/docs/","snippet":"Documented answer"}]}})
    };
    Json(json!({"jsonrpc":"2.0","result":result})).into_response()
}
async fn setup(
    fixture: Arc<Fixture>,
) -> (gateway::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/generateAssistantResponse", post(generate))
        .route("/mcp", post(search))
        .with_state(fixture);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    let store = Arc::new(RecordingControlStore::default());
    let mut route = static_kiro_route();
    route.cache_estimation_enabled = false;
    (
        gateway::ProviderState::new(
            store.clone(),
            Arc::new(StaticRouteStore {
                kiro_route: route,
            }),
        ),
        store,
        task,
    )
}
fn request(stream: bool, max_uses: usize) -> Request<Body> {
    Request::builder().method("POST").uri("/api/kiro-gateway/v1/messages").header("x-api-key","valid-secret").header(header::CONTENT_TYPE,"application/json").body(Body::from(json!({
        "model":"claude-sonnet-4-6","max_tokens":1024,"stream":stream,
        "messages":[{"role":"user","content":"Research Kiro and inspect the project if useful"}],
        "tools":[{"type":"web_search_20250305","name":"web_search","max_uses":max_uses},{"name":"read_file","description":"Read a local file","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}],
        "tool_choice":{"type":"auto"}
    }).to_string())).expect("request")
}

#[tokio::test]
async fn hosted_search_runs_native_mcp_loop_and_aggregates_usage() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for stream in [false, true] {
        let fixture = Arc::new(Fixture::default());
        let (state, store, server) = setup(fixture.clone()).await;
        let response = gateway::provider_entry(state, request(stream, 3)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let id = response.headers()["x-llm-usage-id"]
            .to_str()
            .expect("id")
            .to_owned();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8(bytes.to_vec()).expect("utf8");
        assert!(body.contains("server_tool_use"), "{body}");
        assert!(body.contains("web_search_tool_result"), "{body}");
        assert!(body.contains("Kiro documentation confirms"), "{body}");
        assert_eq!(fixture.turns.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.searches.load(Ordering::SeqCst), 1);
        if stream {
            assert_eq!(body.matches("event: message_start").count(), 1);
            assert_eq!(body.matches("event: message_delta").count(), 1);
            assert_eq!(body.matches("event: message_stop").count(), 1);
            assert!(
                body.find("web_search_tool_result").expect("results")
                    < body.find("Kiro documentation confirms").expect("answer")
            );
            let mut blocks = Vec::new();
            let mut open = None;
            for event in body
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .map(|line| serde_json::from_str::<Value>(line).expect("SSE event"))
            {
                match event["type"].as_str() {
                    Some("content_block_start") => {
                        let index = blocks.len();
                        assert_eq!(event["index"], index, "{body}");
                        assert_eq!(open.replace(index), None, "{body}");
                        blocks.push(event["content_block"].clone());
                    },
                    Some("content_block_delta") => {
                        assert_eq!(event["index"], open.expect("open block"), "{body}")
                    },
                    Some("content_block_stop") => {
                        assert_eq!(event["index"], open.take().expect("open block"), "{body}")
                    },
                    Some("message_delta") => {
                        assert_eq!(event["usage"]["input_tokens"], 200);
                        assert_eq!(event["usage"]["output_tokens"], 20);
                        assert_eq!(event["usage"]["server_tool_use"]["web_search_requests"], 1);
                    },
                    _ => {},
                }
            }
            assert!(open.is_none());
            assert_eq!(
                blocks
                    .iter()
                    .map(|block| block["type"].as_str().expect("block type"))
                    .collect::<Vec<_>>(),
                ["text", "server_tool_use", "web_search_tool_result", "text"],
                "{body}"
            );
            assert_eq!(blocks[1]["id"], blocks[2]["tool_use_id"]);
        } else {
            let body: Value = serde_json::from_str(&body).expect("json");
            assert_eq!(body["usage"]["input_tokens"], 200);
            assert_eq!(body["usage"]["output_tokens"], 20);
            assert_eq!(body["usage"]["server_tool_use"]["web_search_requests"], 1);
        }
        let requests = fixture.captured.requests.lock().expect("requests");
        assert_eq!(requests.iter().map(|r| r.path.as_str()).collect::<Vec<_>>(), [
            "/generateAssistantResponse",
            "/mcp",
            "/generateAssistantResponse"
        ]);
        let next = &requests[2].body["conversationState"];
        assert_eq!(
            next["history"][1]["assistantResponseMessage"]["toolUses"][0]["toolUseId"],
            "search-0"
        );
        assert_eq!(
            next["currentMessage"]["userInputMessage"]["userInputMessageContext"]["toolResults"][0]
                ["toolUseId"],
            "search-0"
        );
        assert!(next["currentMessage"]["userInputMessage"]["userInputMessageContext"]
            ["toolResults"][0]["content"][0]["text"]
            .as_str()
            .expect("result")
            .contains("Documented answer"));
        assert!(requests
            .iter()
            .all(|r| r.authorization.as_deref() == Some("Bearer kiro-upstream-token")));
        drop(requests);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("usage");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id, id);
        assert_eq!(events[0].input_uncached_tokens, 200);
        assert_eq!(events[0].output_tokens, 20);
        assert_eq!(events[0].credit_usage.as_deref(), Some("0.5"));
        assert!(events[0].credit_usage_missing);
        assert_eq!(events[0].status_code, 200);
        server.abort();
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_keeps_client_tools_and_bounds_searches() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for (client_tool, repeat_search, expected_turns) in [(true, false, 1), (false, true, 3)] {
        let fixture = Arc::new(Fixture {
            client_tool,
            repeat_search,
            ..Default::default()
        });
        let (state, store, server) = setup(fixture.clone()).await;
        let response = gateway::provider_entry(state, request(false, 1)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(fixture.turns.load(Ordering::SeqCst), expected_turns);
        assert_eq!(fixture.searches.load(Ordering::SeqCst), 1);
        if client_tool {
            assert_eq!(body["stop_reason"], "tool_use");
            assert!(body["content"]
                .as_array()
                .expect("content")
                .iter()
                .any(|b| b["type"] == "tool_use" && b["id"] == "client-1"));
        } else {
            assert!(body.to_string().contains("max_uses_exceeded"));
        }
        wait_for_usage_event_count(&store, 1).await;
        assert_eq!(store.usage_events.lock().expect("usage").len(), 1);
        server.abort();
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_rechecks_the_active_identity_and_budget_before_each_continuation() {
    struct Routes {
        change: &'static str,
        fixture: Arc<Fixture>,
        route: ProviderKiroRoute,
    }
    impl llm_access_core::store::native::ProviderRouteStore for Routes {
        async fn resolve_kiro_route(
            &self,
            _: &AuthenticatedKey,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            Ok(Some(self.route.clone()))
        }
        async fn resolve_kiro_account_route(
            &self,
            _: &str,
        ) -> anyhow::Result<Option<ProviderKiroRoute>> {
            let mut current = self.route.clone();
            if self.change == "before_search" && self.fixture.turns.load(Ordering::SeqCst) > 0 {
                return Ok(None);
            }
            if self.fixture.searches.load(Ordering::SeqCst) > 0 {
                match self.change {
                    "disabled" => return Ok(None),
                    "different" => current.routing_identity = "new-identity".into(),
                    "credit" => current.cached_remaining_credits = Some(0.0),
                    "rpm" => current.account_request_rpm_limit = 2,
                    _ => {},
                }
            }
            Ok(Some(current))
        }
        async fn save_kiro_auth_update(&self, _: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
            Ok(())
        }
    }
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for change in ["before_search", "disabled", "different", "credit", "rpm", "ceiling"] {
        let fixture = Arc::new(Fixture::default());
        let (mut state, store, server) = setup(fixture.clone()).await;
        let mut route = static_kiro_route();
        route.cache_estimation_enabled = false;
        route.account_request_rpm_limit = 10;
        state.route_store = Arc::new(Routes {
            fixture: fixture.clone(),
            change,
            route,
        });
        if change == "ceiling" {
            state.rpm_limiter = Arc::new(gateway::RpmLimiter::with_scope_ceiling("kiro:", 2));
        }
        let rpm = state.rpm_limiter.clone();
        let response = gateway::provider_entry(state, request(false, 2)).await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        assert!(!status.is_success(), "{change}");
        assert!(!String::from_utf8_lossy(&bytes).contains("Kiro documentation confirms"));
        let searched = usize::from(change != "before_search");
        assert_eq!(fixture.turns.load(Ordering::SeqCst), 1, "{change}");
        assert_eq!(fixture.searches.load(Ordering::SeqCst), searched, "{change}");
        assert_eq!(rpm.snapshot("kiro:kiro-a", 10, Instant::now()).observed, 1 + searched as u64);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("usage");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].credit_usage.as_deref(), Some("0.25"));
        server.abort();
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_mcp_failure_is_recorded_once_without_fabricating_answer() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for stream in [false, true] {
        let fixture = Arc::new(Fixture {
            mcp_error: true,
            ..Default::default()
        });
        let (state, store, server) = setup(fixture.clone()).await;
        let response = gateway::provider_entry(state, request(stream, 2)).await;
        assert_eq!(
            response.status(),
            if stream { StatusCode::OK } else { StatusCode::BAD_GATEWAY }
        );
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes);
        assert!(!body.contains("Kiro documentation confirms"));
        if stream {
            assert!(body.contains("Checking sources."));
            assert!(body.contains("event: error"));
            assert!(!body.contains("event: message_stop"));
        }
        assert_eq!(fixture.turns.load(Ordering::SeqCst), 1);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("usage");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, 502);
        assert!(events[0]
            .upstream_request
            .url
            .as_deref()
            .is_some_and(|url| url.ends_with("/mcp")));
        assert_eq!(events[0].credit_usage.as_deref(), Some("0.25"));
        server.abort();
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_disconnect_cancels_work_and_records_completed_turns() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let fixture = Arc::new(Fixture {
        stall_mcp: true,
        ..Default::default()
    });
    let (state, store, server) = setup(fixture.clone()).await;
    let response = gateway::provider_entry(state, request(true, 2)).await;
    let mut stream = response.into_body().into_data_stream();
    let read = tokio::spawn(async move { while stream.next().await.is_some() {} });
    tokio::time::timeout(Duration::from_secs(5), fixture.mcp_started.notified())
        .await
        .expect("MCP started");
    read.abort();
    let _ = read.await;
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 499);
    assert_eq!(events[0].stream.downstream_disconnect, Some(true));
    assert_eq!(events[0].credit_usage.as_deref(), Some("0.25"));
    assert_eq!(fixture.turns.load(Ordering::SeqCst), 1);
    server.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_stream_starts_before_the_first_model_turn_finishes() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let fixture = Arc::new(Fixture {
        stall_generation: true,
        ..Default::default()
    });
    let (state, store, server) = setup(fixture).await;
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        gateway::provider_entry(state, request(true, 2)),
    )
    .await
    .expect("headers must not await model completion");
    let mut stream = response.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("stream start")
        .expect("frame")
        .expect("bytes");
    assert!(String::from_utf8_lossy(&first).contains(": keep-alive"));
    drop(stream);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 499);
    assert!(events[0].usage_missing);
    server.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_auto_can_answer_without_executing_search() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for stream in [false, true] {
        let fixture = Arc::new(Fixture {
            no_search: true,
            gate_generation: stream,
            ..Default::default()
        });
        let (state, store, server) = setup(fixture.clone()).await;
        let response = gateway::provider_entry(state, request(stream, 5)).await;
        assert_eq!(response.status(), StatusCode::OK);
        if stream {
            let mut stream = response.into_body().into_data_stream();
            let mut text = String::new();
            tokio::time::timeout(Duration::from_secs(3), async {
                while !text.contains("Another part before completion") {
                    let chunk = stream.next().await.expect("open stream").expect("bytes");
                    text.push_str(std::str::from_utf8(&chunk).expect("utf8"));
                }
            })
            .await
            .expect("both text deltas before the upstream finishes");
            assert!(text.contains("First part from the model"), "{text}");
            assert_eq!(text.matches("\"type\":\"text_delta\"").count(), 2, "{text}");
            assert!(!text.contains("event: message_delta"), "{text}");
            fixture.finish_generation.notify_one();
            while let Some(chunk) = stream.next().await {
                text.push_str(std::str::from_utf8(&chunk.expect("bytes")).expect("utf8"));
            }
            assert!(text.contains("event: message_stop"), "{text}");
            assert!(!text.contains("srvtoolu_"), "{text}");
        } else {
            let bytes = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            assert!(!String::from_utf8_lossy(&bytes).contains("srvtoolu_"));
        }
        assert_eq!(fixture.turns.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.searches.load(Ordering::SeqCst), 0);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("usage");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, 200);
        assert!(!events[0].credit_usage_missing);
        if stream {
            assert!(events[0].timing.first_sse_write_ms.is_some());
            assert_eq!(events[0].timing.stream_finish_ms, events[0].timing.latency_ms);
        }
        server.abort();
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_disconnect_keeps_usage_from_active_model_stream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    let fixture = Arc::new(Fixture {
        gate_generation: true,
        ..Default::default()
    });
    let (state, store, server) = setup(fixture.clone()).await;
    let response = gateway::provider_entry(state, request(true, 2)).await;
    let mut stream = response.into_body().into_data_stream();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let chunk = stream.next().await.expect("open stream").expect("bytes");
            if String::from_utf8_lossy(&chunk).contains("First part from the model") {
                break;
            }
        }
    })
    .await
    .expect("text before disconnect");
    drop(stream);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status_code, 499);
    assert!(events[0].output_tokens > 0);
    assert!(events[0].usage_missing);
    assert_eq!(fixture.searches.load(Ordering::SeqCst), 0);
    server.abort();
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn hosted_search_reviews_only_client_tools_and_retains_all_model_costs() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("env");
    for stream in [false, true] {
        let fixture = Arc::new(Fixture {
            review_after_search: true,
            ..Fixture::default()
        });
        let (state, store, server) = setup(fixture.clone()).await;
        let (parts, body) = request(stream, 3).into_parts();
        let mut body: Value =
            serde_json::from_slice(&to_bytes(body, 1024 * 1024).await.expect("body"))
                .expect("JSON");
        body["safeguards"] = json!([{"type":"dangerous_tool_use","classifier_context":{"v":1,"rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"allow":[],"soft_deny":[],"hard_deny":[],"environment":[]}}}]);
        let response = gateway::provider_entry(
            state,
            Request::from_parts(parts, Body::from(body.to_string())),
        )
        .await;
        let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .expect("response");
        let text = String::from_utf8(bytes.to_vec()).expect("UTF8");
        let body: Value = if stream {
            text.lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .map(|data| serde_json::from_str::<Value>(data).expect("event"))
                .find(|event| event["type"] == "message_delta")
                .expect("final delta")
        } else {
            serde_json::from_str(&text).expect("JSON")
        };
        let verdicts =
            if stream { &body["delta"]["safeguard_results"] } else { &body["safeguard_results"] };
        assert_eq!(
            verdicts[0]["status"]["tool_uses"]["client-1"]["outcome"], "not_flagged",
            "{text}"
        );
        assert_eq!(body["usage"]["input_tokens"], 211);
        assert_eq!(body["usage"]["output_tokens"], 21);
        assert_eq!(fixture.turns.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.searches.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.reviews.load(Ordering::SeqCst), 1);
        wait_for_usage_event_count(&store, 1).await;
        let records = store.usage_events.lock().expect("records");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].input_uncached_tokens, 211);
        let diagnostics: Value = serde_json::from_str(
            records[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        let accounting: llm_access_core::store::RequestUsageAccounting =
            serde_json::from_value(diagnostics["request_accounting"].clone()).expect("accounting");
        assert_eq!(accounting.key.input_uncached_tokens, 211);
        assert_eq!(
            accounting
                .accounts
                .iter()
                .map(|cost| cost.input_uncached_tokens)
                .sum::<i64>(),
            211
        );
        assert_eq!(accounting.accounts.len(), 2);
        drop(records);
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        server.abort();
    }
}
