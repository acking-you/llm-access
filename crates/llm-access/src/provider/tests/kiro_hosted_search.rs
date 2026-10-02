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
    no_search: bool,
}
async fn generate(
    State(fixture): State<Arc<Fixture>>,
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
    if fixture.client_tool && turn == 0 {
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
                codex_route: codex_route_for_account("codex-a", "token"),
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
            assert_eq!(body.matches("event: message_stop").count(), 1);
            assert!(
                body.find("web_search_tool_result").expect("results")
                    < body.find("Kiro documentation confirms").expect("answer")
            );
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
            ..Default::default()
        });
        let (state, store, server) = setup(fixture.clone()).await;
        let response = gateway::provider_entry(state, request(stream, 5)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert!(!String::from_utf8_lossy(&bytes).contains("srvtoolu_"));
        assert_eq!(fixture.turns.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.searches.load(Ordering::SeqCst), 0);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("usage");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].status_code, 200);
        assert!(!events[0].credit_usage_missing);
        server.abort();
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}
