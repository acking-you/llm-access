//! Real local HTTP fixtures cover model routing and external protocol
//! boundaries.
use axum::extract::OriginalUri;
use llm_access_core::store::{FallbackGraph, FallbackService, FallbackServiceProtocol};

use super::*;

type RecordedRequest = (String, HeaderMap, serde_json::Value);

#[derive(Clone, Default)]
struct Fixture {
    calls: Arc<Mutex<Vec<RecordedRequest>>>,
    failures: Arc<HashSet<String>>,
    stream_failures: Arc<HashSet<String>>,
    slow_headers: Arc<HashSet<String>>,
    stalled_bodies: Arc<HashSet<String>>,
    retry_after: Option<u64>,
    scripted_failures: Arc<Mutex<HashMap<String, std::collections::VecDeque<bool>>>>,
}

async fn upstream(
    State(fixture): State<Fixture>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let channel = if uri.path().starts_with("/v1/") {
        if headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            == Some("Bearer cursor-fixture-key")
        {
            "cursor".to_string()
        } else {
            "antigravity".to_string()
        }
    } else {
        uri.path()
            .split('/')
            .nth(1)
            .expect("valid test fixture")
            .to_string()
    };
    fixture.calls.lock().expect("valid test fixture").push((
        channel.clone(),
        headers,
        body.clone(),
    ));
    if fixture.slow_headers.contains(&channel) {
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    if fixture.stalled_bodies.contains(&channel) {
        return (
            [(header::CONTENT_TYPE, "application/json")],
            Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>()),
        )
            .into_response();
    }
    let failed = fixture
        .scripted_failures
        .lock()
        .expect("fixture lock")
        .get_mut(&channel)
        .and_then(std::collections::VecDeque::pop_front)
        .unwrap_or_else(|| fixture.failures.contains(&channel));
    if failed {
        let mut response = (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":{"message":"fixture unavailable"}})),
        )
            .into_response();
        if let Some(delay) = fixture.retry_after {
            response.headers_mut().insert(
                header::RETRY_AFTER,
                delay.to_string().parse().expect("valid test fixture"),
            );
        }
        return response;
    }
    let model = body["model"].as_str().expect("valid test fixture");
    let messages = uri.path().ends_with("/messages");
    let chat = uri.path().ends_with("/chat/completions");
    let reply = if messages {
        json!({"id":"msg_test","type":"message","role":"assistant","model":model,"content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":9,"output_tokens":3}})
    } else if chat {
        json!({"id":"chat_test","object":"chat.completion","model":model,"choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12}})
    } else {
        json!({"id":"resp_test","object":"response","model":model,"status":"completed","output":[{"id":"m","type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}],"usage":{"input_tokens":9,"output_tokens":3}})
    };
    if body["stream"] != true {
        return Json(reply).into_response();
    }
    let events = if messages {
        vec![
            json!({"type":"message_start","message":{"id":"msg_test","type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":9,"output_tokens":0}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}),
            json!({"type":"message_stop"}),
        ]
    } else if chat {
        vec![
            json!({"id":"chat_test","model":model,"choices":[{"index":0,"delta":{"role":"assistant","content":"hello"},"finish_reason":null}]}),
            json!({"id":"chat_test","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12}}),
        ]
    } else {
        vec![
            json!({"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":"hello"}),
            json!({"type":"response.completed","response":reply}),
        ]
    };
    let mut stream: String = events
        .into_iter()
        .map(|value| format!("data: {value}\n\n"))
        .collect();
    if fixture.stream_failures.contains(&channel) {
        stream = format!(
            "data: {}\n\ndata: {}\n\n",
            json!({"type":"response.output_text.delta","delta":"partial","output_index":0,"content_index":0}),
            json!({"type":"error","error":{"type":"overloaded_error","message":"fixture stream failure"}})
        );
    } else if chat {
        stream.push_str("data: [DONE]\n\n");
    }
    ([(header::CONTENT_TYPE, "text/event-stream")], stream).into_response()
}

async fn setup(
    fixture: Fixture,
    graph: serde_json::Value,
    protocols: &[(&str, FallbackServiceProtocol)],
) -> (super::super::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid test fixture");
    let base = format!("http://{}", listener.local_addr().expect("valid test fixture"));
    let app = Router::new()
        .route("/{channel}/v1/{*path}", post(upstream))
        .route("/v1/{*path}", post(upstream))
        .with_state(fixture);
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("valid test fixture");
    });
    let graph: FallbackGraph = serde_json::from_value(graph).expect("valid test fixture");
    graph.validate().expect("valid test fixture");
    let store = Arc::new(RecordingControlStore::default());
    {
        let mut policy = store.codex_fallback.lock().expect("valid test fixture");
        policy.enabled = true;
        policy.targets.clear();
        policy.graph = Some(graph);
    }
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        Arc::new(EmptyProviderRouteStore),
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                moderation_fallback_base_url: base.clone(),
                moderation_fallback_api_key: "cursor-fixture-key".into(),
                moderation_fallback_additional_targets: vec![
                    llm_access_core::store::ModerationFallbackTarget {
                        provider_type: "antigravity".into(),
                        base_url: base.clone(),
                        api_key: "antigravity-fixture-key".into(),
                        model: "gemini-fixture".into(),
                    },
                ],
                fallback_services: protocols
                    .iter()
                    .map(|(id, protocol)| FallbackService {
                        id: (*id).into(),
                        name: (*id).into(),
                        base_url: format!("{base}/{id}/v1"),
                        protocol: *protocol,
                        api_key: "external-service-secret".into(),
                        has_api_key: true,
                    })
                    .collect(),
                ..Default::default()
            },
        }),
    );
    (state, store, server)
}

fn node(id: &str, alias: Option<&str>) -> serde_json::Value {
    json!({"id":id,"name":id,"provider_type":"custom","service_id":id,"models":[{"model":"gpt-5.5","upstream_model":alias}]})
}

async fn invoke(
    state: super::super::ProviderState,
    endpoint: &str,
    stream: bool,
) -> (StatusCode, String) {
    let mut body = if endpoint.ends_with("messages") || endpoint.ends_with("completions") {
        json!({"model":"gpt-5.5","messages":[{"role":"user","content":"hello"}],"max_tokens":256})
    } else {
        json!({"model":"gpt-5.5","input":"hello"})
    };
    body["stream"] = json!(stream);
    let response = super::super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri(endpoint)
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-admin-token", "must-not-forward")
            .header("cookie", "must-not-forward")
            .body(Body::from(body.to_string()))
            .expect("valid test fixture"),
    )
    .await;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("valid test fixture");
    (status, String::from_utf8(bytes.to_vec()).expect("valid test fixture"))
}

#[tokio::test]
async fn custom_graph_retries_peers_then_next_stage_without_leaking_alias_or_credentials() {
    let fixture = Fixture {
        failures: Arc::new(HashSet::from(["a".into(), "b".into()])),
        ..Default::default()
    };
    let mut a = node("a", Some("vendor-alias"));
    a["policy"] = json!({"retries":1,"retry_delay_ms":0});
    let mut excluded = node("excluded", None);
    excluded["models"][0]["model"] = json!("vendor-alias");
    let graph = json!({"entry":"one","stages":[
        {"id":"two","name":"second","nodes":[node("c",None)]},
        {"id":"one","name":"first","next":"two","strategy":"ordered","nodes":[a,excluded,node("b",None)]}]});
    let protocols = ["a", "b", "c", "excluded"].map(|id| (id, FallbackServiceProtocol::Responses));
    let (state, store, server) = setup(fixture.clone(), graph, &protocols).await;
    let (status, reply) = invoke(state, "/v1/responses", false).await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert!(reply.contains("hello"));
    let calls = fixture.calls.lock().expect("valid test fixture");
    assert_eq!(calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(), ["a", "a", "b", "c"]);
    assert_eq!(calls[0].2["model"], "vendor-alias");
    assert_eq!(calls[2].2["model"], "gpt-5.5");
    assert_eq!(calls[3].2["model"], "gpt-5.5");
    for (_, headers, _) in calls.iter() {
        assert_eq!(headers[header::AUTHORIZATION], "Bearer external-service-secret");
        assert!(!headers.contains_key("x-admin-token"));
        assert!(!headers.contains_key("cookie"));
        assert!(!headers
            .keys()
            .any(|name| name.as_str().starts_with("x-llm-access-")));
    }
    let events = store.usage_events.lock().expect("valid test fixture");
    assert!(!serde_json::to_string(&*events)
        .expect("valid test fixture")
        .contains("external-service-secret"));
    assert!(events.iter().any(|event| event
        .routing_diagnostics_json
        .as_deref()
        .is_some_and(|raw| raw.contains("\"node_id\":\"c\""))));
    server.abort();
}

#[tokio::test]
async fn all_custom_protocols_serve_responses_messages_and_chat_buffered_and_streaming() {
    for protocol in [
        FallbackServiceProtocol::Responses,
        FallbackServiceProtocol::ChatCompletions,
        FallbackServiceProtocol::AnthropicMessages,
    ] {
        for endpoint in ["/v1/responses", "/api/codex-gateway/v1/messages", "/v1/chat/completions"]
        {
            for stream in [false, true] {
                let fixture = Fixture::default();
                let graph = json!({"entry":"one","stages":[{"id":"one","name":"first","nodes":[node("a",Some("upstream-alias"))]}]});
                let (state, _, server) = setup(fixture.clone(), graph, &[("a", protocol)]).await;
                let (status, body) = invoke(state, endpoint, stream).await;
                assert_eq!(
                    status,
                    StatusCode::OK,
                    "{protocol:?} {endpoint} stream={stream}: {body}"
                );
                assert!(body.contains("hello"), "{protocol:?} {endpoint} stream={stream}: {body}");
                if stream {
                    assert!(
                        body.contains("response.completed")
                            || body.contains("message_stop")
                            || body.contains("[DONE]"),
                        "{body}"
                    );
                }
                let calls = fixture.calls.lock().expect("valid test fixture");
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].2["model"], "upstream-alias");
                if protocol == FallbackServiceProtocol::AnthropicMessages {
                    assert_eq!(calls[0].1["x-api-key"], "external-service-secret");
                    assert!(!calls[0].1.contains_key(header::AUTHORIZATION));
                }
                server.abort();
            }
        }
    }
}

#[tokio::test]
async fn unmatched_models_never_call_custom_services_and_stream_policy_controls_switching() {
    let fixture = Fixture::default();
    let mut unmatched = node("a", None);
    unmatched["models"][0]["model"] = json!("another");
    let graph = json!({"entry":"one","stages":[{"id":"one","name":"first","nodes":[unmatched]}]});
    let (state, _, server) =
        setup(fixture.clone(), graph, &[("a", FallbackServiceProtocol::Responses)]).await;
    assert_eq!(invoke(state, "/v1/responses", false).await.0, StatusCode::SERVICE_UNAVAILABLE);
    assert!(fixture.calls.lock().expect("valid test fixture").is_empty());
    server.abort();
    for allow in [false, true] {
        let fixture = Fixture {
            stream_failures: Arc::new(HashSet::from(["a".into()])),
            ..Default::default()
        };
        let graph = json!({"entry":"one","continue_after_stream_failure":allow,"stages":[{"id":"one","name":"first","strategy":"ordered","nodes":[node("a",None),node("b",None)]}]});
        let (state, _, server) = setup(fixture.clone(), graph, &[
            ("a", FallbackServiceProtocol::Responses),
            ("b", FallbackServiceProtocol::Responses),
        ])
        .await;
        let (_, body) = invoke(state, "/v1/responses", true).await;
        assert_eq!(
            fixture.calls.lock().expect("valid test fixture").len(),
            if allow { 2 } else { 1 },
            "{body}"
        );
        server.abort();
    }
}

#[tokio::test]
async fn graph_node_deadlines_switch_peers_and_retry_after_respects_total_budget() {
    for policy in [
        json!({"headers_timeout_seconds":1}),
        json!({"body_idle_timeout_seconds":1}),
        json!({"total_timeout_seconds":1}),
    ] {
        let headers = !policy["headers_timeout_seconds"].is_null();
        let fixture = Fixture {
            slow_headers: Arc::new(if headers {
                HashSet::from(["a".into()])
            } else {
                HashSet::new()
            }),
            stalled_bodies: Arc::new(if headers {
                HashSet::new()
            } else {
                HashSet::from(["a".into()])
            }),
            ..Default::default()
        };
        let mut a = node("a", None);
        a["policy"] = policy;
        let graph = json!({"entry":"one","stages":[{"id":"one","name":"First","strategy":"ordered","nodes":[a,node("b",None)]}]});
        let (state, _, server) = setup(fixture.clone(), graph, &[
            ("a", FallbackServiceProtocol::Responses),
            ("b", FallbackServiceProtocol::Responses),
        ])
        .await;
        let result =
            tokio::time::timeout(Duration::from_secs(3), invoke(state, "/v1/responses", false))
                .await
                .expect("node deadline");
        assert_eq!(result.0, StatusCode::OK, "{}", result.1);
        assert_eq!(fixture.calls.lock().expect("valid test fixture").len(), 2);
        server.abort();
    }
    for terminal in [false, true] {
        let fixture = Fixture {
            failures: Arc::new(HashSet::from(["a".into()])),
            retry_after: Some(20),
            ..Default::default()
        };
        let mut a = node("a", None);
        a["policy"] = json!({"retries":5,"retry_delay_ms":0,"total_timeout_seconds":1,"fallback_statuses":if terminal {vec![429]}else{vec![]}});
        let graph = json!({"entry":"one","stages":[{"id":"one","name":"First","strategy":"ordered","nodes":[a,node("b",None)]}]});
        let (state, _, server) = setup(fixture.clone(), graph, &[
            ("a", FallbackServiceProtocol::Responses),
            ("b", FallbackServiceProtocol::Responses),
        ])
        .await;
        let result =
            tokio::time::timeout(Duration::from_secs(2), invoke(state, "/v1/responses", false))
                .await
                .expect("retry exceeds node budget");
        assert_eq!(
            result.0,
            if terminal { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK }
        );
        assert_eq!(
            fixture.calls.lock().expect("valid test fixture").len(),
            if terminal { 1 } else { 2 }
        );
        server.abort();
    }
}

#[tokio::test]
async fn dropping_downstream_does_not_start_the_next_graph_node() {
    let fixture = Fixture {
        stream_failures: Arc::new(HashSet::from(["a".into()])),
        ..Default::default()
    };
    let graph = json!({"entry":"one","stages":[{"id":"one","name":"First","strategy":"ordered","nodes":[node("a",None),node("b",None)]}]});
    let (state, _, server) = setup(fixture.clone(), graph, &[
        ("a", FallbackServiceProtocol::Responses),
        ("b", FallbackServiceProtocol::Responses),
    ])
    .await;
    let response = super::super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({"model":"gpt-5.5","input":"hello","stream":true}).to_string()))
            .expect("valid test fixture"),
    )
    .await;
    let mut stream = response.into_body().into_data_stream();
    assert!(stream.next().await.is_some());
    drop(stream);
    tokio::task::yield_now().await;
    assert_eq!(fixture.calls.lock().expect("valid test fixture").len(), 1);
    server.abort();
}

#[tokio::test]
async fn round_robin_only_advances_groups_that_receive_traffic() {
    let fixture = Fixture {
        scripted_failures: Arc::new(Mutex::new(HashMap::from([(
            "a".into(),
            [false, true, false, true].into(),
        )]))),
        ..Default::default()
    };
    let first = uuid::Uuid::new_v4().simple().to_string();
    let second = uuid::Uuid::new_v4().simple().to_string();
    let graph = json!({"entry":first,"stages":[
        {"id":first,"name":"First","next":second,"strategy":"ordered","nodes":[node("a",None)]},
        {"id":second,"name":"Second","strategy":"round_robin","nodes":[node("c",None),node("d",None)]}
    ]});
    let protocols = ["a", "c", "d"].map(|id| (id, FallbackServiceProtocol::Responses));
    let (state, _, server) = setup(fixture.clone(), graph, &protocols).await;
    for _ in 0..4 {
        let (status, reply) = invoke(state.clone(), "/v1/responses", false).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
    }
    assert_eq!(
        fixture
            .calls
            .lock()
            .expect("fixture lock")
            .iter()
            .map(|call| call.0.clone())
            .collect::<Vec<_>>(),
        ["a", "a", "c", "a", "a", "d"]
    );
    server.abort();
}

#[tokio::test]
async fn inner_routes_retry_then_switch_transport_and_preserve_next_stage_model() {
    let fixture = Fixture {
        failures: Arc::new(HashSet::from(["cursor".into(), "antigravity".into()])),
        ..Default::default()
    };
    let graph = json!({"entry":"managed","stages":[
        {"id":"managed","name":"Managed","next":"next","strategy":"ordered","nodes":[
            {"id":"cursor","provider_type":"cursor","models":[{"model":"gpt-5.5"}],
             "policy":{"retries":1,"retry_delay_ms":0},"managed_routing":{"strategy":"ordered","routes":[
                {"id":"build","provider":"grok","model":"grok-4.6","weight":1},
                {"id":"disabled","provider":"cursor","model":"grok-4.6","weight":0},
                {"id":"bot","provider":"grok_bot","model":"grok-4.20","weight":1}]}},
            {"id":"ag","provider_type":"antigravity","models":[{"model":"gpt-5.5"}],
             "managed_routing":{"strategy":"ordered","routes":[
                {"id":"gemini","provider":"antigravity","model":"gemini-fixture","weight":1},
                {"id":"claude","provider":"antigravity","model":"claude-fixture","weight":1}]}}
        ]},
        {"id":"next","name":"Next","nodes":[node("final",None)]}
    ]});
    let (state, store, server) =
        setup(fixture.clone(), graph, &[("final", FallbackServiceProtocol::Responses)]).await;
    let (status, _) = invoke(state, "/v1/responses", false).await;
    assert_eq!(status, StatusCode::OK);
    let calls = fixture.calls.lock().expect("calls");
    assert_eq!(
        calls
            .iter()
            .map(|(_, _, body)| body["model"].as_str().expect("model"))
            .collect::<Vec<_>>(),
        [
            "grok:grok-4.6",
            "grok:grok-4.6",
            "grok-bot:grok-4.20",
            "grok-bot:grok-4.20",
            "gemini-fixture",
            "claude-fixture",
            "gpt-5.5"
        ]
    );
    assert!(store
        .usage_events
        .lock()
        .expect("usage")
        .iter()
        .any(|event| event
            .routing_diagnostics_json
            .as_deref()
            .is_some_and(|raw| raw.contains("managed_route") && raw.contains("grok_bot"))));
    server.abort();
}

#[tokio::test]
async fn fallback_encryption_switch_cleans_original_body_before_external_dispatch() {
    let fixture = Fixture::default();
    let graph =
        json!({"entry":"one","stages":[{"id":"one","name":"One","nodes":[node("target",None)]}]});
    let (state, store, server) =
        setup(fixture.clone(), graph, &[("target", FallbackServiceProtocol::Responses)]).await;
    store
        .codex_strip_encrypted_content
        .store(true, Ordering::SeqCst);
    let body = json!({"model":"gpt-5.5","input":[
        {"type":"reasoning","id":"rs_valid","encrypted_content":"do-not-forward","summary":[{"type":"summary_text","text":"readable history"}]},
        {"role":"user","content":"hello"}
    ]});
    let response = super::super::provider_entry(
        state,
        Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("consume response");
    let calls = fixture.calls.lock().expect("calls");
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].2.to_string().contains("do-not-forward"));
    assert!(calls[0].2.to_string().contains("readable history"));
    server.abort();
}

#[tokio::test]
async fn inner_routes_share_node_deadline_and_respect_fallback_statuses() {
    for deadline in [false, true] {
        let fixture = Fixture {
            failures: Arc::new(HashSet::from(["cursor".into()])),
            slow_headers: Arc::new(if deadline {
                HashSet::from(["cursor".into()])
            } else {
                HashSet::new()
            }),
            ..Default::default()
        };
        let policy = if deadline {
            json!({"total_timeout_seconds":1})
        } else {
            json!({"fallback_statuses":[500]})
        };
        let graph = json!({"entry":"one","stages":[
            {"id":"one","name":"One","next":"next","nodes":[{"id":"cursor","provider_type":"cursor",
                "models":[{"model":"gpt-5.5"}],"policy":policy,"managed_routing":{"strategy":"ordered","routes":[
                    {"id":"first","provider":"grok","model":"grok-4.6","weight":1},
                    {"id":"second","provider":"cursor","model":"grok-4.6","weight":1}]}}]},
            {"id":"next","name":"Next","nodes":[node("final",None)]}
        ]});
        let (state, _, server) =
            setup(fixture.clone(), graph, &[("final", FallbackServiceProtocol::Responses)]).await;
        let start = std::time::Instant::now();
        let (status, _) = invoke(state, "/v1/responses", false).await;
        assert_eq!(status, if deadline { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE });
        let calls = fixture.calls.lock().expect("calls");
        assert_eq!(calls.len(), if deadline { 2 } else { 1 });
        assert_eq!(calls[0].2["model"], "grok:grok-4.6");
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "node deadline must not reset for each inner route"
        );
        server.abort();
    }
}
