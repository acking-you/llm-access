use futures_util::SinkExt;
use serde_json::Value;
use tungstenite::client::IntoClientRequest;

use super::*;

fn identity_wire_body(cache: &str, thread: &str) -> Value {
    let functions: serde_json::Map<String, Value> = (0..160).map(|i| (format!("tool_{i}"), json!({
        "name":format!("tool_{i}"), "direct":false, "code_mode_name":format!("demo.tool_{i}"),
        "deferred":false, "source":{"kind":"mcp", "server_name":"demo"},
    }))).collect();
    json!({
        "model":"gpt-6-astra", "instructions":"Guardian policy", "tool_choice":"none",
        "prompt_cache_key":cache, "input":[
            {"type":"message", "id":"msg_keep", "role":"user", "content":[{"type":"input_text", "text":"classify"}],
             "internal_chat_message_metadata_passthrough":{"turn_id":"client-turn", "create_time":123.5}},
            {"type":"compaction", "id":"cmp_keep", "encrypted_content":"opaque-checkpoint"},
        ],
        "client_metadata":{
            "session_id":"root-session", "thread_id":thread, "turn_id":"client-turn",
            "parent_response_id":"resp-parent", "x-openai-subagent":"guardian",
            "x-codex-turn-metadata":json!({
                "session_id":"root-session", "thread_id":thread, "turn_id":"client-turn",
                "parent_thread_id":"parent-thread", "guardian_classifier_source_thread_id":"parent-thread",
                "context_window_id":"55555555-5555-4555-8555-555555555555", "window_id":format!("{thread}:3"),
                "workspaces":{"/tmp/项目🚀":{"has_changes":true}},
                "tool_namespaces_info":{"demo":{"name":"demo", "functions":functions}},
            }).to_string(),
        },
    })
}

fn assert_identity_on_wire(headers: &HeaderMap, body: &Value, client_thread: &str) {
    let header_json = headers["x-codex-turn-metadata"]
        .to_str()
        .expect("ASCII metadata header");
    assert!(header_json.is_ascii());
    assert!(header_json.len() < 2_000);
    let turn: Value = serde_json::from_str(header_json).expect("turn header JSON");
    assert!(turn.get("tool_namespaces_info").is_none());
    assert_eq!(turn["session_id"].as_str(), headers["session-id"].to_str().ok());
    assert_eq!(turn["thread_id"].as_str(), headers["thread-id"].to_str().ok());
    assert_ne!(turn["session_id"], "root-session");
    assert_ne!(turn["thread_id"], client_thread);
    assert_ne!(turn["turn_id"], "client-turn");
    assert_ne!(turn["context_window_id"], "55555555-5555-4555-8555-555555555555");
    assert_eq!(turn["guardian_classifier_source_thread_id"], turn["parent_thread_id"]);
    assert!(turn["workspaces"].get("/tmp/项目🚀").is_some());
    for field in [
        "session_id",
        "thread_id",
        "turn_id",
        "context_window_id",
        "parent_thread_id",
        "guardian_classifier_source_thread_id",
    ] {
        assert_eq!(
            uuid::Uuid::parse_str(turn[field].as_str().expect("identity string"))
                .expect("UUID")
                .get_version_num(),
            7,
            "{field}"
        );
    }
    if let Some(metadata) = body.get("client_metadata") {
        let body_turn: Value = serde_json::from_str(
            metadata["x-codex-turn-metadata"]
                .as_str()
                .expect("serialized body metadata"),
        )
        .expect("parse body metadata");
        assert_eq!(
            body_turn["tool_namespaces_info"]["demo"]["functions"]
                .as_object()
                .expect("tool inventory object")
                .len(),
            160
        );
        assert_eq!(metadata["thread_id"], turn["thread_id"]);
        assert_eq!(metadata["turn_id"], turn["turn_id"]);
        for (field, value) in turn.as_object().expect("header metadata object") {
            assert_eq!(&body_turn[field], value, "{field}");
        }
    }
    let input = body["input"].as_array().expect("input array");
    let message = input
        .iter()
        .find(|item| item["id"] == "msg_keep")
        .expect("replay message id retained");
    assert_eq!(message["internal_chat_message_metadata_passthrough"]["turn_id"], turn["turn_id"]);
    assert_eq!(message["content"][0]["text"], "classify");
    assert!(input
        .iter()
        .any(|item| item["id"] == "cmp_keep" && item["encrypted_content"] == "opaque-checkpoint"));
    if body.get("previous_response_id").is_some() {
        assert_eq!(input.len(), 2, "incremental input must not grow a new prefix");
        return;
    }
    if body.get("instructions").is_some() {
        assert_eq!(input.len(), 2, "compact keeps its endpoint-specific instructions field");
        return;
    }
    // Upstream derives the base message ID from thread namespace and text.
    let namespace = uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_OID,
        turn["thread_id"]
            .as_str()
            .expect("valid protocol regression fixture")
            .as_bytes(),
    );
    assert_eq!(input[0]["role"], "developer");
    let instructions = input[0]["content"][0]["text"]
        .as_str()
        .expect("valid protocol regression fixture");
    assert_eq!(
        input[0]["id"],
        format!("msg_{}", uuid::Uuid::new_v5(&namespace, instructions.as_bytes()))
    );
    assert!(input.iter().all(|item| item["type"] != "additional_tools"));
}

#[tokio::test]
async fn http_and_compact_send_consistent_account_identity_and_restore_echoes() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    type Captures = Arc<Mutex<Vec<(HeaderMap, Value)>>>;
    let captures = Captures::default();
    let app = Router::new().route("/v1/{*path}", post(
        |State(captures): State<Captures>, headers: HeaderMap, request: Request<Body>| async move {
            let compact = request.uri().path().ends_with("/compact");
            let body = read_codex_upstream_request_body(&headers, request).await;
            let body: Value = serde_json::from_slice(&body).expect("upstream request JSON");
            captures.lock().expect("capture lock").push((headers, body.clone()));
            let mut response = json!({"id":"resp-owned", "status":"completed", "model":body["model"],
                "output":body["input"], "prompt_cache_key":body["prompt_cache_key"],
                "usage":{"input_tokens":10,"output_tokens":1,"total_tokens":11}});
            if let Some(metadata) = body.get("client_metadata") { response["client_metadata"] = metadata.clone(); }
            if compact { axum::Json(response).into_response() } else {
                ([(header::CONTENT_TYPE, "text/event-stream")], format!("event: response.completed\ndata: {}\n\n", json!({"type":"response.completed","response":response}))).into_response()
            }
        }
    )).with_state(captures.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock upstream");
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("mock upstream address")),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve mock upstream");
    });
    let paths = ["/v1/responses", "/v1/responses/compact", "/v1/guardian-classifier"];
    let mut outcomes = Vec::new();
    for account in ["identity-a", "identity-b"] {
        let mut route = codex_route_for_account(account, account);
        route.session_capacity = Default::default();
        let state = super::super::ProviderState::new(
            Arc::new(TestStore),
            Arc::new(StaticMultiCodexRouteStore {
                codex_routes: vec![route],
                kiro_route: static_kiro_route(),
            }),
        );
        for path in paths {
            let cache = if path.ends_with("classifier") {
                "guardian-v2:parent-thread"
            } else {
                "root-session"
            };
            let mut body = identity_wire_body(cache, "client-thread");
            // Compact transports turn metadata exclusively in the slim header.
            let mut turn: Value = serde_json::from_str(
                body["client_metadata"]["x-codex-turn-metadata"]
                    .as_str()
                    .expect("serialized client metadata"),
            )
            .expect("parse client metadata");
            turn.as_object_mut()
                .expect("turn metadata object")
                .remove("tool_namespaces_info");
            let turn_header = turn
                .to_string()
                .replace("项目", "\\u9879\\u76ee")
                .replace('🚀', "\\ud83d\\ude80");
            if path.ends_with("compact") {
                body.as_object_mut()
                    .expect("compact body object")
                    .remove("client_metadata");
                body.as_object_mut()
                    .expect("compact body object")
                    .remove("tool_choice");
            }
            let response = super::super::provider_entry(
                state.clone(),
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::AUTHORIZATION, "Bearer codex-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("session-id", "root-session")
                    .header("thread-id", "client-thread")
                    .header("x-codex-turn-metadata", turn_header)
                    .body(Body::from(body.to_string()))
                    .expect("build gateway request"),
            )
            .await;
            let status = response.status();
            let bytes = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("read gateway response");
            outcomes.push((path, status, bytes, cache));
        }
        let mut oversized = identity_wire_body("root-session", "client-thread");
        oversized["input"] = Value::Array((0..4096).map(|index| json!({
            "type":"message", "role":"user", "content":"hello",
            "internal_chat_message_metadata_passthrough":{"turn_id":format!("history-turn-{index}")}
        })).collect());
        let rejected = super::super::provider_entry(
            state,
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, "Bearer codex-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(oversized.to_string()))
                .expect("request"),
        )
        .await;
        assert_eq!(
            rejected.status(),
            StatusCode::BAD_REQUEST,
            "oversized identity sets never reach upstream"
        );
    }
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    server.abort();
    for (path, status, bytes, cache) in outcomes {
        assert_eq!(status, StatusCode::OK, "{path}: {}", String::from_utf8_lossy(&bytes));
        let response: Value = serde_json::from_slice(&bytes).expect("gateway response JSON");
        assert_eq!(response["prompt_cache_key"], cache, "{path}");
        let message = response["output"]
            .as_array()
            .expect("response output array")
            .iter()
            .find(|item| item["id"] == "msg_keep")
            .expect("replayed message in response");
        assert_eq!(message["internal_chat_message_metadata_passthrough"]["turn_id"], "client-turn");
    }
    let requests = captures.lock().expect("capture lock");
    assert_eq!(requests.len(), 6);
    for (index, (headers, body)) in requests.iter().enumerate() {
        assert_identity_on_wire(headers, body, "client-thread");
        if index % 3 == 2 {
            assert_ne!(body["prompt_cache_key"].as_str(), headers["session-id"].to_str().ok());
        } else {
            assert_eq!(body["prompt_cache_key"].as_str(), headers["session-id"].to_str().ok());
        }
        if index % 3 == 1 {
            assert!(body.get("client_metadata").is_none());
            assert!(body.get("store").is_none());
        }
    }
    assert_ne!(requests[0].0["session-id"], requests[3].0["session-id"]);
    assert_ne!(requests[0].1["input"][0]["id"], requests[3].1["input"][0]["id"]);
    assert_ne!(requests[2].1["prompt_cache_key"], requests[5].1["prompt_cache_key"]);
}

#[tokio::test]
async fn guardian_http_routes_preserve_instructions_and_parent_response_on_the_wire() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    type GuardianCaptures = Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>;
    let guardian_captures = GuardianCaptures::default();
    let app = Router::new()
        .route(
            "/v1/responses",
            post(
                |State(captured): State<GuardianCaptures>,
                 headers: HeaderMap,
                 request: Request<Body>| async move {
                    // Guardian now shares the `/responses` route, so its body
                    // arrives zstd-compressed like ordinary Responses traffic.
                    let body = super::read_codex_upstream_request_body(&headers, request).await;
                    let frame = serde_json::from_slice::<serde_json::Value>(&body)
                        .expect("guardian upstream json");
                    captured
                        .lock()
                        .expect("guardian capture")
                        .push((headers, frame));
                    axum::response::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from(
                            "event: response.completed\ndata: \
                             {\"type\":\"response.completed\",\"response\":{\"id\":\"\
                             resp-guardian\",\"status\":\"completed\",\"output\":[],\"usage\":{\"\
                             input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n",
                        ))
                        .expect("guardian upstream response")
                },
            ),
        )
        .with_state(guardian_captures.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("upstream");
    });
    let state = super::super::ProviderState::new(Arc::new(TestStore), static_codex_route_store());
    let mut statuses = Vec::new();
    // Legacy per-role paths plus the current contract: `/responses` with an
    // explicit `x-codex-guardian` role.
    let cases = [
        ("/v1/guardian", None, "reviewer"),
        ("/api/llm-gateway/guardian-classifier", None, "classifier"),
        ("/api/codex-gateway/v1/guardian", None, "reviewer"),
        ("/v1/responses", Some("reviewer"), "reviewer"),
        ("/v1/responses", Some("classifier"), "classifier"),
    ];
    for (path, role_header, _) in cases {
        let body = json!({"model":"gpt-6-astra", "instructions":"Guardian policy", "input":"classify", "tool_choice":"none", "service_tier":"priority", "client_metadata":{"parent_response_id":"resp-parent"}});
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(role) = role_header {
            request = request.header("x-codex-guardian", role);
        }
        let response = super::super::provider_entry(
            state.clone(),
            request.body(Body::from(body.to_string())).expect("request"),
        )
        .await;
        statuses.push(response.status());
    }
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    server.abort();
    assert_eq!(statuses, vec![StatusCode::OK; 5]);
    let requests = guardian_captures.lock().expect("guardian capture");
    assert_eq!(requests.len(), 5);
    for ((headers, body), (_, _, expected_role)) in requests.iter().zip(cases) {
        assert!(body.to_string().contains("Guardian policy"));
        assert_eq!(body["tool_choice"], "none");
        assert_eq!(body["client_metadata"]["parent_response_id"], "resp-parent");
        assert_eq!(headers["x-codex-guardian"], expected_role);
        // Codex strips the tier and routing hint for reviewer only.
        if expected_role == "reviewer" {
            assert!(body.get("service_tier").is_none());
            assert!(!headers.contains_key("x-codex-routing-hint"));
        } else {
            assert_eq!(body["service_tier"], "priority");
            assert_eq!(headers["x-codex-routing-hint"], "model=gpt-6-astra;tier=priority");
        }
    }
}

#[tokio::test]
async fn guardian_websocket_reselects_parent_account_and_keeps_child_cache_on_continuation() {
    for (exempt, fail_first, packing) in
        [(false, false, true), (true, false, true), (false, true, true), (false, false, false)]
    {
        assert_guardian_websocket_identity_and_rpm(exempt, fail_first, packing).await;
    }
}

async fn assert_guardian_websocket_identity_and_rpm(exempt: bool, fail_first: bool, packing: bool) {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    type CapturedFrames = Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>;
    let captured = CapturedFrames::default();
    let upstream = Router::new().route("/v1/responses", get(
        move |State(captured): State<CapturedFrames>, headers: HeaderMap, ws: axum::extract::ws::WebSocketUpgrade| async move {
            if fail_first && headers[header::AUTHORIZATION] == "Bearer upstream-token-a" { return (StatusCode::SERVICE_UNAVAILABLE, "temporary overload").into_response(); }
            ws.on_upgrade(move |mut socket| async move {
                while let Some(Ok(axum::extract::ws::Message::Text(text))) = socket.recv().await {
                    let frame: serde_json::Value = serde_json::from_str(&text).expect("frame");
                    assert_eq!(headers["x-codex-guardian"], "classifier");
                    captured.lock().expect("capture").push((headers.clone(), frame.clone()));
                    let done = json!({"type":"response.completed", "response":{"id":"resp-child", "status":"completed", "output":frame["input"], "prompt_cache_key":frame["prompt_cache_key"], "client_metadata":frame["client_metadata"], "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}});
                    if socket.send(axum::extract::ws::Message::Text(done.to_string().into())).await.is_err() { break; }
                }
            })
        }
    )).with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("upstream listener");
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("upstream address")),
    );
    let upstream_server = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("upstream");
    });
    let mut routes = vec![
        codex_route_for_account("codex-a", "upstream-token-a"),
        codex_route_for_account("codex-b", "upstream-token-b"),
    ];
    for route in &mut routes {
        route.session_capacity = Default::default();
        if !packing {
            route.session_capacity.max_root_sessions = 0;
        }
        if exempt {
            route.account_request_rpm_limit = 1;
        }
    }
    let store = Arc::new(RecordingControlStore::default());
    store
        .codex_account_rpm_exempt
        .store(exempt, Ordering::SeqCst);
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticMultiCodexRouteStore {
            codex_routes: routes,
            kiro_route: static_kiro_route(),
        }),
    );
    if exempt {
        state
            .rpm_limiter
            .try_reserve("codex:codex-b", 1, Instant::now())
            .expect("fill account window")
            .commit();
    }
    let config = CodexAffinityRuntimeConfig::default();
    let parent = build_codex_affinity_id(
        "key-usage",
        Some("parent-session"),
        Some(CodexResolvedSessionSource::HeaderSessionId),
    )
    .expect("parent affinity");
    state.codex_session_affinity.remember(
        &parent,
        if fail_first { "codex-a" } else { "codex-b" },
        &config,
    );
    state
        .codex_session_affinity
        .index_thread("key-usage", Some("parent-thread"), &parent, &config);
    let gateway = Router::new()
        .route(
            "/api/llm-gateway/guardian-classifier",
            get(
                |State(state): State<super::super::ProviderState>,
                 ws: axum::extract::ws::WebSocketUpgrade,
                 headers: HeaderMap,
                 uri: axum::http::Uri| async move {
                    super::super::codex_websocket_entry(state, ws, headers, uri).await
                },
            ),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("gateway listener");
    let address = listener.local_addr().expect("gateway address");
    let gateway_server = tokio::spawn(async move {
        axum::serve(listener, gateway).await.expect("gateway");
    });
    let mut request = format!("ws://{address}/api/llm-gateway/guardian-classifier")
        .into_client_request()
        .expect("handshake");
    request
        .headers_mut()
        .insert(header::AUTHORIZATION, "Bearer codex-secret".parse().expect("header"));
    request
        .headers_mut()
        .insert("x-codex-routing-hint", "model=gpt-6-astra;tier=priority".parse().expect("hint"));
    let fixture = identity_wire_body("guardian-v2:parent-thread", "child-thread");
    let mut turn: Value = serde_json::from_str(
        fixture["client_metadata"]["x-codex-turn-metadata"]
            .as_str()
            .expect("valid protocol regression fixture"),
    )
    .expect("valid protocol regression fixture");
    turn.as_object_mut()
        .expect("valid protocol regression fixture")
        .remove("tool_namespaces_info");
    let turn_header = turn
        .to_string()
        .replace("项目", "\\u9879\\u76ee")
        .replace('🚀', "\\ud83d\\ude80");
    request.headers_mut().insert(
        "session-id",
        "root-session"
            .parse()
            .expect("valid protocol regression fixture"),
    );
    request.headers_mut().insert(
        "thread-id",
        "child-thread"
            .parse()
            .expect("valid protocol regression fixture"),
    );
    request.headers_mut().insert(
        "x-codex-turn-metadata",
        turn_header
            .parse()
            .expect("valid protocol regression fixture"),
    );
    let (mut socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("connect gateway");
    let mut replies = Vec::new();
    for previous in [None, Some("resp-child")] {
        let mut frame = identity_wire_body("guardian-v2:parent-thread", "child-thread");
        frame["type"] = json!("response.create");
        if let Some(previous) = previous {
            frame["previous_response_id"] = json!(previous);
            frame
                .as_object_mut()
                .expect("continuation frame object")
                .remove("instructions");
        }
        socket
            .send(tungstenite::Message::Text(frame.to_string().into()))
            .await
            .expect("send frame");
        let reply = tokio::time::timeout(Duration::from_secs(10), socket.next())
            .await
            .expect("gateway reply timeout")
            .expect("gateway reply")
            .expect("valid frame");
        replies.push(
            serde_json::from_str::<serde_json::Value>(reply.to_text().expect("text frame"))
                .expect("reply JSON"),
        );
    }
    let mut foreign = identity_wire_body("guardian-v2:parent-thread", "child-thread");
    foreign["type"] = json!("response.create");
    foreign["previous_response_id"] = json!("resp-foreign-thread");
    socket
        .send(tungstenite::Message::Text(foreign.to_string().into()))
        .await
        .expect("foreign continuation");
    let rejection = tokio::time::timeout(Duration::from_secs(10), socket.next())
        .await
        .expect("rejection timeout")
        .expect("rejection")
        .expect("valid frame");
    assert!(rejection
        .to_text()
        .expect("JSON error")
        .contains("session_continuation_unbound"));
    let _ = socket.close(None).await;
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    gateway_server.abort();
    upstream_server.abort();
    assert!(
        replies
            .iter()
            .all(|reply| reply["type"] == "response.completed"),
        "{replies:?}"
    );
    for reply in &replies {
        assert_eq!(reply["response"]["prompt_cache_key"], "guardian-v2:parent-thread");
        assert_eq!(reply["response"]["client_metadata"]["turn_id"], "client-turn");
        let message = reply["response"]["output"]
            .as_array()
            .expect("WebSocket response output array")
            .iter()
            .find(|item| item["id"] == "msg_keep")
            .expect("replayed WebSocket message");
        assert_eq!(message["internal_chat_message_metadata_passthrough"]["turn_id"], "client-turn");
    }
    assert_eq!(
        state.codex_accounts_runtime(&["codex-b".into()])["accounts"][0]["rpm"]["observed"],
        if exempt { 1 } else { 2 }
    );
    wait_for_usage_event_count(store.as_ref(), 2).await;
    if fail_first {
        let events = store.usage_events.lock().expect("usage");
        let diagnostics: Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        assert!(diagnostics["codex_session_events"]
            .as_array()
            .expect("events")
            .iter()
            .any(|event| event["decision"] == "retry_account"
                && event["reason"] == "websocket_upstream_handshake"
                && event["status"] == 503));
    }
    let frames = captured.lock().expect("captured frames");
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].1["prompt_cache_key"], frames[1].1["prompt_cache_key"]);
    assert_eq!(frames[1].1["previous_response_id"], "resp-child");
    for (headers, frame) in frames.iter() {
        // Only the reviewer role suppresses routing hints; classifier traffic
        // keeps them, matching Codex.
        assert_eq!(headers["x-codex-routing-hint"], "model=gpt-6-astra;tier=priority");
        assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-token-b");
        assert_identity_on_wire(headers, frame, "child-thread");
        assert_ne!(frame["prompt_cache_key"], "guardian-v2:parent-thread");
        assert_ne!(frame["prompt_cache_key"].as_str(), headers["session-id"].to_str().ok());
        assert_eq!(frame["client_metadata"]["parent_response_id"], "resp-parent");
        if frame.get("previous_response_id").is_none() {
            assert!(frame.to_string().contains("Guardian policy"));
        }
    }
}

#[tokio::test]
async fn retryable_errors_switch_accounts_and_project_from_original_identity() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    type Captures = Arc<Mutex<Vec<(HeaderMap, Value)>>>;
    for status in [0, 408, 429, 500, 502, 503, 504] {
        let captures = Captures::default();
        let app = Router::new().route("/v1/responses", post(
            move |State(captures): State<Captures>, headers: HeaderMap, request: Request<Body>| async move {
                let bytes = read_codex_upstream_request_body(&headers, request).await;
                let body: Value = serde_json::from_slice(&bytes).expect("upstream body");
                let first = headers[header::AUTHORIZATION] == "Bearer retry-a";
                captures.lock().expect("capture").push((headers, body.clone()));
                if first {
                    if status == 408 {
                        return (StatusCode::REQUEST_TIMEOUT, axum::Json(json!({"error":{"message":"request deadline elapsed"}}))).into_response();
                    }
                    if status == 0 {
                        let chunks = futures_util::stream::iter([Ok(Bytes::from_static(b"{")), Err(std::io::Error::other("mock truncated error body"))]).then(|chunk| async move { if chunk.is_err() { tokio::time::sleep(Duration::from_millis(10)).await; } chunk });
                        return Response::builder().status(StatusCode::BAD_GATEWAY).header(header::CONTENT_LENGTH, "1000").body(Body::from_stream(chunks)).expect("truncated response");
                    }
                    return (StatusCode::from_u16(status).expect("status"), axum::Json(json!({"error":{"code":if status == 503 {"server_is_overloaded"} else if status == 429 {"rate_limit_exceeded"} else {"internal_server_error"},"message":"temporary upstream failure"}}))).into_response();
                }
                ([(header::CONTENT_TYPE, "text/event-stream")], format!("event: response.completed\ndata: {}\n\n", json!({"type":"response.completed","response":{"id":"resp-b","status":"completed","model":body["model"],"client_metadata":body["client_metadata"],"prompt_cache_key":body["prompt_cache_key"],"output":[],"usage":{"input_tokens":10,"output_tokens":1,"total_tokens":11}}}))).into_response()
            }
        )).with_state(captures.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        std::env::set_var(
            "CODEX_UPSTREAM_BASE_URL",
            format!("http://{}", listener.local_addr().expect("address")),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("server");
        });
        let store = Arc::new(RecordingControlStore::default());
        let mut routes = vec![
            codex_route_for_account("retry-a", "retry-a"),
            codex_route_for_account("retry-b", "retry-b"),
        ];
        // Isolation is independent of the operator's session-capacity toggle.
        if status == 500 {
            for route in &mut routes {
                route.session_capacity.max_root_sessions = 0;
            }
        }
        let state = super::super::ProviderState::new(
            store.clone(),
            Arc::new(StaticMultiCodexRouteStore {
                codex_routes: routes,
                kiro_route: static_kiro_route(),
            }),
        );
        let mut request_body = identity_wire_body("guardian-v2:parent-thread", "client-thread");
        request_body["client_metadata"]["x-codex-turn-state"] = json!("sticky-token-a");
        let make_request = || {
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, "Bearer codex-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-codex-turn-state", "sticky-token-a")
                .body(Body::from(request_body.to_string()))
                .expect("request")
        };
        let response = super::super::provider_entry(state.clone(), make_request()).await;
        let actual = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response");
        if status == 503 {
            let later = super::super::provider_entry(state.clone(), make_request()).await;
            assert_eq!(later.status(), StatusCode::OK);
            let _ = to_bytes(later.into_body(), usize::MAX)
                .await
                .expect("later response");
        }
        std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
        server.abort();
        assert_eq!(actual, StatusCode::OK, "status {status}: {}", String::from_utf8_lossy(&bytes));
        let response: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(response["prompt_cache_key"], "guardian-v2:parent-thread");
        assert_eq!(response["client_metadata"]["thread_id"], "client-thread");
        assert_eq!(response["client_metadata"]["turn_id"], "client-turn");
        {
            let requests = captures.lock().expect("captures");
            assert_eq!(
                requests.len(),
                if status == 503 { 3 } else { 2 },
                "status {status} must prefer another account"
            );
            for (index, (headers, body)) in requests.iter().enumerate() {
                assert_identity_on_wire(headers, body, "client-thread");
                assert_eq!(headers.get("x-codex-turn-state").is_some(), index == 0);
                assert_eq!(body["client_metadata"].get("x-codex-turn-state").is_some(), index == 0);
                let account = if index == 0 { "retry-a" } else { "retry-b" };
                assert_eq!(
                    body["client_metadata"]["turn_id"],
                    state
                        .codex_session_capacity
                        .identities
                        .scope()
                        .account_node(account, "key-usage", "client-turn")
                        .expect("mapped identity")
                );
            }
            assert_ne!(requests[0].0["session-id"], requests[1].0["session-id"]);
            assert_ne!(requests[0].1["prompt_cache_key"], requests[1].1["prompt_cache_key"]);
        }
        wait_for_usage_event_count(store.as_ref(), 1).await;
        let events = store.usage_events.lock().expect("usage");
        let diagnostics: Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("json");
        let timeline = diagnostics["codex_session_events"]
            .as_array()
            .expect("timeline");
        assert!(timeline
            .iter()
            .any(|event| event["decision"] == "retry_account"
                && event["account"] == "retry-a"
                && event["status"] == if status == 0 { 502 } else { status }));
        assert_eq!(diagnostics["codex_identity_projection"]["previous_account"], "retry-a");
        assert_eq!(diagnostics["codex_identity_projection"]["account"], "retry-b");
        assert_eq!(diagnostics["codex_identity_projection"]["account_changed"], true);
        assert_eq!(diagnostics["codex_identity_projection"]["turn_state_dropped"], true);
        assert!(
            events[0].error_class.is_none(),
            "successful failover must not retain a terminal error"
        );
    }
}

#[tokio::test]
async fn rpm_exempt_key_bypasses_full_window_without_counting_and_preserves_packing() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    let captured = Arc::new(CapturedCodexUpstream::default());
    let upstream = spawn_codex_test_upstream(captured.clone(), post(fake_codex_responses)).await;
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", upstream);
    let mut route = codex_route_for_account("exempt-account", "token");
    route.account_request_rpm_limit = 1;
    route.session_capacity.max_root_sessions = 1;
    route.session_capacity.subagent_fallback_enabled = false;
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticMultiCodexRouteStore {
            codex_routes: vec![route],
            kiro_route: static_kiro_route(),
        }),
    );
    for exempt in [false, true, true] {
        store
            .codex_account_rpm_exempt
            .store(exempt, Ordering::SeqCst);
        let response = super::super::provider_entry(
            state.clone(),
            codex_limit_test_request("gpt-5.5", "same-root"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let _ = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("drain");
    }
    let rejected = super::super::provider_entry(
        state.clone(),
        codex_limit_test_request("gpt-5.5", "different-root"),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::OK);
    let body = to_bytes(rejected.into_body(), usize::MAX)
        .await
        .expect("capacity rejection");
    assert!(String::from_utf8_lossy(&body).contains("hello back"));
    store
        .codex_account_rpm_exempt
        .store(false, Ordering::SeqCst);
    let rejected = super::super::provider_entry(
        state.clone(),
        codex_limit_test_request("gpt-5.5", "same-root"),
    )
    .await;
    assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);
    let _ = to_bytes(rejected.into_body(), usize::MAX)
        .await
        .expect("drain");
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    assert_eq!(captured.requests.lock().expect("capture").len(), 4);
    assert_eq!(
        state.codex_accounts_runtime(&["exempt-account".into()])["accounts"][0]["rpm"]["observed"],
        1
    );
    wait_for_usage_event_count(store.as_ref(), 5).await;
    let events = store.usage_events.lock().expect("usage");
    let exempt: Vec<_> = events
        .iter()
        .filter(|event| event.status_code == 200)
        .map(|event| {
            serde_json::from_str::<Value>(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("json")["codex_account_capacity"]["rpm_exempt"]
                .clone()
        })
        .collect();
    assert_eq!(exempt, vec![json!(false), json!(true), json!(true), json!(true)]);
}

#[test]
fn fallback_response_reasoning_round_trips_through_codex_replay_without_changing_bound_id() {
    use llm_access_managed_protocol::server::stream_relay::{encode_event, Attempt};
    use llm_access_support::sse::{SseDecoder, SseEvent};

    let native_id = "rs_0d1b4c32bc813fdf016aaf962bd25887d1b114425913b72988";
    let native = json!({"type":"reasoning","id":native_id,"summary":[],"encrypted_content":"ciphertext-bound-to-native-id"});
    let mut relay = Attempt::default();
    let frame = encode_event(SseEvent {
        event: Some("response.completed".into()),
        data: json!({"type":"response.completed","response":{"id":"resp_native","output":[
            native,
            {"type":"message","id":"msg_answer","role":"assistant","content":[{"type":"output_text","text":"answer"}]},
            {"type":"function_call","id":"fc_lookup","call_id":"call_lookup","name":"lookup","arguments":"{}"}
        ]}}).to_string(),
    });
    let (forwarded, failure) = relay.push(&frame);
    assert!(failure.is_none());
    let chunks = forwarded.into_iter().map(encode_event);
    let mut decoder = SseDecoder::new(1024 * 1024);
    let events: Vec<_> = chunks
        .flat_map(|chunk| decoder.push(&chunk).expect("SSE"))
        .collect();
    assert!(decoder.finish().is_ok());
    let value: Value =
        serde_json::from_str(&events.last().expect("completion").data).expect("JSON");
    let mut history = value["response"]["output"]
        .as_array()
        .expect("output")
        .clone();
    let call_id = history
        .iter()
        .find(|item| item["type"] == "function_call")
        .expect("tool")["call_id"]
        .clone();
    assert_eq!(call_id, "call_lookup");
    history.push(json!({"type":"function_call_output","call_id":call_id,"output":"result"}));
    let mut old_corrupted = native.clone();
    old_corrupted["id"] = json!(format!("{native_id}-fallback-1"));
    history.push(old_corrupted);
    history.push(json!({"role":"user","content":"continue"}));
    let prepared = llm_access_codex::request::prepare_gateway_request_from_bytes(
        "/v1/responses",
        "",
        axum::http::Method::POST,
        &HeaderMap::new(),
        json!({"model":"gpt-5.5","input":history})
            .to_string()
            .into(),
        1_000_000,
    )
    .expect("prepare continuation");
    let aligned = llm_access_codex::request::align_responses_store_with_upstream(
        &prepared,
        "https://chatgpt.com/backend-api/codex",
    )
    .expect("align continuation");
    let wire: Value = serde_json::from_slice(&aligned.request_body).expect("upstream JSON");
    let input = wire["input"].as_array().expect("input");
    let reasoning: Vec<_> = input
        .iter()
        .filter(|item| item["type"] == "reasoning")
        .collect();
    assert_eq!(reasoning, vec![&native], "only the intact encrypted item survives replay");
    for item_type in ["function_call", "function_call_output"] {
        assert_eq!(
            input
                .iter()
                .find(|item| item["type"] == item_type)
                .expect("tool pair")["call_id"],
            call_id
        );
    }
    assert!(input
        .iter()
        .any(|item| item["content"][0]["text"] == "answer"));
}

#[tokio::test]
async fn generic_client_uuid_and_prompt_cache_survive_restart_with_or_without_capacity() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    let captured = Arc::new(CapturedCodexUpstream::default());
    let upstream = spawn_codex_test_upstream(captured.clone(), post(fake_codex_responses)).await;
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", upstream);
    for max_roots in [0, 1] {
        let store = Arc::new(RecordingControlStore::default());
        let mut route = codex_route_for_account("cache-restart", "token");
        route.session_capacity.max_root_sessions = max_roots;
        let routes = Arc::new(StaticMultiCodexRouteStore {
            codex_routes: vec![route],
            kiro_route: static_kiro_route(),
        });
        let initial = super::super::ProviderState::new(store.clone(), routes.clone());
        for resumed in [false, true] {
            let state = if resumed {
                super::super::ProviderState::new(store.clone(), routes.clone())
            } else {
                initial.clone()
            };
            let mut messages = vec![json!({"role":"user","content":"stable first prompt"})];
            if resumed {
                messages.extend([
                    json!({"role":"assistant","content":"previous answer"}),
                    json!({"role":"user","content":"follow up"}),
                ]);
            }
            let response = super::super::provider_entry(
                state.clone(),
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header(header::AUTHORIZATION, "Bearer codex-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"model":"gpt-5.5", "messages":messages,"stream":false}).to_string(),
                    ))
                    .expect("request"),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("response body");
            state
                .session_persistence()
                .flush()
                .await
                .expect("save identity cache and bindings");
        }
    }
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    let requests = captured.requests.lock().expect("wire capture");
    assert_eq!(requests.len(), 4);
    for pair in requests.as_chunks::<2>().0 {
        assert_eq!(pair[0].session_id, pair[1].session_id);
        assert_eq!(pair[0].x_client_request_id, pair[1].x_client_request_id);
        assert_eq!(pair[0].body["prompt_cache_key"], pair[1].body["prompt_cache_key"]);
        assert_eq!(
            uuid::Uuid::parse_str(pair[0].session_id.as_deref().expect("session header"))
                .expect("UUID")
                .get_version_num(),
            7
        );
    }
}
