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
    // Independent oracle from Codex core's thread namespace + payload formula.
    let namespace = uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_OID,
        turn["thread_id"]
            .as_str()
            .expect("thread ID string")
            .as_bytes(),
    );
    assert_eq!(
        input[0]["id"],
        format!(
            "at_{}",
            uuid::Uuid::new_v5(
                &namespace,
                &serde_json::to_vec(&input[0]["tools"]).expect("serialize prefix tools")
            )
        )
    );
    let instructions = input[1]["content"][0]["text"]
        .as_str()
        .expect("prefix instruction text");
    assert_eq!(
        input[1]["id"],
        format!("msg_{}", uuid::Uuid::new_v5(&namespace, instructions.as_bytes()))
    );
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
    let captured = Arc::new(CapturedCodexUpstream::default());
    let app = Router::new()
        .route("/v1/guardian", post(fake_codex_responses))
        .route("/v1/guardian-classifier", post(fake_codex_responses))
        .with_state(captured.clone());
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
    for path in
        ["/v1/guardian", "/api/llm-gateway/guardian-classifier", "/api/codex-gateway/v1/guardian"]
    {
        let body = json!({"model":"gpt-6-astra", "instructions":"Guardian policy", "input":"classify", "tool_choice":"none", "service_tier":"priority", "client_metadata":{"parent_response_id":"resp-parent"}});
        let response = super::super::provider_entry(
            state.clone(),
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::AUTHORIZATION, "Bearer codex-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("request"),
        )
        .await;
        statuses.push(response.status());
    }
    std::env::remove_var("CODEX_UPSTREAM_BASE_URL");
    server.abort();
    assert_eq!(statuses, vec![StatusCode::OK; 3]);
    let requests = captured.requests.lock().expect("captured requests");
    assert_eq!(requests.len(), 3);
    for request in requests.iter() {
        assert!(request.body.to_string().contains("Guardian policy"));
        assert_eq!(request.body["tool_choice"], "none");
        assert_eq!(request.body["client_metadata"]["parent_response_id"], "resp-parent");
        assert!(request.body.get("service_tier").is_none());
    }
}

#[tokio::test]
async fn guardian_websocket_reselects_parent_account_and_keeps_child_cache_on_continuation() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream env lock");
    type CapturedFrames = Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>;
    let captured = CapturedFrames::default();
    let upstream = Router::new().route("/v1/guardian-classifier", get(
        |State(captured): State<CapturedFrames>, headers: HeaderMap, ws: axum::extract::ws::WebSocketUpgrade| async move {
            ws.on_upgrade(move |mut socket| async move {
                while let Some(Ok(axum::extract::ws::Message::Text(text))) = socket.recv().await {
                    let frame: serde_json::Value = serde_json::from_str(&text).expect("frame");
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
    }
    let state = super::super::ProviderState::new(
        Arc::new(TestStore),
        Arc::new(StaticMultiCodexRouteStore {
            codex_routes: routes,
            kiro_route: static_kiro_route(),
        }),
    );
    let config = CodexAffinityRuntimeConfig::default();
    let parent = build_codex_affinity_id(
        "key-2",
        Some("parent-session"),
        Some(CodexResolvedSessionSource::HeaderSessionId),
    )
    .expect("parent affinity");
    state
        .codex_session_affinity
        .remember(&parent, "codex-b", &config);
    state
        .codex_session_affinity
        .index_thread("key-2", Some("parent-thread"), &parent, &config);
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
        .with_state(state);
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
    let frames = captured.lock().expect("captured frames");
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].1["prompt_cache_key"], frames[1].1["prompt_cache_key"]);
    assert_eq!(frames[1].1["previous_response_id"], "resp-child");
    for (headers, frame) in frames.iter() {
        assert!(
            !headers.contains_key("x-codex-routing-hint"),
            "Guardian must omit ordinary inference routing hints"
        );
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
