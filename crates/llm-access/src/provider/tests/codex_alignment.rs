use futures_util::SinkExt;
use tungstenite::client::IntoClientRequest;

use super::*;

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
    type CapturedFrames = Arc<Mutex<Vec<(String, serde_json::Value, bool)>>>;
    let captured = CapturedFrames::default();
    let upstream = Router::new().route("/v1/guardian-classifier", get(
        |State(captured): State<CapturedFrames>, headers: HeaderMap, ws: axum::extract::ws::WebSocketUpgrade| async move {
            let routing_hint = headers.contains_key("x-codex-routing-hint");
                let auth = headers[header::AUTHORIZATION].to_str().expect("authorization").to_string();
            ws.on_upgrade(move |mut socket| async move {
                while let Some(Ok(axum::extract::ws::Message::Text(text))) = socket.recv().await {
                    let frame: serde_json::Value = serde_json::from_str(&text).expect("frame");
                    captured.lock().expect("capture").push((auth.clone(), frame, routing_hint));
                    let done = json!({"type":"response.completed", "response":{"id":"resp-child", "status":"completed", "output":[], "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}});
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
    let state = super::super::ProviderState::new(
        Arc::new(TestStore),
        Arc::new(StaticMultiCodexRouteStore {
            codex_routes: vec![
                codex_route_for_account("codex-a", "upstream-token-a"),
                codex_route_for_account("codex-b", "upstream-token-b"),
            ],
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
        let mut frame = json!({"type":"response.create", "model":"gpt-6-astra", "instructions":"Guardian policy", "input":[{"role":"user","content":"classify"}], "prompt_cache_key":"child-cache", "tool_choice":"none", "client_metadata":{"parent_response_id":"resp-parent", "x-codex-turn-metadata":json!({"session_id":"root-session", "thread_id":"child-thread", "parent_thread_id":"parent-thread"}).to_string()}});
        if let Some(previous) = previous {
            frame["previous_response_id"] = json!(previous);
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
    let frames = captured.lock().expect("captured frames");
    assert_eq!(frames.len(), 2);
    for (auth, frame, routing_hint) in frames.iter() {
        assert!(!routing_hint, "Guardian must omit ordinary inference routing hints");
        assert_eq!(auth, "Bearer upstream-token-b");
        assert_eq!(frame["prompt_cache_key"], "child-cache");
        assert_eq!(frame["client_metadata"]["parent_response_id"], "resp-parent");
        assert!(frame.to_string().contains("Guardian policy"));
    }
}
