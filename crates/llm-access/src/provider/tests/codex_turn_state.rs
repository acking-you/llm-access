use super::*;

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn codex_turn_state_business_http_round_trip_includes_compact_and_guardian() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let issued = chrono::Utc::now().timestamp() as u64;
    let tickets: Vec<_> = (0..6)
        .map(|index| {
            let mut bytes = vec![index as u8 + 1; 217];
            bytes[0] = 0x80;
            bytes[1..9].copy_from_slice(&(issued + index).to_be_bytes());
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
        })
        .collect();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let returned = tickets.clone();
    let app = Router::new().fallback(move |headers: HeaderMap| {
        let mut captured = captured.lock().expect("requests");
        let index = captured.len();
        captured.push(headers);
        let ticket = returned[index].clone();
        async move {
            let completed = json!({"id":format!("resp-{index}"),"object":"response","status":"completed","model":"gpt-6-astra",
                "output":[{"id":"msg-1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"OK","annotations":[]}]}],
                "usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}});
            let mut response = if index == 1 {
                Json(json!({"object":"response.compaction", "output":[{"type":"compaction","encrypted_content":"opaque-fixture"}], "usage":completed["usage"]})).into_response()
            } else if index == 2 {
                ([(header::CONTENT_TYPE, "text/event-stream")], format!("data: {}\n\n", json!({"type":"response.completed","response":completed}))).into_response()
            } else if index == 4 {
                ([(header::CONTENT_TYPE, "text/event-stream")], "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"invalid_value\",\"message\":\"invalid test argument\"}}}\n\n").into_response()
            } else { Json(completed).into_response() };
            response.headers_mut().insert("x-codex-turn-state", ticket.parse().expect("state header"));
            response
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("server");
    });
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", format!("http://{address}"));
    let store = Arc::new(RecordingControlStore::default());
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = false;
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        static_codex_route_store(),
        Arc::new(StaticAdminConfigStore {
            config: config.clone(),
        }),
    );
    for index in 0..6 {
        let path = if index == 1 { "/v1/responses/compact" } else { "/v1/responses" };
        let mut body =
            json!({"model":"gpt-6-astra","input":"hello","stream":index == 2 || index == 4});
        if index == 1 {
            body.as_object_mut()
                .expect("request object")
                .remove("stream");
        }
        if index == 2 {
            body["input"] = json!([{"type":"compaction_trigger"}]);
        }
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json");
        if index == 3 {
            request = request.header("x-codex-guardian", "reviewer");
        }
        let response = super::super::provider_entry(
            state.clone(),
            request.body(Body::from(body.to_string())).expect("request"),
        )
        .await;
        let response_status = response.status();
        let response_body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("consume response");
        assert_eq!(
            seen.lock().expect("requests").len(),
            index + 1,
            "case {index}: {response_status}, {}",
            String::from_utf8_lossy(&response_body)
        );
        wait_for_usage_event_count(store.as_ref(), index + 1).await;
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    server.abort();
    let headers = seen.lock().expect("upstream headers");
    assert_eq!(headers.len(), 6);
    assert!(!headers[0].contains_key("x-codex-turn-state"));
    for headers in &headers[1..] {
        assert_eq!(headers["x-codex-turn-state"], tickets[0]);
    }
    let events = store.usage_events.lock().expect("usage events");
    assert_eq!(events.len(), 6);
    for (index, event) in events.iter().enumerate() {
        let diagnostic: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostic"),
        )
        .expect("JSON");
        assert_eq!(diagnostic["codex_turn_state"]["injected"], index != 0);
        assert_eq!(diagnostic["codex_turn_state"]["is_compact"], index == 1 || index == 2);
        assert_eq!(diagnostic["codex_turn_state_collection"]["accepted"], index != 4);
        for ticket in &tickets {
            assert!(!diagnostic.to_string().contains(ticket));
        }
    }
    let status = state.codex_turn_state.status(&config);
    assert_eq!(status["sessions"][0]["ticket_count"], 5);
    assert_eq!(status["totals"]["business_accepted"], 5);
    assert_eq!(status["totals"]["probes"], 0);
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn codex_turn_state_websocket_replenishes_and_injects_compact_metadata() {
    use axum::extract::ws::{Message, WebSocketUpgrade};
    use futures_util::SinkExt;
    use tungstenite::client::IntoClientRequest;
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let issued = chrono::Utc::now().timestamp() as u64;
    let tickets: Vec<_> = (0..3)
        .map(|i| {
            let mut bytes = vec![i as u8 + 1; 217];
            bytes[0] = 0x80;
            bytes[1..9].copy_from_slice(&(issued + i).to_be_bytes());
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
        })
        .collect();
    let captured = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let capture = captured.clone();
    let returned = tickets.clone();
    let upstream = Router::new().route("/v1/responses", get(move |ws: WebSocketUpgrade, headers: HeaderMap| {
        let capture = capture.clone(); let returned = returned.clone();
        async move { ws.on_upgrade(move |mut socket| async move {
            assert!(!headers.contains_key("x-codex-turn-state"), "state belongs to each frame");
            while let Some(Ok(Message::Text(text))) = socket.recv().await {
                let index = { let mut seen = capture.lock().expect("frames"); let index=seen.len(); seen.push(serde_json::from_str(&text).expect("frame JSON")); index };
                let metadata = json!({"type":"response.metadata","headers":{"x-codex-turn-state":returned[index]}});
                socket.send(Message::Text(metadata.to_string().into())).await.expect("metadata");
                let terminal = if index == 2 {
                    json!({"type":"response.failed","response":{"error":{"code":"invalid_value","message":"failed fixture"}}})
                } else { json!({"type":"response.completed","response":{"id":format!("resp-ws-{index}"),"status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}}) };
                if socket.send(Message::Text(terminal.to_string().into())).await.is_err() { break; }
            }
        }) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let upstream_address = listener.local_addr().expect("address");
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("upstream");
    });
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", format!("http://{upstream_address}"));
    let store = Arc::new(RecordingControlStore::default());
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = false;
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        static_codex_route_store(),
        Arc::new(StaticAdminConfigStore {
            config: config.clone(),
        }),
    );
    let gateway = Router::new()
        .route(
            "/v1/responses",
            get(
                |State(state): State<super::super::ProviderState>,
                 ws: WebSocketUpgrade,
                 headers: HeaderMap,
                 uri: axum::http::Uri| async move {
                    super::super::codex_websocket::codex_websocket_entry(state, ws, headers, uri)
                        .await
                },
            ),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("gateway listener");
    let address = listener.local_addr().expect("gateway address");
    let gateway_task = tokio::spawn(async move {
        axum::serve(listener, gateway).await.expect("gateway");
    });
    let mut request = format!("ws://{address}/v1/responses")
        .into_client_request()
        .expect("request");
    request
        .headers_mut()
        .insert("authorization", "Bearer codex-secret".parse().expect("auth"));
    let (mut socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("connect");
    for index in 0..3 {
        let input = if index == 1 {
            json!([{"type":"compaction_trigger"}])
        } else {
            json!([{"role":"user","content":"hello"}])
        };
        let frame = json!({"type":"response.create","model":"gpt-6-astra","input":input});
        socket
            .send(tungstenite::Message::Text(frame.to_string().into()))
            .await
            .expect("send frame");
        for _ in 0..2 {
            let response = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .expect("reply timeout")
                .expect("reply")
                .expect("frame");
            assert!(response.is_text());
        }
        wait_for_usage_event_count(store.as_ref(), index + 1).await;
    }
    let _ = socket.close(None).await;
    gateway_task.abort();
    upstream_task.abort();
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    let frames = captured.lock().expect("frames");
    assert!(frames[0]
        .pointer("/client_metadata/x-codex-turn-state")
        .is_none());
    assert_eq!(frames[1]["client_metadata"]["x-codex-turn-state"], tickets[0]);
    assert_eq!(frames[2]["client_metadata"]["x-codex-turn-state"], tickets[0]);
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 3, "metadata events must preserve the pending usage record");
    for (index, event) in events.iter().enumerate() {
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diagnostics["codex_turn_state"]["transport"], "websocket");
        assert_eq!(diagnostics["codex_turn_state"]["is_compact"], index == 1);
        assert_eq!(diagnostics["codex_turn_state_collection"]["accepted"], index != 2);
    }
    assert_eq!(state.codex_turn_state.status(&config)["sessions"][0]["ticket_count"], 2);
}
