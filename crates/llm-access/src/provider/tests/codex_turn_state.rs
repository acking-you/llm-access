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
                ([(header::CONTENT_TYPE, "text/event-stream")], format!("data: {}\n\ndata: {}\n\n", json!({"type":"response.output_text.delta","delta":"OK"}), json!({"type":"response.completed","response":completed}))).into_response()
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
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::Passthrough;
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
        assert_eq!(diagnostic["codex_turn_state_collection"]["ticket"]["value"], tickets[index]);
        if index != 0 {
            assert_eq!(diagnostic["codex_turn_state"]["ticket"]["value"], tickets[0]);
        }
    }
    let status = state.codex_turn_state.status(&config);
    assert_eq!(status["sessions"][0]["ticket_count"], 5);
    assert_eq!(status["totals"]["business_accepted"], 5);
    assert_eq!(status["totals"]["probes"], 0);
    let metrics = &status["sessions"][0]["tickets"][0]["metrics"];
    assert_eq!(
        metrics["successes"], 4,
        "compact, stream, guardian and buffered success share the used ticket"
    );
    assert_eq!(metrics["failures"], 1, "HTTP 200 with response.failed is a failure");
    assert_eq!(
        metrics["first_output_samples"], 1,
        "buffered responses have no measured first token"
    );
    assert!(metrics["average_first_output_ms"].is_u64());
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn codex_turn_state_metrics_survive_stream_preflight_retry() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let mut bytes = vec![1_u8; 217];
    bytes[0] = 0x80;
    bytes[1..9].copy_from_slice(&(chrono::Utc::now().timestamp() as u64).to_be_bytes());
    let ticket = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let requests = Arc::new(AtomicUsize::new(0));
    let seen = requests.clone();
    let app = Router::new().fallback(move || {
        let index = seen.fetch_add(1, Ordering::SeqCst);
        let ticket = ticket.clone();
        async move {
            let value = if index == 1 {
                json!({"type":"response.failed","response":{"error":{"code":"server_is_overloaded","message":"overloaded"}}})
            } else {
                json!({"type":"response.completed","response":{"id":"resp-retry","object":"response","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}})
            };
            let mut response = ([(header::CONTENT_TYPE, "text/event-stream")], format!("data: {value}\n\n")).into_response();
            response.headers_mut().insert("x-codex-turn-state", ticket.parse().expect("state header"));
            response
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("upstream server");
    });
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", format!("http://{address}"));
    let store = Arc::new(RecordingControlStore::default());
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::Passthrough;
    config.codex_turn_state.collection_enabled = false;
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        static_codex_route_store(),
        Arc::new(StaticAdminConfigStore {
            config: config.clone(),
        }),
    );
    // Bootstrap a ticket, then fail before stream commitment and retry it.
    for index in 0..2 {
        let request = Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"model":"gpt-6-astra","input":"hello","stream":true}).to_string(),
            ))
            .expect("request fixture");
        let response = super::super::provider_entry(state.clone(), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("consume response");
        assert!(String::from_utf8_lossy(&body).contains("response.completed"));
        wait_for_usage_event_count(store.as_ref(), index + 1).await;
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    server.abort();
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    let status = state.codex_turn_state.status(&config);
    let metrics = &status["sessions"][0]["tickets"][0]["metrics"];
    assert_eq!(metrics["successes"], 1);
    assert_eq!(metrics["failures"], 1, "retry must not erase the failed attempt");
    assert_eq!(metrics["first_output_samples"], 0, "completion is not a first token");
}

#[tokio::test]
async fn codex_turn_state_websocket_replenishes_and_injects_compact_metadata() {
    websocket_turn_state_round_trip(false).await;
}

#[tokio::test]
async fn codex_turn_state_websocket_reconnects_for_bound_ticket_and_live_key_toggle() {
    websocket_turn_state_round_trip(true).await;
}

#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn websocket_turn_state_round_trip(bind_proxy: bool) {
    use axum::extract::ws::{Message, WebSocketUpgrade};
    use futures_util::SinkExt;
    use tungstenite::client::IntoClientRequest;
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let issued = chrono::Utc::now().timestamp() as u64;
    let tickets: Vec<_> = (0..4)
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
                let metadata = json!({"type":"response.metadata","headers":{"x-codex-turn-state":returned[index.min(3)]}});
                socket.send(Message::Text(metadata.to_string().into())).await.expect("metadata");
                socket.send(Message::Text(json!({"type":"response.output_text.delta","delta":"OK"}).to_string().into())).await.expect("first token");
                if index == 4 { continue; } // The client cancels before completion.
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
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::Passthrough;
    config.codex_turn_state.collection_enabled = false;
    config.codex_turn_state.bind_ticket_to_proxy = bind_proxy;
    let mut tunnels = Vec::new();
    if bind_proxy {
        for _ in 0..2 {
            tunnels.push(spawn_turn_state_connect_proxy(upstream_address).await);
        }
    }
    let mut route = codex_route_for_account("codex-a", "upstream-token");
    if bind_proxy {
        route.proxy = Some(tunnels[0].0.clone());
    }
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        Arc::new(StaticRouteStore {
            codex_route: route.clone(),
            kiro_route: static_kiro_route(),
        }),
        Arc::new(StaticAdminConfigStore {
            config: config.clone(),
        }),
    );
    if bind_proxy {
        // Seed a completed response collected on B into this account's pool.
        // The main route remains A; no ticket value appears in the WS handshake.
        let mut collected_route = route.clone();
        collected_route.proxy = Some(tunnels[1].0.clone());
        let key = store
            .authenticate_bearer_secret("codex-secret")
            .await
            .expect("valid test fixture")
            .expect("valid test fixture");
        let auth = super::super::CodexAuthSnapshot {
            access_token: "upstream-token".into(),
            account_id: None,
            installation_id: route.installation_id.clone(),
            is_fedramp_account: false,
        };
        let prepared =
            llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
                "/v1/responses",
                "",
                axum::http::Method::POST,
                &HeaderMap::new(),
                Bytes::from(json!({"model":"gpt-6-astra","input":"seed"}).to_string()),
                1 << 20,
                "0.155.1",
            )
            .expect("valid test fixture");
        let selected = state
            .codex_turn_state
            .select(&key, &collected_route, &auth, &prepared, &HeaderMap::new(), &config)
            .expect("valid test fixture");
        let mut headers = HeaderMap::new();
        headers.insert("x-codex-turn-state", tickets[0].parse().expect("valid test fixture"));
        let mut meta =
            super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        state
            .codex_turn_state
            .observe(&selected, &headers, 200, &mut meta);
        super::super::codex_turn_state::observe_completion(
            &meta,
            r#"{"type":"response.completed"}"#,
        );
        meta.codex_turn_state_feedback
            .as_ref()
            .expect("valid test fixture")
            .routing_diagnostics(StatusCode::OK, &meta);
    }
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
    for index in 0..4 {
        store
            .codex_turn_state_enabled
            .store(index != 2, Ordering::SeqCst);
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
        for _ in 0..3 {
            let response = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .expect("reply timeout")
                .expect("reply")
                .expect("frame");
            assert!(response.is_text());
        }
        wait_for_usage_event_count(store.as_ref(), index + 1).await;
    }
    socket
        .send(tungstenite::Message::Text(
            json!({"type":"response.create","model":"gpt-6-astra","input":[{"role":"user","content":"cancel me"}]})
                .to_string()
                .into(),
        ))
        .await
        .expect("cancel request");
    for event_type in ["response.metadata", "response.output_text.delta"] {
        let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("partial reply timeout")
            .expect("partial reply")
            .expect("partial frame");
        let value: serde_json::Value = serde_json::from_str(frame.to_text().expect("text frame"))
            .expect("partial response JSON");
        assert_eq!(value["type"], event_type, "unexpected partial response: {value}");
    }
    let _ = socket.close(None).await;
    wait_for_usage_event_count(store.as_ref(), 5).await;
    gateway_task.abort();
    upstream_task.abort();
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    let frames = captured.lock().expect("frames");
    assert_eq!(
        frames[0]
            .pointer("/client_metadata/x-codex-turn-state")
            .is_some(),
        bind_proxy
    );
    assert_eq!(frames[1]["client_metadata"]["x-codex-turn-state"], tickets[0]);
    assert!(
        frames[2]
            .pointer("/client_metadata/x-codex-turn-state")
            .is_none(),
        "live key toggle must stop injection on the existing connection"
    );
    assert_eq!(frames[3]["client_metadata"]["x-codex-turn-state"], tickets[0]);
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(
        events.len(),
        5,
        "metadata and partial output must preserve the pending usage record"
    );
    for (index, event) in events.iter().take(4).enumerate() {
        let diagnostics: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diagnostics["codex_turn_state"]["transport"], "websocket");
        assert_eq!(diagnostics["codex_turn_state"]["enabled"], index != 2);
        assert_eq!(
            diagnostics["codex_turn_state"]["injected"],
            index == 1 || index == 3 || (bind_proxy && index == 0)
        );
        assert_eq!(diagnostics["codex_turn_state"]["bind_ticket_to_proxy"], bind_proxy);
        if bind_proxy {
            assert_eq!(
                diagnostics["codex_turn_state"]["actual_proxy"]["endpoint"],
                tunnels[usize::from(index != 2)].0.proxy_url
            );
        } else {
            assert_eq!(diagnostics["codex_turn_state"]["actual_proxy"]["kind"], "direct");
        }
        assert_eq!(diagnostics["codex_turn_state"]["is_compact"], index == 1);
        assert_eq!(
            diagnostics["codex_turn_state_collection"]["accepted"],
            index != 2 && !(bind_proxy && index == 0)
        );
    }
    let snapshot = state.codex_turn_state.status(&config);
    assert_eq!(snapshot["sessions"][0]["ticket_count"], 3);
    let metrics = &snapshot["sessions"][0]["tickets"][0]["metrics"];
    let expected = if bind_proxy { 3 } else { 2 };
    assert_eq!(metrics["successes"], expected);
    assert_eq!(
        metrics["failures"], 0,
        "failed request with injection disabled must not affect a ticket"
    );
    assert_eq!(metrics["first_output_samples"], expected);
    if bind_proxy {
        assert_eq!(tunnels[0].1.load(Ordering::SeqCst), 1, "only the disabled-key turn uses A");
        assert_eq!(
            tunnels[1].1.load(Ordering::SeqCst),
            2,
            "injected turns connect and reconnect through B"
        );
    }
    for (_, _, task) in tunnels {
        task.abort();
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn codex_turn_state_proxy_binding_matches_actual_http_egress_and_usage() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let mut bytes = vec![7u8; 217];
    bytes[0] = 0x80;
    bytes[1..9].copy_from_slice(&(chrono::Utc::now().timestamp() as u64).to_be_bytes());
    let ticket = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mut proxies = Vec::new();
    let mut servers = Vec::new();
    for name in ["account", "collection"] {
        let captured = seen.clone();
        let returned = ticket.clone();
        let app = Router::new().fallback(move |uri: axum::http::Uri, headers: HeaderMap| {
            captured.lock().expect("valid test fixture").push((name, headers));
            let ticket = returned.clone();
            async move {
                let usage = json!({"input_tokens":10,"output_tokens":2,"total_tokens":12});
                let body = if uri.path().ends_with("/compact") {
                    json!({"object":"response.compaction","output":[],"usage":usage})
                } else {
                    json!({"id":"resp-proxy","object":"response","status":"completed","output":[],"usage":usage})
                };
                let mut response = Json(body).into_response();
                response.headers_mut().insert("x-codex-turn-state", ticket.parse().expect("valid test fixture"));
                response
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("valid test fixture");
        proxies.push(ProviderProxyConfig {
            proxy_url: format!("http://{}", listener.local_addr().expect("valid test fixture")),
            proxy_username: None,
            proxy_password: None,
        });
        servers.push(tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("valid test fixture");
        }));
    }
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    // There is no server at this address: only the explicitly selected proxy can
    // reply.
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", "http://127.0.0.1:9");
    let store = Arc::new(RecordingControlStore::default());
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let mut runtime = None;
    for (index, bound) in [false, false, true, false].into_iter().enumerate() {
        let mut route = codex_route_for_account("codex-a", "upstream-token");
        route.proxy = Some(proxies[usize::from(index == 0)].clone());
        let mut config = AdminRuntimeConfig::default();
        config.codex_turn_state.state_fallback =
            llm_access_core::store::TurnStateFallback::Passthrough;
        config.codex_turn_state.collection_enabled = false;
        config.codex_turn_state.bind_ticket_to_proxy = bound;
        let mut state = super::super::ProviderState::new_with_config_store(
            store.clone(),
            Arc::new(StaticRouteStore {
                codex_route: route,
                kiro_route: static_kiro_route(),
            }),
            Arc::new(StaticAdminConfigStore {
                config,
            }),
        );
        if let Some(shared) = &runtime {
            state.codex_turn_state = Arc::clone(shared);
        } else {
            runtime = Some(state.codex_turn_state.clone());
        }
        let path = if index == 2 { "/v1/responses/compact" } else { "/v1/responses" };
        let body = json!({"model":"gpt-6-astra", "input":"hello"});
        let response = super::super::provider_entry(
            state,
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::AUTHORIZATION, "Bearer codex-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("valid test fixture"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("valid test fixture");
        wait_for_usage_event_count(store.as_ref(), index + 1).await;
    }
    for server in servers {
        server.abort();
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    let requests = seen.lock().expect("valid test fixture");
    assert_eq!(requests.iter().map(|(proxy, _)| *proxy).collect::<Vec<_>>(), vec![
        "collection",
        "account",
        "collection",
        "account"
    ]);
    let events = store.usage_events.lock().expect("valid test fixture");
    for (index, event) in events.iter().enumerate() {
        let diagnostic: serde_json::Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("valid test fixture"),
        )
        .expect("valid test fixture");
        let proxy_index = usize::from(index == 0 || index == 2);
        assert_eq!(
            diagnostic["codex_turn_state"]["actual_proxy"]["endpoint"],
            proxies[proxy_index].proxy_url
        );
        assert_eq!(diagnostic["codex_turn_state"]["bind_ticket_to_proxy"], index == 2);
        assert_eq!(diagnostic["codex_turn_state"]["injected"], index != 0);
        if index != 0 {
            assert_eq!(
                requests[index]
                    .1
                    .get_all("x-codex-turn-state")
                    .iter()
                    .count(),
                1
            );
            assert_eq!(requests[index].1["x-codex-turn-state"], ticket);
            assert_eq!(
                diagnostic["codex_turn_state"]["collection_proxy"]["endpoint"],
                proxies[1].proxy_url
            );
        }
    }
}

async fn spawn_turn_state_connect_proxy(
    target: std::net::SocketAddr,
) -> (ProviderProxyConfig, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid test fixture");
    let proxy = ProviderProxyConfig {
        proxy_url: format!("http://{}", listener.local_addr().expect("valid test fixture")),
        proxy_username: None,
        proxy_password: None,
    };
    let count = Arc::new(AtomicUsize::new(0));
    let captured = count.clone();
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            captured.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut header = Vec::new();
                while !header.ends_with(b"\r\n\r\n") && header.len() < 8192 {
                    let Ok(byte) = socket.read_u8().await else {
                        return;
                    };
                    header.push(byte);
                }
                assert!(header.starts_with(b"CONNECT "));
                let mut upstream = tokio::net::TcpStream::connect(target)
                    .await
                    .expect("valid test fixture");
                socket
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await
                    .expect("valid test fixture");
                let _ = tokio::io::copy_bidirectional(&mut socket, &mut upstream).await;
            });
        }
    });
    (proxy, count, task)
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn codex_turn_state_312_replenishes_on_demand_pool_through_shared_scheduler() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let now = chrono::Utc::now().timestamp() as u64;
    let make_ticket = |seconds: u64, blocks: usize, salt: u8| {
        let mut bytes = vec![salt; 57 + 16 * blocks];
        bytes[0] = 0x80;
        bytes[1..9].copy_from_slice(&seconds.to_be_bytes());
        base64::engine::general_purpose::URL_SAFE.encode(bytes)
    };
    let oldest = make_ticket(now - 60, 10, 1);
    let standby = make_ticket(now - 30, 10, 2);
    let replacement = make_ticket(now, 10, 3);
    let rejected = make_ticket(now, 11, 4);
    let probes = Arc::new(AtomicUsize::new(0));
    let probe_count = probes.clone();
    let probe_times = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded_times = probe_times.clone();
    let returned = replacement.clone();
    let app = Router::new().fallback(move |headers: HeaderMap| {
        let injected = headers.contains_key("x-codex-turn-state");
        let ticket = if injected { rejected.clone() } else {
            probe_count.fetch_add(1, Ordering::SeqCst);
            recorded_times.lock().expect("probe times").push(std::time::Instant::now());
            returned.clone()
        };
        async move {
            let completed = json!({"id":"resp-refill","object":"response","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":1,"total_tokens":11}});
            let mut response = if injected { Json(completed).into_response() } else {
                ([(header::CONTENT_TYPE, "text/event-stream")], format!("data: {}\n\n", json!({"type":"response.completed","response":completed}))).into_response()
            };
            response.headers_mut().insert("x-codex-turn-state", ticket.parse().expect("ticket"));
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
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = true;
    config.codex_turn_state.refresh_mode = llm_access_core::store::TurnStateRefreshMode::OnDemand;
    config.codex_turn_state.check_interval_seconds = 3600;
    config.codex_turn_state.probe_cooldown_seconds = 3600;
    config.codex_turn_state.max_probes_per_round = 2;
    config.codex_turn_state.probe_interval_seconds = 1;
    config.codex_turn_state.probe_jitter_seconds = 0;
    let mut route = codex_route_for_account("codex-a", "upstream-token");
    route.account_request_min_start_interval_ms = Some(0);
    route.account_request_max_concurrency = Some(4);
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        Arc::new(StaticRouteStore {
            codex_route: route.clone(),
            kiro_route: static_kiro_route(),
        }),
        Arc::new(StaticAdminConfigStore {
            config: config.clone(),
        }),
    );
    let key = store
        .authenticate_bearer_secret("codex-secret")
        .await
        .expect("auth")
        .expect("key");
    let auth = super::super::CodexAuthSnapshot {
        access_token: "upstream-token".into(),
        account_id: None,
        installation_id: route.installation_id.clone(),
        is_fedramp_account: false,
    };
    let prepared =
        llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &HeaderMap::new(),
            Bytes::from(json!({"model":"gpt-6-astra","input":"seed"}).to_string()),
            1 << 20,
            "0.155.1",
        )
        .expect("prepared");
    for ticket in [&oldest, &standby] {
        let selected = state
            .codex_turn_state
            .select(&key, &route, &auth, &prepared, &HeaderMap::new(), &config)
            .expect("selection");
        let mut headers = HeaderMap::new();
        headers.insert("x-codex-turn-state", ticket.parse().expect("header"));
        let mut meta =
            super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        state
            .codex_turn_state
            .observe(&selected, &headers, 200, &mut meta);
        super::super::codex_turn_state::observe_completion(
            &meta,
            r#"{"type":"response.completed"}"#,
        );
        meta.codex_turn_state_feedback
            .as_ref()
            .expect("feedback")
            .routing_diagnostics(StatusCode::OK, &meta);
    }
    let collector = super::super::codex_turn_state::refresh_provider(
        &state,
        Arc::new(llm_access_core::store::EmptyAdminProxyStore),
    );
    crate::refresh_scheduler::spawn_refresh_scheduler(
        vec![collector],
        crate::refresh_scheduler::RefreshSchedulerConfig::from_env(),
    );
    // No ordinary collection is due: on-demand already has two healthy tickets.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(probes.load(Ordering::SeqCst), 0);
    let response = super::super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({"model":"gpt-6-astra","input":"hello"}).to_string()))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let status = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = state.codex_turn_state.status(&config);
            if status["totals"]["accepted"] == 1 {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("immediate successful refill despite one-hour periodic deadline");
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    assert_eq!(status["sessions"][0]["ticket_count"], 2);
    assert_eq!(status["sessions"][0]["active"]["ticket"]["value"], standby);
    assert_eq!(status["sessions"][0]["tickets"][1]["ticket"]["value"], replacement);
    assert_eq!(status["sessions"][0]["refill_requested"], false);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = state.codex_turn_state.status(&config);
            if status["sessions"][0]["sampling_round"].is_null()
                && status["sessions"][0]["collecting"] == false
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("single online sample finishes the round");
    // Wait beyond the configured inter-sample delay: the periodic budget of
    // two must not produce a second request for this online trigger.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    match previous {
        Some(v) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", v),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    server.abort();
    let times = probe_times.lock().expect("probe times");
    assert_eq!(times.len(), 1);
    drop(times);
    wait_for_usage_event_count(store.as_ref(), 2).await;
    let events = store.usage_events.lock().expect("usage");
    let mut attempts: Vec<_> = events
        .iter()
        .filter_map(|event| event.routing_diagnostics_json.as_deref())
        .filter_map(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .filter(|v| v["codex_turn_state_probe"]["selection"].is_object())
        .filter_map(|v| v["codex_turn_state_probe"]["selection"]["attempt"].as_u64())
        .collect();
    attempts.sort_unstable();
    assert_eq!(attempts, vec![1]);
    assert!(events.iter().any(|e| e
        .routing_diagnostics_json
        .as_deref()
        .is_some_and(|v| v.contains("suspected_invalid"))));
    assert!(events.iter().any(|e| e
        .routing_diagnostics_json
        .as_deref()
        .is_some_and(|v| v.contains("codex_turn_state_probe"))));
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn codex_turn_state_healthy_account_is_first_upstream_for_http_and_websocket() {
    use axum::extract::ws::{Message, WebSocketUpgrade};
    use futures_util::SinkExt;
    use tungstenite::client::IntoClientRequest;
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let http_seen = seen.clone();
    let ws_seen = seen.clone();
    let completed = json!({"type":"response.completed","response":{"id":"resp-healthy","object":"response","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}});
    let ws_completed = completed.clone();
    let upstream = Router::new().route(
        "/v1/responses",
        axum::routing::post(move |headers: HeaderMap| {
            http_seen.lock().expect("requests").push((
                headers[header::AUTHORIZATION]
                    .to_str()
                    .expect("auth")
                    .to_owned(),
                headers.get("x-codex-turn-state").is_some(),
            ));
            let response = completed["response"].clone();
            async move { Json(response) }
        })
        .get(move |ws: WebSocketUpgrade, headers: HeaderMap| {
            let seen = ws_seen.clone();
            let completed = ws_completed.clone();
            async move {
                ws.on_upgrade(move |mut socket| async move {
                    if let Some(Ok(Message::Text(text))) = socket.recv().await {
                        let frame: serde_json::Value = serde_json::from_str(&text).expect("frame");
                        seen.lock().expect("requests").push((
                            headers[header::AUTHORIZATION]
                                .to_str()
                                .expect("auth")
                                .to_owned(),
                            frame["client_metadata"]["x-codex-turn-state"].is_string(),
                        ));
                        socket
                            .send(Message::Text(completed.to_string().into()))
                            .await
                            .expect("completed");
                    }
                })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("upstream");
    let address = listener.local_addr().expect("address");
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("server");
    });
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", format!("http://{address}"));
    let store = Arc::new(RecordingControlStore::default());
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let mut config = AdminRuntimeConfig::default();
    config.codex_turn_state.collection_enabled = false;
    config.codex_turn_state.state_fallback = llm_access_core::store::TurnStateFallback::Passthrough;
    let mut routes = vec![
        codex_route_for_account("codex-a", "token-a"),
        codex_route_for_account("codex-b", "token-b"),
    ];
    for route in &mut routes {
        route.account_request_min_start_interval_ms = Some(0);
    }
    let state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        Arc::new(StaticMultiCodexRouteStore {
            codex_routes: routes.clone(),
            kiro_route: static_kiro_route(),
        }),
        Arc::new(StaticAdminConfigStore {
            config: config.clone(),
        }),
    );
    let key = store
        .authenticate_bearer_secret("codex-secret")
        .await
        .expect("auth")
        .expect("key");
    let prepared =
        llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &HeaderMap::new(),
            Bytes::from(json!({"model":"gpt-6-astra","input":"seed"}).to_string()),
            1 << 20,
            "0.155.1",
        )
        .expect("prepare");
    // A is the store's first choice, but only B has a healthy ticket.
    let route = &routes[1];
    let auth = super::super::CodexAuthSnapshot {
        access_token: "token-b".into(),
        account_id: None,
        installation_id: route.installation_id.clone(),
        is_fedramp_account: false,
    };
    let selected = state
        .codex_turn_state
        .select(&key, route, &auth, &prepared, &HeaderMap::new(), &config)
        .expect("select");
    let mut bytes = vec![1; 217];
    bytes[0] = 0x80;
    bytes[1..9].copy_from_slice(&(chrono::Utc::now().timestamp() as u64).to_be_bytes());
    let ticket = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let mut headers = HeaderMap::new();
    headers.insert("x-codex-turn-state", ticket.parse().expect("ticket"));
    let mut meta = super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    state
        .codex_turn_state
        .observe(&selected, &headers, 200, &mut meta);
    super::super::codex_turn_state::observe_completion(&meta, r#"{"type":"response.completed"}"#);
    meta.codex_turn_state_feedback
        .as_ref()
        .expect("feedback")
        .routing_diagnostics(StatusCode::OK, &meta);
    let response = super::super::provider_entry(
        state.clone(),
        Request::builder()
            .method("POST")
            .uri("/v1/responses")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({"model":"gpt-6-astra","input":"hello"}).to_string()))
            .expect("request"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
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
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("gateway");
    let address = listener.local_addr().expect("address");
    let gateway_task = tokio::spawn(async move {
        axum::serve(listener, gateway).await.expect("server");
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
    socket.send(tungstenite::Message::Text(json!({"type":"response.create","model":"gpt-6-astra","input":[{"role":"user","content":"hello"}]}).to_string().into())).await.expect("send");
    let frame = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("timeout")
        .expect("reply")
        .expect("frame");
    assert!(frame
        .to_text()
        .expect("text")
        .contains("response.completed"));
    let _ = socket.close(None).await;
    gateway_task.abort();
    upstream_task.abort();
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    assert_eq!(*seen.lock().expect("requests"), vec![
        ("Bearer token-b".into(), true),
        ("Bearer token-b".into(), true)
    ]);
}
