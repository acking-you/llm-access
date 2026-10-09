use llm_access_core::store::CodexFileOwner;

use super::*;

#[derive(Default)]
struct FileRoutes {
    routes: Mutex<Vec<ProviderCodexRoute>>,
    owners: Mutex<HashMap<(String, String), CodexFileOwner>>,
}

#[async_trait]
impl ProviderRouteStore for FileRoutes {
    async fn resolve_codex_route(
        &self,
        key: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        Ok(self
            .resolve_codex_route_candidates(key)
            .await?
            .into_iter()
            .next())
    }
    async fn resolve_codex_route_candidates(
        &self,
        _: &AuthenticatedKey,
    ) -> anyhow::Result<Vec<ProviderCodexRoute>> {
        Ok(self.routes.lock().expect("routes").clone())
    }
    async fn resolve_codex_account_route(
        &self,
        account: &str,
    ) -> anyhow::Result<Option<ProviderCodexRoute>> {
        Ok(self
            .routes
            .lock()
            .expect("routes")
            .iter()
            .find(|route| route.account_name == account)
            .cloned())
    }
    async fn resolve_kiro_route(
        &self,
        _: &AuthenticatedKey,
    ) -> anyhow::Result<Option<ProviderKiroRoute>> {
        Ok(None)
    }
    async fn save_kiro_auth_update(&self, _: ProviderKiroAuthUpdate) -> anyhow::Result<()> {
        Ok(())
    }
    async fn save_codex_auth_update(
        &self,
        _: llm_access_core::store::ProviderCodexAuthUpdate,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn save_codex_file_owner(
        &self,
        key: &str,
        file: &str,
        owner: &CodexFileOwner,
    ) -> anyhow::Result<()> {
        self.owners
            .lock()
            .expect("owners")
            .insert((key.into(), file.into()), owner.clone());
        Ok(())
    }
    async fn get_codex_file_owner(
        &self,
        key: &str,
        file: &str,
    ) -> anyhow::Result<Option<CodexFileOwner>> {
        Ok(self
            .owners
            .lock()
            .expect("owners")
            .get(&(key.into(), file.into()))
            .cloned())
    }
}

fn request(path: &str, body: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header(header::AUTHORIZATION, "Bearer codex-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("request")
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize upstream environment")]
async fn upload_finalize_responses_and_image_edits_keep_the_original_account() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK.lock().expect("environment");
    let calls = Arc::new(Mutex::new(Vec::<(String, String, serde_json::Value)>::new()));
    let seen = calls.clone();
    let upstream = Router::new().fallback(move |request: Request<Body>| {
        let seen = seen.clone();
        async move {
            let uri = request.uri().clone();
            let headers = request.headers().clone();
            let body: serde_json::Value = serde_json::from_slice(&read_codex_upstream_request_body(&headers, request).await).expect("upstream JSON");
            seen.lock().expect("calls").push((uri.path().into(), headers[header::AUTHORIZATION].to_str().expect("token").into(), body));
            Json(match uri.path() {
                "/v1/files" => json!({"file_id":"file-owned","upload_url":"https://upload.example.invalid/reservation"}),
                "/v1/files/file-owned/uploaded" => json!({"status":"success"}),
                "/v1/images/edits" => json!({"created":1,"data":[{"b64_json":"aGk="}],"usage":{"total_tokens":3}}),
                _ => json!({"id":"resp_file","object":"response","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":1}}),
            })
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listen");
    let upstream_base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", &upstream_base);
    let mut account_a = codex_route_for_account("account-a", "token-a");
    account_a.auth_json = json!({"access_token":"token-a","account_id":"workspace-a"}).to_string();
    let mut account_b = account_a.clone();
    account_b.account_name = "account-b".into();
    account_b.rpm_identity = "account-b".into();
    account_b.auth_json = json!({"access_token":"token-b","account_id":"workspace-b"}).to_string();
    let routes = Arc::new(FileRoutes::default());
    *routes.routes.lock().expect("routes") = vec![account_a.clone()];
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(store.clone(), routes.clone());
    let response = super::super::provider_entry(
        state.clone(),
        request("/v1/files", json!({"file_name":"image.png","file_size":2,"use_case":"codex"})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 4096)
        .await
        .expect("reservation");
    assert_eq!(routes.owners.lock().expect("owners").len(), 1);
    *routes.routes.lock().expect("routes") = vec![account_b, account_a.clone()];
    let response = super::super::provider_entry(
        state.clone(),
        request("/v1/files/file-owned/uploaded", json!({})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = to_bytes(response.into_body(), 4096)
        .await
        .expect("finalize");
    let input = json!({"model":"gpt-6.1-sol","input":[{"role":"user","content":[{"type":"input_image","file_id":"file-owned"},{"type":"input_text","text":"describe"}]}],"stream":false});
    let response =
        super::super::provider_entry(state.clone(), request("/v1/responses", input.clone())).await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 4096)
        .await
        .expect("response");
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let log_dir = tempfile::tempdir().expect("logs");
    let image = llm_access_codex_image::gateway::CodexImageGateway::new(
        llm_access_codex_image::gateway::CodexImageGatewayConfig {
            mode: llm_access_codex_image::dispatch::ImageGatewayMode::StandaloneBinary,
            control_store: store,
            route_store: routes.clone(),
            admin_config_store: Arc::new(StaticAdminConfigStore {
                config: AdminRuntimeConfig::default(),
            }),
            rpm_limiter: Arc::default(),
            image_log: llm_access_codex_image::logging::ImageLogWriter::new(
                llm_access_codex_image::logging::ImageLogConfig {
                    log_dir: log_dir.path().into(),
                    max_file_bytes: 1_000_000,
                    max_file_age_ms: 60_000,
                    max_files: 1,
                },
            )
            .expect("log writer"),
            upstream_base,
            codex_client_version: "0.159.1".into(),
        },
    )
    .expect("image gateway");
    let response = image
        .handle_request(request(
            "/v1/images/edits",
            json!({"prompt":"edit","images":[{"file_id":"file-owned"}]}),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let captured = calls.lock().expect("calls").clone();
    assert_eq!(captured.len(), 4);
    assert!(captured.iter().all(|call| call.1 == "Bearer token-a"));
    assert_eq!(captured[3].2["images"][0]["file_id"], "file-owned");
    let response = image
        .handle_request(request(
            "/v1/images/edits",
            json!({"prompt":"edit","images":[{"file_id":"unknown"}]}),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    routes.routes.lock().expect("routes")[1].auth_json =
        json!({"access_token":"replacement","account_id":"other-workspace"}).to_string();
    let response = super::super::provider_entry(state, request("/v1/responses", input)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(calls.lock().expect("calls").len(), 4);
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    server.abort();
}

#[tokio::test]
async fn retry_after_waits_only_the_remaining_deadline_and_flex_never_retries() {
    for (code, retry_after, expected_attempts) in [
        ("server_is_overloaded", "0", 2),
        ("server_is_overloaded", "1", 2),
        ("server_is_overloaded", "Wed, 21 Oct 2015 07:28:00 GMT", 2),
        ("flex_unavailable", "60", 1),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let app = Router::new().route("/responses", post(move || {
            let attempt = seen.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt > 0 { return Json(json!({"ok":true})).into_response(); }
                let stream = async_stream::stream! {
                    tokio::time::sleep(Duration::from_millis(1100)).await;
                    yield Ok::<_, std::io::Error>(Bytes::from(json!({"error":{"code":code,"message":code}}).to_string()));
                };
                Response::builder().status(503).header(header::RETRY_AFTER,retry_after).body(Body::from_stream(stream)).expect("response")
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listen");
        let url = format!("http://{}/responses", listener.local_addr().expect("address"));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        let client = reqwest::Client::new();
        let rpm = super::super::RpmLimiter::default();
        let mut meta =
            super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
        let start = Instant::now();
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            super::super::codex_dispatch::send_codex_request_with_http_retries(
                &client,
                client.post(&url),
                || client.post(&url),
                None,
                super::super::codex_dispatch::CodexHttpRetryContext {
                    meta: &mut meta,
                    rpm_limiter: &rpm,
                    rpm_scope: "test",
                    rpm_limit: 100,
                    rpm_exempt: true,
                    allow_same_account_retry: true,
                },
            ),
        )
        .await
        .expect("bounded retry deadline")
        .expect("response");
        assert!(start.elapsed() < Duration::from_millis(2000));
        assert_eq!(calls.load(Ordering::SeqCst), expected_attempts);
        if code == "flex_unavailable" {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(response
                .text()
                .await
                .expect("body")
                .contains("flex_unavailable"));
        } else {
            assert_eq!(response.status(), StatusCode::OK);
        }
        server.abort();
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize upstream environment")]
async fn websocket_interrupt_preserves_usage_and_allows_continuation_without_extra_rpm() {
    use axum::extract::ws::{Message, WebSocketUpgrade};
    use futures_util::SinkExt;
    use tungstenite::client::IntoClientRequest;
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK.lock().expect("environment");
    let calls = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
    let seen = calls.clone();
    let upstream = Router::new().route("/v1/responses", get(move |ws: WebSocketUpgrade, headers: HeaderMap| {
        let seen = seen.clone();
        async move {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer token");
            ws.on_upgrade(move |mut socket| async move {
            let mut creates = 0;
            while let Some(Ok(Message::Text(text))) = socket.recv().await {
                let value: serde_json::Value = serde_json::from_str(&text).expect("upstream frame");
                seen.lock().expect("calls").push(value.clone());
                let event = if value["type"] == "response.interrupt" {
                    json!({"type":"response.incomplete","response":{"id":"resp-first","status":"incomplete","incomplete_details":{"reason":"interrupted"},"output":[],"usage":{"input_tokens":11,"output_tokens":3,"total_tokens":14}}})
                } else {
                    creates += 1;
                    if creates == 1 { json!({"type":"response.created","response":{"id":"resp-first","status":"in_progress"}}) }
                    else { json!({"type":"response.completed","response":{"id":"resp-next","status":"completed","output":[],"usage":{"input_tokens":12,"output_tokens":4,"total_tokens":16}}}) }
                };
                if socket.send(Message::Text(event.to_string().into())).await.is_err() { break; }
            }
        }) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listen");
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let upstream_task =
        tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    let store = Arc::new(RecordingControlStore::default());
    let mut owner = codex_route_for_account("interrupt-account", "token");
    owner.auth_json = json!({"access_token":"token","account_id":"workspace-a"}).to_string();
    let mut other = codex_route_for_account("other-account", "other-token");
    other.auth_json = json!({"access_token":"other-token","account_id":"workspace-b"}).to_string();
    let routes = Arc::new(FileRoutes::default());
    let key = store
        .authenticate_bearer_secret("codex-secret")
        .await
        .expect("auth")
        .expect("key");
    routes
        .save_codex_file_owner(&key.key_id, "file-socket", &CodexFileOwner::from_route(&owner))
        .await
        .expect("owner");
    routes
        .save_codex_file_owner(&key.key_id, "file-other", &CodexFileOwner::from_route(&other))
        .await
        .expect("other owner");
    *routes.routes.lock().expect("routes") = vec![other, owner];
    let state = super::super::ProviderState::new(store.clone(), routes);
    let affinity = super::super::build_codex_affinity_id(
        &key.key_id,
        Some("interrupt-session"),
        Some(llm_access_codex::types::CodexResolvedSessionSource::HeaderSessionId),
    )
    .expect("valid protocol regression fixture");
    state.codex_session_affinity.remember(
        &affinity,
        "interrupt-account",
        &super::super::CodexAffinityRuntimeConfig::default(),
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
        .expect("listen");
    let url = format!("ws://{}/v1/responses", listener.local_addr().expect("address"));
    let gateway_task =
        tokio::spawn(async move { axum::serve(listener, gateway).await.expect("serve") });
    let mut handshake = url.into_client_request().expect("handshake");
    handshake
        .headers_mut()
        .insert(header::AUTHORIZATION, "Bearer codex-secret".parse().expect("header"));
    handshake.headers_mut().insert(
        "session-id",
        "interrupt-session"
            .parse()
            .expect("valid protocol regression fixture"),
    );
    handshake.headers_mut().insert(
        "thread-id",
        "interrupt-session"
            .parse()
            .expect("valid protocol regression fixture"),
    );
    let (mut socket, _) = tokio_tungstenite::connect_async(handshake)
        .await
        .expect("connect");
    let create = json!({"type":"response.create","model":"gpt-6.1-sol","reasoning":{"effort":16384},"input":[{"role":"user","content":[{"type":"input_image","file_id":"file-socket"},{"type":"input_text","text":"hello"}]}]});
    socket
        .send(tungstenite::Message::Text(create.to_string().into()))
        .await
        .expect("create");
    let created = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("created deadline")
        .expect("created frame")
        .expect("created");
    assert!(created
        .to_text()
        .expect("text")
        .contains("response.created"));
    let interrupt = json!({"type":"response.interrupt","response_id":"resp-first","mode":"discard_partial_items"});
    let mut wrong = interrupt.clone();
    wrong["response_id"] = json!("not-owned");
    socket
        .send(tungstenite::Message::Text(wrong.to_string().into()))
        .await
        .expect("invalid interrupt");
    let rejected = socket.next().await.expect("reject frame").expect("reject");
    assert!(rejected
        .to_text()
        .expect("text")
        .contains("invalid_websocket_request"));
    socket
        .send(tungstenite::Message::Text(interrupt.to_string().into()))
        .await
        .expect("interrupt");
    let ended = socket
        .next()
        .await
        .expect("terminal frame")
        .expect("terminal");
    assert!(ended.to_text().expect("text").contains("interrupted"));
    let mut wrong_file = create.clone();
    wrong_file["input"][0]["content"][0]["file_id"] = json!("file-other");
    socket
        .send(tungstenite::Message::Text(wrong_file.to_string().into()))
        .await
        .expect("wrong file");
    let rejected = socket.next().await.expect("reject frame").expect("reject");
    assert!(rejected
        .to_text()
        .expect("text")
        .contains("invalid_file_reference"));
    let mut next = create;
    next["previous_response_id"] = json!("resp-first");
    socket
        .send(tungstenite::Message::Text(next.to_string().into()))
        .await
        .expect("continue");
    let ended = socket
        .next()
        .await
        .expect("completion frame")
        .expect("completion");
    assert!(ended
        .to_text()
        .expect("text")
        .contains("response.completed"));
    socket.close(None).await.expect("close");
    wait_for_usage_event_count(store.as_ref(), 2).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| event.status_code == 200
        && event.error_class.is_none()
        && event.stream.stream_completed_cleanly == Some(true)));
    assert_eq!(events.iter().map(|event| event.output_tokens).sum::<i64>(), 7);
    drop(events);
    assert_eq!(calls.lock().expect("calls").len(), 3);
    let runtime = state.codex_accounts_runtime(&["interrupt-account".into()]);
    assert_eq!(runtime["accounts"][0]["rpm"]["observed"], 2);
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    gateway_task.abort();
    upstream_task.abort();
}

#[test]
fn stream_errors_ignore_handshake_retry_after_and_preserve_bounded_quota_windows() {
    use super::super::codex_upstream_error::{
        classify_codex_sse_event_failure, classify_codex_upstream_failure,
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::RETRY_AFTER, "60".parse().expect("header"));
    for (window, expected) in [
        (json!(0), Some(0)),
        (json!(65535), Some(65535)),
        (json!(65536), None),
        (json!(-1), None),
        (json!("60"), None),
        (json!(null), None),
    ] {
        let error = json!({"code":"usage_limit_reached","message":"usage limit","limit_window_minutes":window});
        let http = classify_codex_upstream_failure(
            StatusCode::TOO_MANY_REQUESTS,
            &headers,
            Bytes::from(json!({"error":error}).to_string()),
        );
        assert_eq!(http.limit_window_minutes, expected);
        assert_eq!(http.retry_after, Some(Duration::from_secs(60)));
        let stream = classify_codex_sse_event_failure(
            StatusCode::OK,
            &headers,
            Some("response.failed"),
            &json!({"type":"response.failed","response":{"error":error}}).to_string(),
        )
        .expect("failure");
        assert_eq!(stream.limit_window_minutes, expected);
        assert_eq!(stream.retry_after, None);
    }
    let raw = json!({"type":"response.incomplete","response":{"id":"resp-stop","status":"incomplete","incomplete_details":{"reason":"interrupted"}}});
    let bytes = format!("data: {raw}\n\n");
    let mut attempt = llm_access_managed_protocol::server::stream_relay::Attempt::default();
    let (events, failure) = attempt.push(bytes.as_bytes());
    assert!(failure.is_none());
    assert!(attempt.completed());
    assert_eq!(events.len(), 1);
}
