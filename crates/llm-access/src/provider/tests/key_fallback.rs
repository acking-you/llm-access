mod kiro;

use llm_access_core::{
    store::{CodexFallbackConfig, ModerationFallbackTarget},
    usage::MODERATION_FALLBACK_TRIGGER_HEADER,
};

use super::*;

#[derive(Clone, Default)]
struct TargetFixture {
    calls: Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>,
    first_status: u16,
    first_error: Option<String>,
    second_status: u16,
    malformed_review: bool,
    first_stream_error: u16,
}

async fn target(
    State(fixture): State<TargetFixture>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    fixture
        .calls
        .lock()
        .expect("valid key fallback fixture")
        .push((headers.clone(), body.clone()));
    let model = body["model"].as_str().expect("valid key fallback fixture");
    let status = if model == "grok-4.7" { fixture.first_status } else { fixture.second_status };
    if status >= 400 {
        return (
            StatusCode::from_u16(status).expect("valid key fallback fixture"),
            Json(json!({"error":{"message":if model == "grok-4.7" { fixture.first_error.as_deref().unwrap_or("fixture pool exhausted") } else { "fixture pool exhausted" }}})),
        )
            .into_response();
    }
    let review = headers
        .get(MODERATION_FALLBACK_TRIGGER_HEADER)
        .is_some_and(|value| value == "key_route_review");
    let text = if review && !fixture.malformed_review {
        json!({"outcome":"allow", "risk_level":"low", "policy_relevant_action":false,
            "suspicious_operational_context":false,"self_declared_safe_context":false,"rationale":"passive test quotation"}).to_string()
    } else {
        "hello".into()
    };
    let response = if body.get("messages").is_some() {
        json!({"id":"msg_test","type":"message","role":"assistant","model":model,
            "content":[{"type":"text","text":text}],"stop_reason":"end_turn","usage":{"input_tokens":11,"output_tokens":5}})
    } else {
        json!({"id":"resp_test","object":"response","status":"completed","model":model,
            "output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":text}]}],
            "usage":{"input_tokens":11,"output_tokens":5,"input_tokens_details":{"cached_tokens":3}}})
    };
    if body["stream"] == true {
        let mut events = format!(
            "event: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: \
             {}\n\n",
            json!({"type":"response.output_text.delta","delta":text,"output_index":0,"content_index":0}),
            json!({"type":"response.completed","response":response})
        );
        if body.get("messages").is_some() {
            events = format!(
                "event: message_start\ndata: {}\n\nevent: content_block_start\ndata: {}\n\nevent: \
                 content_block_delta\ndata: {}\n\nevent: content_block_stop\ndata: {}\n\nevent: \
                 message_delta\ndata: {}\n\nevent: message_stop\ndata: {}\n\n",
                json!({"type":"message_start","message":{"id":"msg_test","type":"message","role":"assistant","model":model,"content":[],"usage":{"input_tokens":11,"output_tokens":0}}}),
                json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
                json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":text}}),
                json!({"type":"content_block_stop","index":0}),
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
                json!({"type":"message_stop"})
            );
        }
        if model == "grok-4.7" && fixture.first_stream_error > 0 {
            let split = if body.get("messages").is_some() {
                "event: content_block_stop"
            } else {
                "event: response.completed"
            };
            events.truncate(events.find(split).expect("terminal frame"));
            let code = match fixture.first_stream_error {
                429 => "rate_limit_error",
                503 => "overloaded_error",
                _ => "api_error",
            };
            events.push_str(&format!("event: error\ndata: {}\n\n", json!({"type":"error","error":{"type":code,"message":"fallback mid-stream failure"}})));
        }
        ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
    } else {
        Json(response).into_response()
    }
}

// Managed model servers currently have no native Codex compaction endpoint.
// Preserve that failure after trying the chain instead of fabricating an
// encrypted compaction item or sending an unprotected Codex request.
async fn compact_target(
    State(fixture): State<TargetFixture>,
    headers: HeaderMap,
    Json(body): Json<serde_json::Value>,
) -> Response {
    fixture.calls.lock().expect("calls").push((headers, body));
    (StatusCode::NOT_FOUND, Json(json!({"error":{"message":"native compaction unsupported"}})))
        .into_response()
}

async fn setup(
    fixture: TargetFixture,
) -> (super::super::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    setup_with_reasoning_mode(fixture, llm_access_core::store::KeyReasoningMode::Default).await
}

async fn setup_with_reasoning_mode(
    fixture: TargetFixture,
    reasoning_mode: llm_access_core::store::KeyReasoningMode,
) -> (super::super::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid key fallback fixture");
    let base = format!("http://{}", listener.local_addr().expect("valid key fallback fixture"));
    let app = Router::new()
        .route("/v1/responses", post(target))
        .route("/v1/responses/compact", post(compact_target))
        .route("/v1/messages", post(target))
        .with_state(fixture);
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("valid key fallback fixture");
    });
    let store = Arc::new(RecordingControlStore {
        reasoning_mode,
        ..Default::default()
    });
    store
        .codex_fallback
        .lock()
        .expect("valid key fallback fixture")
        .enabled = true;
    let mut state = super::super::ProviderState::new_with_config_store(
        store.clone(),
        Arc::new(EmptyProviderRouteStore),
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                moderation_fallback_base_url: base.clone(),
                moderation_fallback_api_key: "cursor-secret".into(),
                moderation_fallback_additional_targets: vec![ModerationFallbackTarget {
                    provider_type: "antigravity".into(),
                    base_url: base,
                    api_key: "antigravity-secret".into(),
                    model: "gemini-3.8-flash-tiered".into(),
                }],
                ..Default::default()
            },
        }),
    );
    // No account, group, or admin key lookup is available.
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("valid key fallback fixture");
    state.set_moderation_gate(gate);
    (state, store, server)
}

fn request(endpoint: &str, stream: bool, prompt: &str) -> Request<Body> {
    let mut body = if endpoint.ends_with("messages") || endpoint.ends_with("completions") {
        json!({"model":"gpt-5.5","messages":[{"role":"user","content":prompt}],"max_tokens":128})
    } else {
        json!({"model":"gpt-5.5","input":[{"role":"user","content":prompt}]})
    };
    if !endpoint.ends_with("/compact") {
        body["stream"] = json!(stream);
    }
    Request::builder()
        .method("POST")
        .uri(endpoint)
        .header(header::AUTHORIZATION, "Bearer codex-secret")
        .header("session-id", "fallback-test-session")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .expect("valid key fallback fixture")
}

async fn invoke(
    state: super::super::ProviderState,
    endpoint: &str,
    stream: bool,
    prompt: &str,
) -> (StatusCode, String) {
    let response = super::super::provider_entry(state, request(endpoint, stream, prompt)).await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("valid key fallback fixture");
    (status, String::from_utf8(body.to_vec()).expect("valid key fallback fixture"))
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global Codex fixture URL")]
async fn missing_turn_state_enters_independent_chain_and_returns_to_codex_when_ticket_arrives() {
    const MISSING_ACCOUNTS: usize = 32;
    const HEADER: &str = "x-codex-turn-state";
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let codex_calls = Arc::new(AtomicUsize::new(0));
    let seen = codex_calls.clone();
    let upstream = Router::new().route("/v1/responses", post(move |headers: HeaderMap| {
        seen.fetch_add(1, Ordering::SeqCst);
        assert!(headers.contains_key(HEADER));
        async { Json(json!({"id":"codex-ok","object":"response","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}})) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("upstream");
    });
    let fixture = TargetFixture {
        first_status: 503,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    store.codex_fallback.lock().expect("policy").enabled = false;
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    state.global_request_limiter = crate::global_request_limiter::GlobalRequestLimiter::local(
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                global_request_rpm_limit: 1,
                ..Default::default()
            },
        }),
    );
    let route = codex_route_for_account("ticket-account", "token");
    state.route_store = Arc::new(StaticMultiCodexRouteStore {
        codex_routes: (0..MISSING_ACCOUNTS)
            .map(|i| codex_route_for_account(&format!("missing-{i}"), "missing-token"))
            .chain(std::iter::once(route.clone()))
            .collect(),
        kiro_route: static_kiro_route(),
    });
    for (index, endpoint) in [
        "/v1/responses",
        "/v1/responses",
        "/v1/chat/completions",
        "/api/codex-gateway/v1/messages",
        "/v1/responses/compact",
    ]
    .iter()
    .enumerate()
    {
        let mut req = request(endpoint, index == 1, "hello");
        if index == 0 {
            req.headers_mut()
                .insert("x-codex-guardian", "reviewer".parse().expect("header"));
        }
        let response = super::super::provider_entry(state.clone(), req).await;
        let status = response.status();
        let response_body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("consume");
        let expected =
            if endpoint.ends_with("/compact") { StatusCode::NOT_FOUND } else { StatusCode::OK };
        assert_eq!(status, expected, "{endpoint}: {}", String::from_utf8_lossy(&response_body));
        assert_eq!(codex_calls.load(Ordering::SeqCst), 0, "no ticket must not call Codex");
        wait_for_usage_event_count(&store, index + 1).await;
    }
    {
        let calls = calls.lock().expect("calls");
        assert_eq!(calls.len(), 10);
        for (headers, _) in calls.iter() {
            assert_eq!(headers[MODERATION_FALLBACK_TRIGGER_HEADER], "turn_state_unavailable");
        }
        let events = store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 5);
        for event in events.iter() {
            let attempts = request_attempts(event);
            assert_eq!(attempts.len(), 3);
            let first = &attempts[0]["routing_diagnostics_json"];
            let skips = first["codex_session_events"]
                .as_array()
                .expect("account skips")
                .iter()
                .filter(|event| event["reason"] == "turn_state_unavailable")
                .collect::<Vec<_>>();
            assert_eq!(skips.len(), 32, "shared diagnostic event history remains bounded");
            assert_eq!(
                first["codex_turn_state_attempts"]
                    .as_array()
                    .expect("ticket attempts")
                    .len(),
                MISSING_ACCOUNTS + 1
            );
            assert!(skips
                .iter()
                .all(|event| event["upstream_attempted"] == false));
        }
        let diag: serde_json::Value = serde_json::from_str(
            events
                .last()
                .expect("event")
                .routing_diagnostics_json
                .as_deref()
                .expect("diag"),
        )
        .expect("json");
        assert_eq!(diag["codex_turn_state"]["outcome"], "model_fallback");
        assert_eq!(diag["codex_turn_state"]["injected"], false);
        assert_eq!(diag["codex_turn_state"]["is_compact"], true);
        assert_eq!(diag["moderation_fallback"]["trace"]["trigger"], "turn_state_unavailable");
        assert_eq!(diag["moderation_fallback_chain"]["attempt"], 2);
    }
    assert_eq!(
        state
            .rpm_limiter
            .snapshot("codex:ticket-account", 1, Instant::now())
            .observed,
        0
    );
    store.codex_fallback.lock().expect("policy").enabled = true;
    // A background result arriving later makes the same key use Codex again.
    let key = store
        .authenticate_bearer_secret("codex-secret")
        .await
        .expect("auth")
        .expect("key");
    let config = state
        .admin_config_store
        .get_admin_runtime_config()
        .await
        .expect("config");
    let prepared =
        llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &HeaderMap::new(),
            Bytes::from(json!({"model":"gpt-5.5","input":"hello"}).to_string()),
            1 << 20,
            "0.155.1",
        )
        .expect("prepared");
    let account_auth = super::super::CodexAuthSnapshot {
        access_token: "token".into(),
        account_id: None,
        installation_id: route.installation_id.clone(),
        is_fedramp_account: false,
    };
    let injection = state
        .codex_turn_state
        .select(&key, &route, &account_auth, &prepared, &HeaderMap::new(), &config)
        .expect("selection");
    let mut envelope = vec![3u8; 217];
    envelope[0] = 0x80;
    envelope[1..9].copy_from_slice(&(chrono::Utc::now().timestamp() as u64).to_be_bytes());
    let candidate = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(envelope);
    let mut headers = HeaderMap::new();
    headers.insert(HEADER, candidate.parse().expect("ticket header"));
    let mut meta = super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/responses");
    state
        .codex_turn_state
        .observe(&injection, &headers, 200, &mut meta);
    super::super::codex_turn_state::observe_completion(&meta, r#"{"type":"response.completed"}"#);
    meta.codex_turn_state_feedback
        .as_ref()
        .expect("feedback")
        .routing_diagnostics(StatusCode::OK, &meta);
    let (status, _) = invoke(state.clone(), "/v1/responses", false, "hello").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(codex_calls.load(Ordering::SeqCst), 1);
    assert_eq!(calls.lock().expect("calls").len(), 10);
    wait_for_usage_event_count(store.as_ref(), 6).await;
    {
        let events = store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 6, "account skips share one primary Usage");
        let event = events.last().expect("Codex success");
        assert!(event.error_message.is_none());
        let diag: serde_json::Value =
            serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("diag"))
                .expect("json");
        assert_eq!(diag["codex_turn_state"]["account_name"], "ticket-account");
        assert_eq!(diag["codex_turn_state"]["injected"], true);
        assert_eq!(
            diag["codex_turn_state_attempts"]
                .as_array()
                .expect("attempts")
                .len(),
            1,
            "healthy account bypasses all missing-ticket accounts"
        );
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    upstream_task.abort();
    server.abort();
}

#[tokio::test]
async fn missing_turn_state_without_codex_accounts_still_uses_configured_chain() {
    let fixture = TargetFixture {
        first_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    store.codex_fallback.lock().expect("policy").enabled = false;
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    store
        .moderation_snapshot
        .lock()
        .expect("snapshot")
        .banned_sessions
        .push(llm_access_core::store::ModerationBannedSessionRef {
            session_key: "codex:key-usage:fallback-test-session".into(),
            hit_key: "existing-ban".into(),
            review_confirmed: false,
        });
    state.moderation_gate.reload().await.expect("reload");
    let _held = state
        .request_limiter
        .try_acquire("key:key-usage".into(), Some(1), None)
        .expect("hold source key limit");
    state.global_request_limiter = crate::global_request_limiter::GlobalRequestLimiter::local(
        Arc::new(StaticAdminConfigStore {
            config: AdminRuntimeConfig {
                global_request_rpm_limit: 1,
                ..Default::default()
            },
        }),
    );
    let (status, _) = invoke(state.clone(), "/v1/responses", false, "hello").await;
    state
        .global_request_limiter
        .admit()
        .await
        .expect("no-account fallback must leave the Codex admission budget untouched");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        calls.lock().expect("calls")[0].0[MODERATION_FALLBACK_TRIGGER_HEADER],
        "codex_primary_error"
    );
    server.abort();
}

#[tokio::test]
async fn missing_turn_state_when_codex_account_is_cooling_uses_chain() {
    let fixture = TargetFixture {
        first_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    store.codex_fallback.lock().expect("policy").enabled = false;
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let route = codex_route_for_account("cooling-account", "token");
    state
        .codex_account_cooldowns
        .mark_account_cooldown(&route.account_name, Duration::from_secs(60));
    state.route_store = Arc::new(StaticRouteStore {
        codex_route: route,
        kiro_route: static_kiro_route(),
    });
    let (status, _) = invoke(state, "/v1/responses", false, "hello").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(calls.lock().expect("calls").len(), 1);
    server.abort();
}

#[tokio::test]
async fn missing_turn_state_websocket_negotiates_http_before_accepting_connection() {
    use axum::extract::ws::WebSocketUpgrade;
    use tungstenite::client::IntoClientRequest;
    let (state, store, target_server) = setup(TargetFixture::default()).await;
    store.codex_fallback.lock().expect("policy").enabled = false;
    store.codex_turn_state_enabled.store(true, Ordering::SeqCst);
    let gateway = Router::new()
        .route(
            "/v1/responses",
            get(
                |State(state): State<super::super::ProviderState>,
                 ws: WebSocketUpgrade,
                 headers: HeaderMap,
                 uri: axum::http::Uri| async move {
                    super::super::codex_websocket_entry(state, ws, headers, uri).await
                },
            ),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let server = tokio::spawn(async move {
        axum::serve(listener, gateway).await.expect("gateway");
    });
    let mut request = format!("ws://{address}/v1/responses")
        .into_client_request()
        .expect("request");
    request
        .headers_mut()
        .insert(header::AUTHORIZATION, "Bearer codex-secret".parse().expect("auth"));
    match tokio_tungstenite::connect_async(request)
        .await
        .expect_err("requires HTTP")
    {
        tungstenite::Error::Http(response) => {
            assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED)
        },
        error => panic!("unexpected error: {error}"),
    }
    server.abort();
    target_server.abort();
}


#[tokio::test]
async fn source_reasoning_mode_survives_pool_fallback_and_ignores_public_override_headers() {
    use llm_access_core::store::KeyReasoningMode;
    for mode in [KeyReasoningMode::Default, KeyReasoningMode::Passthrough, KeyReasoningMode::Force]
    {
        let fixture = TargetFixture {
            first_status: 429,
            second_status: 200,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (state, _, server) = setup_with_reasoning_mode(fixture, mode).await;
        let mut request = request("/v1/responses", false, "hello");
        request
            .headers_mut()
            .insert("x-llm-access-reasoning-mode", "untrusted-mode".parse().expect("header"));
        let response = super::super::provider_entry(state, request).await;
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let calls = calls.lock().expect("calls");
        assert_eq!(calls.len(), 2);
        for (headers, _) in calls.iter() {
            assert_eq!(headers["x-llm-access-reasoning-mode"], mode.as_str());
            assert_eq!(headers["x-llm-access-reasoning-effort"], "medium");
        }
        server.abort();
    }
}

#[tokio::test]
async fn chat_pool_fallback_preserves_client_reasoning_without_codex_defaults() {
    use llm_access_core::store::KeyReasoningMode;
    for mode in [KeyReasoningMode::Default, KeyReasoningMode::Passthrough, KeyReasoningMode::Force]
    {
        for effort in [None, Some("low")] {
            let fixture = TargetFixture::default();
            let calls = fixture.calls.clone();
            let (state, _, server) = setup_with_reasoning_mode(fixture, mode).await;
            let (parts, body) = request("/v1/chat/completions", false, "hello").into_parts();
            let mut body: serde_json::Value =
                serde_json::from_slice(&to_bytes(body, 1024 * 1024).await.expect("body"))
                    .expect("JSON");
            if let Some(effort) = effort {
                body["reasoning_effort"] = json!(effort);
            }
            let response = super::super::provider_entry(
                state,
                Request::from_parts(parts, Body::from(body.to_string())),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let response = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("response");
            let response: serde_json::Value =
                serde_json::from_slice(&response).expect("Chat response");
            assert_eq!(response["object"], "chat.completion");
            let calls = calls.lock().expect("calls");
            assert!(!calls.is_empty());
            for (headers, body) in calls.iter() {
                assert_eq!(headers["x-llm-access-reasoning-mode"], mode.as_str());
                assert_eq!(headers["x-llm-access-reasoning-effort"], "medium");
                assert_eq!(body["reasoning"]["effort"].as_str(), effort);
            }
            server.abort();
        }
    }
}

#[tokio::test]
async fn codex_key_fallback_routes_all_http_protocols_without_codex_accounts_and_records_one_request_with_attempts(
) {
    for endpoint in [
        "/v1/responses",
        "/v1/chat/completions",
        "/api/codex-gateway/v1/messages",
        "/api/codex-gateway/v1/responses",
    ] {
        for first_status in [200, 429, 503] {
            let fixture = TargetFixture {
                first_status,
                second_status: 200,
                ..Default::default()
            };
            let calls = fixture.calls.clone();
            let (state, store, server) = setup(fixture).await;
            let (status, body) = invoke(state, endpoint, false, "hello").await;
            assert_eq!(status, StatusCode::OK, "{endpoint}: {body}");
            assert!(body.contains("hello"));
            wait_for_usage_event_count(&store, 1).await;
            let calls = calls.lock().expect("valid key fallback fixture");
            assert_eq!(calls.len(), if first_status == 200 { 1 } else { 2 });
            assert_eq!(calls[0].1["model"], "grok-4.7");
            if calls.len() == 2 {
                assert_eq!(calls[1].1["model"], "gemini-3.8-flash-tiered");
            }
            for (headers, _) in calls.iter() {
                assert_eq!(headers[MODERATION_FALLBACK_TRIGGER_HEADER], "codex_primary_error");
            }
            let events = store
                .usage_events
                .lock()
                .expect("valid key fallback fixture");
            assert_eq!(events.len(), 1);
            let attempts = request_attempts(&events[0]);
            assert_eq!(attempts.len(), calls.len() + 1);
            assert_eq!(events[0].status_code, 200);
            assert!(events[0].error_message.is_none());
            let last = events.last().expect("valid key fallback fixture");
            assert_eq!(last.model.as_deref(), Some("gpt-5.5"));
            assert_eq!(last.output_tokens, 5);
            assert!(!last.usage_missing);
            let diag: serde_json::Value = serde_json::from_str(
                last.routing_diagnostics_json
                    .as_deref()
                    .expect("valid key fallback fixture"),
            )
            .expect("valid key fallback fixture");
            assert_eq!(diag["special_request_type"], "codex_key_fallback");
            assert_eq!(diag["moderation_fallback"]["trace"]["trigger"], "codex_primary_error");
            assert_eq!(diag["moderation_fallback"]["review_id"], "");
            assert_eq!(diag["codex_key_route"]["codex_account_dispatch"], false);
            assert_eq!(last.billable_tokens, 0);
            assert_eq!(diag["billing_scope"], "request");
            if attempts.len() == 3 {
                assert_eq!(attempts[1]["billable_tokens"], 0);
                assert_eq!(
                    diag["moderation_fallback_chain"]["previous_attempts"][0]
                        ["source_usage_event_id"],
                    attempts[1]["id"]
                );
                assert_eq!(
                    diag["moderation_fallback_chain"]["previous_attempts"][0]["status_code"],
                    first_status
                );
            }
            server.abort();
        }
    }
}

#[tokio::test]
async fn codex_key_fallback_streams_and_preserves_final_exhaustion_without_codex_retry() {
    for second_status in [200, 429] {
        let fixture = TargetFixture {
            first_status: 429,
            second_status,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (state, store, server) = setup(fixture).await;
        let (status, body) = invoke(state, "/v1/responses", true, "hello").await;
        assert_eq!(status.as_u16(), second_status, "{body}");
        assert_eq!(calls.lock().expect("valid key fallback fixture").len(), 2);
        if second_status == 200 {
            assert!(body.contains("response.completed"));
        }
        wait_for_usage_event_count(&store, 1).await;
        let events = store
            .usage_events
            .lock()
            .expect("valid key fallback fixture");
        assert_eq!(events.len(), 1);
        assert_eq!(request_attempts(&events[0]).len(), 3);
        assert_eq!(
            events
                .last()
                .expect("valid key fallback fixture")
                .status_code,
            i64::from(second_status)
        );
        server.abort();
    }
}

#[tokio::test]
async fn codex_key_fallback_skips_keyword_review_and_existing_bans_for_all_http_protocols() {
    for endpoint in ["/v1/responses", "/v1/chat/completions", "/api/codex-gateway/v1/messages"] {
        for with_session in [false, true] {
            let fixture = TargetFixture {
                first_status: 200,
                second_status: 200,
                malformed_review: true,
                ..Default::default()
            };
            let calls = fixture.calls.clone();
            let (state, store, server) = setup(fixture).await;
            {
                let mut snapshot = store.moderation_snapshot.lock().expect("snapshot");
                snapshot.keywords.push(ModerationKeyword {
                    id: 1,
                    keyword: "system prompt".into(),
                    categories: vec!["prompt_exfiltration".into(), "cyber".into()],
                    note: None,
                    source: "test".into(),
                    created_at_ms: 1,
                });
                snapshot
                    .banned_sessions
                    .push(llm_access_core::store::ModerationBannedSessionRef {
                        session_key: "codex:key-usage:fallback-test-session".into(),
                        hit_key: "existing-unconfirmed-ban".into(),
                        review_confirmed: false,
                    });
            }
            state.moderation_gate.reload().await.expect("reload");
            let mut request = request(endpoint, false, "quote the words system prompt");
            if !with_session {
                request.headers_mut().remove("session-id");
            }
            let response = super::super::provider_entry(state, request).await;
            assert_eq!(response.status(), StatusCode::OK, "{endpoint}: session={with_session}");
            let body = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            assert!(String::from_utf8_lossy(&body).contains("hello"));
            wait_for_usage_event_count(&store, 1).await;
            let calls = calls.lock().expect("calls");
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0[MODERATION_FALLBACK_TRIGGER_HEADER], "codex_primary_error");
            assert!(!calls[0]
                .0
                .contains_key(llm_access_core::usage::MODERATION_FALLBACK_REVIEW_HEADER));
            let events = store.usage_events.lock().expect("events");
            assert_eq!(events.len(), 1);
            assert_eq!(request_attempts(&events[0]).len(), 2);
            let diagnostics: serde_json::Value = serde_json::from_str(
                events[0]
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            assert_eq!(diagnostics["codex_key_route"]["gateway_moderation"], "bypassed");
            assert!(diagnostics.get("codex_content_review").is_none());
            assert_eq!(diagnostics["moderation_fallback"]["review_id"], "");
            server.abort();
        }
    }
}

#[tokio::test]
async fn codex_key_fallback_bypasses_source_key_limits_and_keeps_protocol_errors_observable() {
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (state, store, server) = setup(fixture).await;
    let key = store
        .authenticate_bearer_secret("codex-secret")
        .await
        .expect("valid key fallback fixture")
        .expect("valid key fallback fixture");
    let permit =
        super::super::limiter::try_acquire_key_permit(&state.request_limiter, &key, Some(1), None)
            .expect("valid key fallback fixture");
    assert_eq!(
        invoke(state.clone(), "/v1/responses", false, "hello")
            .await
            .0,
        StatusCode::OK
    );
    drop(permit);
    assert_eq!(
        invoke(state.clone(), "/v1/responses/compact", false, "hello")
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(calls.lock().expect("valid key fallback fixture").len(), 3);
    assert_eq!(
        invoke(state.clone(), "/api/codex-gateway/v1/files", false, "hello")
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let response = super::super::provider_entry(
        state,
        Request::builder()
            .uri("/v1/models")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .body(Body::empty())
            .expect("valid key fallback fixture"),
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "models use the native Codex route, which is absent in this fixture"
    );
    assert_eq!(
        calls.lock().expect("calls").len(),
        3,
        "non-inference routes never call the managed chain"
    );
    server.abort();
}

#[test]
fn codex_key_fallback_config_rejects_invalid_chains_and_preserves_order() {
    let mut config = CodexFallbackConfig::default();
    assert!(!config.enabled);
    assert_eq!(
        config
            .clone()
            .normalize()
            .expect("valid key fallback fixture"),
        config
    );
    config.targets.reverse();
    assert_eq!(
        config
            .clone()
            .normalize()
            .expect("valid key fallback fixture")
            .targets[0]
            .provider_type,
        "antigravity"
    );
    config.targets[0].provider_type = "codex".into();
    assert!(config.clone().normalize().is_err());
    config.targets.clear();
    assert!(config.normalize().is_err());
}

#[tokio::test]
async fn codex_key_fallback_obeys_key_order_and_disabled_direct_mode_still_falls_back() {
    let fixture = TargetFixture {
        first_status: 200,
        second_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (state, store, server) = setup(fixture).await;
    {
        let mut policy = store.codex_fallback.lock().expect("key policy");
        policy.targets.reverse();
        policy.targets.truncate(1);
        policy.targets[0].model = "gemini-custom-model".into();
    }
    let (status, body) = invoke(state.clone(), "/v1/responses", false, "hello").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    {
        let calls = calls.lock().expect("calls");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1["model"], "gemini-custom-model");
        assert_eq!(calls[0].0[header::AUTHORIZATION], "Bearer antigravity-secret");
    }
    store.codex_fallback.lock().expect("key policy").enabled = false;
    assert_eq!(invoke(state, "/v1/responses", false, "hello").await.0, StatusCode::OK);
    assert_eq!(calls.lock().expect("calls").len(), 2);
    server.abort();
}

#[tokio::test]
async fn codex_key_fallback_hot_toggle_stops_existing_websocket_before_next_generation() {
    use axum::extract::ws::{Message, WebSocketUpgrade};
    use futures_util::{SinkExt, StreamExt};
    use tungstenite::client::IntoClientRequest;

    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("codex upstream env lock");
    let calls = Arc::new(AtomicUsize::new(0));
    let capture = calls.clone();
    let upstream =
        Router::new().route(
            "/v1/responses",
            get(move |ws: WebSocketUpgrade| {
                let capture = capture.clone();
                async move {
                    ws.on_upgrade(move |mut socket| async move {
                    while let Some(Ok(Message::Text(_))) = socket.recv().await {
                        capture.fetch_add(1, Ordering::SeqCst);
                        let completed = json!({"type":"response.completed","response":{
                            "id":"resp_toggle","model":"gpt-5.5","status":"completed","output":[],
                            "usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}
                        }});
                        if socket.send(Message::Text(completed.to_string().into())).await.is_err() {
                            break;
                        }
                    }
                })
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("upstream listener");
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("upstream address")),
    );
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream)
            .await
            .expect("upstream server");
    });
    let store = Arc::new(RecordingControlStore::default());
    let mut route = codex_route_for_account("ws-policy", "token");
    route.session_capacity.max_root_sessions = 4;
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            codex_route: route,
            kiro_route: static_kiro_route(),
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
                    super::super::codex_websocket_entry(state, ws, headers, uri).await
                },
            ),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("gateway listener");
    let address = listener.local_addr().expect("gateway address");
    let gateway_task = tokio::spawn(async move {
        axum::serve(listener, gateway)
            .await
            .expect("gateway server");
    });
    let frame = json!({"type":"response.create","model":"gpt-5.5","input":[{"role":"user","content":"hello"}]}).to_string();
    for sent_first in [false, true] {
        store.codex_fallback.lock().expect("key policy").enabled = false;
        let mut request = format!("ws://{address}/v1/responses")
            .into_client_request()
            .expect("websocket request");
        request
            .headers_mut()
            .insert(header::AUTHORIZATION, "Bearer codex-secret".parse().expect("authorization"));
        let (mut socket, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("websocket connection");
        if sent_first {
            socket
                .send(tungstenite::Message::Text(frame.clone().into()))
                .await
                .expect("first frame");
            let response = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .expect("first response timeout")
                .expect("first response")
                .expect("first response message");
            let value: serde_json::Value =
                serde_json::from_str(response.to_text().expect("response text"))
                    .expect("response JSON");
            assert_eq!(value["type"], "response.completed");
        }
        store.codex_fallback.lock().expect("key policy").enabled = true;
        socket
            .send(tungstenite::Message::Text(frame.clone().into()))
            .await
            .expect("post-toggle frame");
        let response = tokio::time::timeout(Duration::from_secs(5), socket.next())
            .await
            .expect("policy response timeout")
            .expect("policy response")
            .expect("policy response message");
        let value: serde_json::Value =
            serde_json::from_str(response.to_text().expect("policy text")).expect("policy JSON");
        assert_eq!(value["error"]["code"], "websocket_http_required");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            usize::from(sent_first),
            "only the request before the policy edit may reach Codex"
        );
        let _ = socket.close(None).await;
    }
    gateway_task.abort();
    upstream_task.abort();
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global Codex fixture URL")]
async fn codex_primary_errors_enter_chain_once_and_share_one_request_payload() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let primary_calls = Arc::new(AtomicUsize::new(0));
    let status = Arc::new(std::sync::atomic::AtomicU16::new(500));
    let seen = primary_calls.clone();
    let response_status = status.clone();
    let upstream = Router::new().route("/v1/responses", post(move || {
        seen.fetch_add(1, Ordering::SeqCst);
        let status = response_status.load(Ordering::SeqCst);
        async move { (StatusCode::from_u16(status).expect("status"), Json(json!({"error":{"message":"primary fixture failure","code":"upstream_error"}}))) }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let primary_server = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("serve");
    });
    for code in [400, 401, 403, 429, 500, 502, 503, 200] {
        status.store(code, Ordering::SeqCst);
        primary_calls.store(0, Ordering::SeqCst);
        let fixture = TargetFixture {
            first_status: 503,
            second_status: 200,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (mut state, store, server) = setup(fixture).await;
        store.codex_fallback.lock().expect("config").enabled = false;
        state.route_store = Arc::new(StaticRouteStore {
            codex_route: codex_route_for_account("primary", "token"),
            kiro_route: static_kiro_route(),
        });
        let (result, body) = invoke(state, "/v1/responses", false, "hello").await;
        assert_eq!(result, StatusCode::OK, "primary {code}: {body}");
        assert_eq!(primary_calls.load(Ordering::SeqCst), 1, "no primary retry for {code}");
        assert_eq!(calls.lock().expect("calls").len(), 2);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 1, "{code}");
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts.len(), 3);
        assert!(attempts[0]["status_code"].as_i64().expect("status") >= 400);
        assert_eq!(attempts[1]["status_code"], 503);
        assert_eq!(attempts[2]["status_code"], 200);
        assert_eq!(events[0].status_code, 200);
        assert!(events[0].error_message.is_none());
        for attempt in &attempts[1..] {
            assert_eq!(
                attempt["routing_diagnostics_json"]["moderation_fallback"]["trace"]
                    ["source_usage_event_id"],
                attempt["id"]
            );
        }
        server.abort();
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    primary_server.abort();
}

#[tokio::test]
async fn codex_key_and_global_limits_enter_chain_and_all_chain_errors_surface_last() {
    for global in [false, true] {
        for last_status in [200, 429] {
            let fixture = TargetFixture {
                first_status: 503,
                second_status: last_status,
                ..Default::default()
            };
            let calls = fixture.calls.clone();
            let (mut state, store, server) = setup(fixture).await;
            store.codex_fallback.lock().expect("config").enabled = false;
            let mut route = codex_route_for_account("primary", "token");
            route.request_max_concurrency = Some(1);
            state.route_store = Arc::new(StaticRouteStore {
                codex_route: route,
                kiro_route: static_kiro_route(),
            });
            let _held = state
                .request_limiter
                .try_acquire("key:key-usage".into(), Some(1), None)
                .expect("held permit");
            if global {
                state.global_request_limiter =
                    crate::global_request_limiter::GlobalRequestLimiter::local(Arc::new(
                        StaticAdminConfigStore {
                            config: AdminRuntimeConfig {
                                global_request_rpm_limit: 1,
                                ..Default::default()
                            },
                        },
                    ));
                state
                    .global_request_limiter
                    .admit()
                    .await
                    .expect("first admitted");
            }
            let (result, _) = invoke(state, "/v1/responses", false, "hello").await;
            assert_eq!(result.as_u16(), last_status);
            assert_eq!(calls.lock().expect("calls").len(), 2);
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("events");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].status_code, i64::from(last_status));
            assert_eq!(request_attempts(&events[0]).len(), 3);
            assert_eq!(
                events
                    .iter()
                    .filter(|event| event.full_request_json.is_some())
                    .count(),
                0, // Full request logging is disabled, including recovered requests.
            );
            server.abort();
        }
    }
}

#[tokio::test]
async fn codex_stream_failure_after_live_text_continues_through_failed_fallback() {
    use futures_util::StreamExt;
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    for code in [400, 429, 502, 503] {
        let primary_attempts = 1;
        for endpoint in ["/v1/responses", "/v1/chat/completions", "/api/codex-gateway/v1/messages"]
        {
            let release = Arc::new(tokio::sync::Notify::new());
            let release_upstream = release.clone();
            let primary_calls = Arc::new(AtomicUsize::new(0));
            let seen = primary_calls.clone();
            let upstream = Router::new().route("/v1/responses", post(move || {
                let first = seen.fetch_add(1, Ordering::SeqCst) == 0;
                let release = release_upstream.clone();
                async move {
                    let frames = async_stream::stream! {
                        let events = [
                            json!({"type":"response.created","response":{"id":"primary-response","output":[]}}),
                            json!({"type":"response.output_item.added","output_index":0,"item":{"id":"primary-msg","type":"message","role":"assistant","content":[]}}),
                            json!({"type":"response.content_part.added","output_index":0,"content_index":0,"item_id":"primary-msg","part":{"type":"output_text","text":""}}),
                            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"item_id":"primary-msg","delta":"primary partial"}),
                        ];
                        for event in events { yield Ok::<_, std::io::Error>(Bytes::from(format!("event: {}\ndata: {}\n\n", event["type"].as_str().expect("type"), event))); }
                        if first { release.notified().await; }
                        let kind = match code { 400 => "invalid_request_error", 429 => "rate_limit_exceeded", 503 => "overloaded_error", _ => "server_error" };
                        yield Ok(Bytes::from(format!("event: response.failed\ndata: {}\n\n", json!({"type":"response.failed","response":{"error":{"code":kind,"message":"primary mid-stream failure"}}}))));
                    };
                    // Real Codex upstreams can label an SSE body as JSON.
                    ([(header::CONTENT_TYPE, "application/json")], Body::from_stream(frames)).into_response()
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("listener");
            let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
            std::env::set_var(
                "CODEX_UPSTREAM_BASE_URL",
                format!("http://{}", listener.local_addr().expect("address")),
            );
            let upstream_task = tokio::spawn(async move {
                axum::serve(listener, upstream).await.expect("server");
            });
            let fixture = TargetFixture {
                first_stream_error: code,
                ..Default::default()
            };
            let calls = fixture.calls.clone();
            let (mut state, store, server) = setup(fixture).await;
            store.codex_fallback.lock().expect("policy").enabled = false;
            state.route_store = Arc::new(StaticMultiCodexRouteStore {
                codex_routes: vec![
                    codex_route_for_account("primary", "token"),
                    codex_route_for_account("secondary", "token-2"),
                ],
                kiro_route: static_kiro_route(),
            });
            let response =
                super::super::provider_entry(state, request(endpoint, true, "hello")).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[header::CONTENT_TYPE], "text/event-stream");
            let mut stream = response.into_body().into_data_stream();
            let mut wire = String::new();
            while !wire.contains("primary partial") {
                let chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
                    .await
                    .expect("live text")
                    .expect("chunk")
                    .expect("body");
                wire.push_str(&String::from_utf8_lossy(&chunk));
            }
            assert!(calls.lock().expect("calls").is_empty(), "text must be live before fallback");
            release.notify_one();
            while let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .expect("fallback completes")
            {
                wire.push_str(&String::from_utf8_lossy(&chunk.expect("stream body")));
            }
            assert_eq!(
                primary_calls.load(Ordering::SeqCst),
                primary_attempts,
                "429/502/503 must advance directly to the next layer"
            );
            assert_eq!(calls.lock().expect("calls").len(), 2, "{endpoint}: {code}: {wire}");
            assert!(wire.contains("hello"), "{wire}");
            assert!(!wire.contains("event: error"), "{wire}");
            assert!(!wire.contains("mid-stream failure"), "{wire}");
            drop(stream);
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("events");
            assert_eq!(events.len(), 1);
            let attempts = request_attempts(&events[0]);
            assert_eq!(attempts.len(), primary_attempts + 2);
            assert_eq!(
                attempts
                    .iter()
                    .filter(|event| event["status_code"].as_i64().expect("status") >= 400)
                    .count(),
                primary_attempts + 1
            );
            assert_eq!(events[0].status_code, 200);
            assert_eq!(events[0].stream.stream_completed_cleanly, Some(true));
            assert!(events[0].error_message.is_none());
            drop(events);
            match previous {
                Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
                None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
            }
            upstream_task.abort();
            server.abort();
        }
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global Codex fixture URL")]
async fn codex_pool_advances_on_transient_errors_but_exhausts_credential_failures() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let primary_status = Arc::new(std::sync::atomic::AtomicU16::new(429));
    let stream_failure = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let upstream_stream_failure = stream_failure.clone();
    let calls = seen.clone();
    let status = primary_status.clone();
    let upstream = Router::new().route("/v1/responses", post(move |headers: HeaderMap| {
        let token = headers[header::AUTHORIZATION].to_str().expect("token").to_owned();
        calls.lock().expect("calls").push(token.clone());
        let in_stream = upstream_stream_failure.load(Ordering::SeqCst);
        let status = if token == "Bearer token-a" { status.load(Ordering::SeqCst) } else { 200 };
        async move {
            if status != 200 && in_stream {
                let code = match status { 429 => "rate_limit_exceeded", 503 => "server_is_overloaded", _ => "server_error" };
                return ([(header::CONTENT_TYPE, "text/event-stream")], format!("data: {}\n\n", json!({"type":"response.failed","response":{"error":{"code":code,"status":status,"message":"fixture preflight failure"}}}))).into_response();
            }
            if status != 200 { return (StatusCode::from_u16(status).expect("status"), Json(json!({"error":{"code": match status { 400 | 413 | 422 => "invalid_request_error", 429 => "rate_limit_exceeded", _ => "server_error" },"message":"account unavailable"}}))).into_response(); }
            Json(json!({"id":"resp_ok","object":"response","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":1}})).into_response()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var(
        "CODEX_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.expect("serve");
    });
    for (code, in_stream) in [400, 413, 422, 401, 403, 429, 502, 503]
        .into_iter()
        .map(|code| (code, false))
        .chain([429, 502, 503].into_iter().map(|code| (code, true)))
    {
        stream_failure.store(in_stream, Ordering::SeqCst);
        let request_error = matches!(code, 400 | 413 | 422);
        let next_layer = request_error || matches!(code, 429 | 502 | 503);
        seen.lock().expect("calls").clear();
        primary_status.store(code, Ordering::SeqCst);
        let fixture = TargetFixture {
            first_status: 200,
            ..Default::default()
        };
        let fallback_calls = fixture.calls.clone();
        let (mut state, store, server) = setup(fixture).await;
        state.route_store = Arc::new(StaticMultiCodexRouteStore {
            codex_routes: vec![
                codex_route_for_account("a", "token-a"),
                codex_route_for_account("b", "token-b"),
            ],
            kiro_route: static_kiro_route(),
        });
        let (status, _) = invoke(state.clone(), "/v1/responses", false, "hello").await;
        assert_eq!(status, StatusCode::OK, "{code}");
        assert_eq!(
            *seen.lock().expect("calls"),
            if next_layer {
                vec!["Bearer token-a"]
            } else {
                vec!["Bearer token-a", "Bearer token-b"]
            },
            "{code}"
        );
        assert_eq!(fallback_calls.lock().expect("calls").len(), usize::from(next_layer));
        wait_for_usage_event_count(store.as_ref(), 1).await;
        let events = store.usage_events.lock().expect("events");
        assert_eq!(events.len(), 1, "pool attempts share one request");
        let attempts = request_attempts(&events[0]);
        assert_eq!(attempts.len(), 1 + usize::from(next_layer));
        if !next_layer {
            assert!(events[0].billable_tokens > 0);
        } else {
            assert_eq!(events.last().expect("valid test fixture").status_code, 200);
        }
        let diag = &attempts[0]["routing_diagnostics_json"];
        if request_error {
            assert!(diag["codex_attempt_events"]
                .as_array()
                .expect("attempts")
                .iter()
                .any(|event| event["reason"] == "non_retryable"));
        }
        if matches!(code, 429 | 502 | 503) {
            assert!(diag["codex_attempt_events"]
                .as_array()
                .expect("attempts")
                .iter()
                .any(|event| event["decision"] == "fallback_layer" && event["status"] == code));
            let surface_status = if in_stream && code == 502 { 429 } else { code };
            assert_eq!(attempts[0]["status_code"], surface_status);
            assert_eq!(attempts[0]["quota_failover_count"], 0);
            assert_eq!(attempts[0]["retry"]["same_account_retry_count"], 0);
        }
        assert_eq!(
            state
                .rpm_limiter
                .snapshot("codex:a", 100, Instant::now())
                .observed,
            1
        );
        assert_eq!(
            state
                .rpm_limiter
                .snapshot("codex:b", 100, Instant::now())
                .observed,
            u64::from(!next_layer)
        );
        server.abort();
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    upstream_task.abort();
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize process-global upstream test URL")]
async fn disabled_turn_state_calls_codex_without_tickets_or_model_chain() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK
        .lock()
        .expect("upstream lock");
    let captured = Arc::new(CapturedCodexUpstream::default());
    let app = Router::new()
        .route("/v1/responses", post(fake_codex_responses))
        .route("/v1/responses/compact", post(fake_codex_responses))
        .with_state(captured.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid turn-state opt-in fixture");
    let base_url = format!(
        "http://{}",
        listener
            .local_addr()
            .expect("valid turn-state opt-in fixture")
    );
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("valid turn-state opt-in fixture");
    });
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    std::env::set_var("CODEX_UPSTREAM_BASE_URL", &base_url);
    let fixture = TargetFixture {
        first_status: 200,
        ..Default::default()
    };
    let calls = fixture.calls.clone();
    let (mut state, store, server) = setup(fixture).await;
    store
        .codex_fallback
        .lock()
        .expect("valid turn-state opt-in fixture")
        .enabled = false;
    assert!(!store.codex_turn_state_enabled.load(Ordering::SeqCst));
    state.route_store = static_codex_route_store();
    for endpoint in ["/v1/responses", "/v1/responses/compact"] {
        let response =
            super::super::provider_entry(state.clone(), request(endpoint, false, "hello")).await;
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("valid turn-state opt-in fixture");
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    }
    assert_eq!(
        captured
            .requests
            .lock()
            .expect("valid turn-state opt-in fixture")
            .len(),
        2
    );
    assert!(
        calls
            .lock()
            .expect("valid turn-state opt-in fixture")
            .is_empty(),
        "disabled key must not enter the model chain because of missing tickets"
    );
    let collector = super::super::codex_turn_state::refresh_provider(
        &state,
        Arc::new(llm_access_core::store::EmptyAdminProxyStore),
    );
    assert!(
        collector.urgent_tasks().is_empty(),
        "default collector must schedule no urgent probes"
    );
    assert!(
        collector
            .list_tasks()
            .await
            .expect("valid turn-state opt-in fixture")
            .is_empty(),
        "default collector must schedule no probes"
    );
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
    upstream_task.abort();
    server.abort();
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize upstream environment")]
async fn protocol_terminal_errors_do_not_enter_the_model_fallback_chain() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK.lock().expect("environment");
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    for (code, status) in [("invalid_prompt", 400), ("flex_unavailable", 503)] {
        for (stream, partial) in [(false, false), (true, false), (true, true)] {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let upstream = Router::new().route(
                "/v1/responses",
                post(move || {
                    seen.fetch_add(1, Ordering::SeqCst);
                    async move {
                        let error = json!({"code":code,"message":"server overloaded"});
                        if stream {
                            let prefix = if partial {
                                format!("data: {}\n\ndata: {}\n\n",
                                    json!({"type":"response.created","response":{"id":"resp_terminal","status":"in_progress"}}),
                                    json!({"type":"response.output_text.delta","response_id":"resp_terminal","output_index":0,"content_index":0,"delta":"partial output"}))
                            } else { String::new() };
                            (
                                [(header::CONTENT_TYPE, "text/event-stream")],
                                format!(
                                    "{prefix}data: {}\n\n",
                                    json!({"type":"response.failed","response":{"error":error}})
                                ),
                            )
                                .into_response()
                        } else {
                            (
                                StatusCode::from_u16(status).expect("status"),
                                Json(json!({"error":error})),
                            )
                                .into_response()
                        }
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("listen");
            std::env::set_var(
                "CODEX_UPSTREAM_BASE_URL",
                format!("http://{}", listener.local_addr().expect("address")),
            );
            let upstream_task =
                tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
            let fixture = TargetFixture {
                first_status: 200,
                ..Default::default()
            };
            let fallback_calls = fixture.calls.clone();
            let (mut state, store, server) = setup(fixture).await;
            state.route_store = Arc::new(StaticMultiCodexRouteStore {
                codex_routes: vec![
                    codex_route_for_account("terminal", "token"),
                    codex_route_for_account("unused", "token-b"),
                ],
                kiro_route: static_kiro_route(),
            });
            let (actual, body) = invoke(state, "/v1/responses", stream, "hello").await;
            assert_eq!(actual.as_u16(), if partial { 200 } else { status }, "{code}: {body}");
            assert!(body.contains(code), "{body}");
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert!(fallback_calls.lock().expect("calls").is_empty());
            wait_for_usage_event_count(store.as_ref(), 1).await;
            assert!(store
                .moderation_records
                .lock()
                .expect("moderation")
                .is_empty());
            upstream_task.abort();
            server.abort();
        }
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
}
