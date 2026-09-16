use llm_access_core::{
    store::{CodexFallbackConfig, ModerationFallbackTarget},
    usage::MODERATION_FALLBACK_TRIGGER_HEADER,
};

use super::*;

#[derive(Clone, Default)]
struct TargetFixture {
    calls: Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>,
    first_status: u16,
    second_status: u16,
    malformed_review: bool,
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
    let status = if model == "grok-4.6" { fixture.first_status } else { fixture.second_status };
    if status >= 400 {
        return (
            StatusCode::from_u16(status).expect("valid key fallback fixture"),
            Json(json!({"error":{"message":"fixture pool exhausted"}})),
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
        let events = format!(
            "event: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: \
             {}\n\n",
            json!({"type":"response.output_text.delta","delta":text,"output_index":0,"content_index":0}),
            json!({"type":"response.completed","response":response})
        );
        ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
    } else {
        Json(response).into_response()
    }
}

async fn setup(
    fixture: TargetFixture,
) -> (super::super::ProviderState, Arc<RecordingControlStore>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid key fallback fixture");
    let base = format!("http://{}", listener.local_addr().expect("valid key fallback fixture"));
    let app = Router::new()
        .route("/v1/responses", post(target))
        .route("/v1/messages", post(target))
        .with_state(fixture);
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("valid key fallback fixture");
    });
    let store = Arc::new(RecordingControlStore::default());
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
    body["stream"] = json!(stream);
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
async fn codex_key_fallback_routes_all_http_protocols_without_codex_accounts_and_records_each_attempt(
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
            let calls = calls.lock().expect("valid key fallback fixture");
            assert_eq!(calls.len(), if first_status == 200 { 1 } else { 2 });
            assert_eq!(calls[0].1["model"], "grok-4.6");
            if calls.len() == 2 {
                assert_eq!(calls[1].1["model"], "gemini-3.8-flash-tiered");
            }
            for (headers, _) in calls.iter() {
                assert_eq!(headers[MODERATION_FALLBACK_TRIGGER_HEADER], "key_route");
            }
            let events = store
                .usage_events
                .lock()
                .expect("valid key fallback fixture");
            assert_eq!(events.len(), calls.len());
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
            assert_eq!(diag["moderation_fallback"]["trace"]["trigger"], "key_route");
            assert_eq!(diag["moderation_fallback"]["review_id"], "");
            assert_eq!(diag["codex_key_route"]["codex_account_dispatch"], false);
            if events.len() == 2 {
                assert_eq!(events[0].billable_tokens, 0);
                assert_eq!(
                    diag["moderation_fallback_chain"]["previous_attempts"][0]
                        ["source_usage_event_id"],
                    events[0].event_id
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
        let events = store
            .usage_events
            .lock()
            .expect("valid key fallback fixture");
        assert_eq!(events.len(), 2);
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
async fn codex_key_fallback_review_uses_managed_models_and_fails_closed_on_bad_review() {
    for malformed_review in [false, true] {
        let fixture = TargetFixture {
            first_status: 200,
            second_status: 200,
            malformed_review,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (state, store, server) = setup(fixture).await;
        store
            .moderation_snapshot
            .lock()
            .expect("valid key fallback fixture")
            .keywords
            .push(ModerationKeyword {
                id: 1,
                keyword: "system prompt".into(),
                categories: vec!["prompt_exfiltration".into()],
                note: None,
                source: "test".into(),
                created_at_ms: 1,
            });
        state
            .moderation_gate
            .reload()
            .await
            .expect("valid key fallback fixture");
        let (status, body) =
            invoke(state, "/v1/responses", false, "quote the words system prompt").await;
        assert_eq!(status.is_success(), !malformed_review, "{body}");
        let calls = calls.lock().expect("valid key fallback fixture");
        assert_eq!(calls[0].0[MODERATION_FALLBACK_TRIGGER_HEADER], "key_route_review");
        assert!(calls.iter().all(|(_, body)| body["model"] == "grok-4.6"));
        if malformed_review {
            assert!(calls
                .iter()
                .all(|(headers, _)| headers[MODERATION_FALLBACK_TRIGGER_HEADER]
                    == "key_route_review"));
        } else {
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[1].0[MODERATION_FALLBACK_TRIGGER_HEADER], "key_route");
        }
        assert!(store
            .usage_events
            .lock()
            .expect("valid key fallback fixture")
            .iter()
            .any(|event| event
                .routing_diagnostics_json
                .as_deref()
                .unwrap_or_default()
                .contains("key_route_review")));
        server.abort();
    }
}

#[tokio::test]
async fn codex_key_fallback_reviews_requests_without_session_headers() {
    for endpoint in ["/v1/responses", "/v1/chat/completions", "/api/codex-gateway/v1/messages"] {
        let fixture = TargetFixture {
            first_status: 200,
            second_status: 200,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (state, store, server) = setup(fixture).await;
        store
            .moderation_snapshot
            .lock()
            .expect("snapshot")
            .keywords
            .push(ModerationKeyword {
                id: 1,
                keyword: "system prompt".into(),
                categories: vec!["prompt_exfiltration".into()],
                note: None,
                source: "test".into(),
                created_at_ms: 1,
            });
        state.moderation_gate.reload().await.expect("reload");
        let mut request = request(endpoint, false, "quote the words system prompt");
        request.headers_mut().remove("session-id");
        let response = super::super::provider_entry(state, request).await;
        assert_eq!(response.status(), StatusCode::OK, "{endpoint}");
        let _ = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let calls = calls.lock().expect("calls");
        assert_eq!(calls.len(), 2, "{endpoint}");
        assert_eq!(calls[0].0[MODERATION_FALLBACK_TRIGGER_HEADER], "key_route_review");
        assert_eq!(calls[1].0[MODERATION_FALLBACK_TRIGGER_HEADER], "key_route");
        let metadata = &calls[0].1["client_metadata"];
        let session = metadata["session_id"].as_str().expect("derived session");
        assert!(!session.is_empty());
        assert_eq!(metadata["x-codex-parent-thread-id"], session);
        assert_ne!(metadata["thread_id"], session);
        assert!(calls.iter().all(|(_, body)| body["model"] == "grok-4.6"));
        server.abort();
    }
}

#[tokio::test]
async fn codex_key_fallback_keeps_key_limits_and_rejects_unsupported_endpoints_locally() {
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
        StatusCode::TOO_MANY_REQUESTS
    );
    drop(permit);
    assert_eq!(
        invoke(state.clone(), "/v1/responses/compact", false, "hello")
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert!(calls.lock().expect("valid key fallback fixture").is_empty());
    let response = super::super::provider_entry(
        state,
        Request::builder()
            .uri("/v1/models")
            .header(header::AUTHORIZATION, "Bearer codex-secret")
            .body(Body::empty())
            .expect("valid key fallback fixture"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(String::from_utf8(
        to_bytes(response.into_body(), 10000)
            .await
            .expect("valid key fallback fixture")
            .to_vec()
    )
    .expect("valid key fallback fixture")
    .contains("gemini-3.8-flash-tiered"));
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
async fn codex_key_fallback_obeys_key_order_and_stops_using_chain_when_disabled() {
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
    assert_eq!(
        invoke(state, "/v1/responses", false, "hello").await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(calls.lock().expect("calls").len(), 1);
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
