#[cfg(feature = "cursor-providers")]
mod grok;
mod kiro;

use llm_access_core::{
    store::{CodexFallbackConfig, ModerationFallbackTarget},
    usage::MODERATION_FALLBACK_TRIGGER_HEADER,
};
use serde_json::Value;

use super::*;

#[derive(Clone, Default)]
struct TargetFixture {
    calls: Arc<Mutex<Vec<(HeaderMap, serde_json::Value)>>>,
    first_status: u16,
    first_error: Option<String>,
    second_status: u16,
    malformed_review: bool,
    first_stream_error: u16,
    unsupported_tools: bool,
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
    if fixture.unsupported_tools {
        return llm_access_managed_protocol::anthropic::error::request_conversion_error(
            llm_access_managed_protocol::openai::responses_to_messages(&body)
                .expect_err("unsupported tool"),
        );
    }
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
async fn unsupported_tool_fallbacks_preserve_native_failure_and_request_usage() {
    for stream in [false, true] {
        let fixture = TargetFixture {
            unsupported_tools: true,
            ..Default::default()
        };
        let calls = fixture.calls.clone();
        let (state, store, server) = setup(fixture).await;
        let (parts, body) = request("/v1/responses", stream, "draw a square").into_parts();
        let mut body: Value =
            serde_json::from_slice(&to_bytes(body, 1024 * 1024).await.expect("body"))
                .expect("JSON");
        body["tools"] = json!([{"type":"image_generation"}]);
        let response = super::super::provider_entry(
            state,
            Request::from_parts(parts, Body::from(body.to_string())),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let response_body = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("response body");
        assert!(!String::from_utf8_lossy(&response_body).contains("unsupported Responses tool"));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if store
                    .usage_events
                    .lock()
                    .expect("events")
                    .iter()
                    .any(|event| {
                        event
                            .routing_diagnostics_json
                            .as_deref()
                            .is_some_and(|diag| diag.contains("fallback_compatibility_failure"))
                    })
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("root usage recorded");
        let events = store.usage_events.lock().expect("events");
        let root = events
            .iter()
            .find(|event| {
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .is_some_and(|diag| diag.contains("fallback_compatibility_failure"))
            })
            .expect("root event");
        assert_eq!(root.status_code, 503);
        assert!(!root
            .error_message
            .as_deref()
            .unwrap_or_default()
            .contains("unsupported Responses tool"));
        let diagnostics: Value = serde_json::from_str(
            root.routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        let attempts = diagnostics["codex_request_chain"]["attempts"]
            .as_array()
            .expect("attempts");
        assert!(attempts.iter().any(|attempt| attempt["status_code"] == 503));
        assert_eq!(
            attempts
                .iter()
                .filter(|attempt| attempt["error_class"] == "fallback_unsupported_capability")
                .count(),
            2
        );
        assert_eq!(calls.lock().expect("calls").len(), 2);
        server.abort();
    }
}


#[tokio::test]
async fn source_reasoning_mode_survives_pool_fallback_and_ignores_public_override_headers() {
    use llm_access_core::store::KeyReasoningMode;
    for mode in [
        KeyReasoningMode::Default,
        KeyReasoningMode::Passthrough,
        KeyReasoningMode::Force,
        KeyReasoningMode::Cap,
    ] {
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
            super::assert_public_response_model(&body, false, "gpt-5.5");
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
            assert_eq!(
                last.mapped_model.as_deref(),
                Some(if first_status == 200 { "grok-4.7" } else { "gemini-3.8-flash-tiered" })
            );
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
            super::assert_public_response_model(&body, true, "gpt-5.5");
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
        request.headers_mut().insert(
            "session-id",
            "toggle-session"
                .parse()
                .expect("valid protocol regression fixture"),
        );
        request.headers_mut().insert(
            "thread-id",
            "toggle-session"
                .parse()
                .expect("valid protocol regression fixture"),
        );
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
async fn codex_stream_failure_after_live_output_never_retries_or_falls_back() {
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
                .expect("terminal error completes")
            {
                wire.push_str(&String::from_utf8_lossy(&chunk.expect("stream body")));
            }
            assert_eq!(
                primary_calls.load(Ordering::SeqCst),
                primary_attempts,
                "output commits the primary account even for retryable errors"
            );
            assert!(calls.lock().expect("calls").is_empty(), "{endpoint}: {code}: {wire}");
            assert!(!wire.contains("hello"), "{wire}");
            assert!(wire.contains("mid-stream failure"), "{wire}");
            assert!(
                !wire.contains("response.completed") && !wire.contains("message_stop"),
                "{wire}"
            );
            drop(stream);
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("events");
            assert_eq!(events.len(), 1);
            let attempts = request_attempts(&events[0]);
            assert_eq!(attempts.len(), primary_attempts);
            assert_eq!(
                attempts
                    .iter()
                    .filter(|event| event["status_code"].as_i64().expect("status") >= 400)
                    .count(),
                primary_attempts
            );
            assert!(events[0].status_code >= 400);
            assert_eq!(events[0].stream.stream_completed_cleanly, Some(false));
            assert!(events[0]
                .error_message
                .as_deref()
                .is_some_and(|s| s.contains("mid-stream failure")));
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
async fn codex_pool_advances_on_forbidden_or_transient_errors_but_exhausts_unauthorized() {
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
        let next_layer = request_error || matches!(code, 403 | 429 | 502 | 503);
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
        if matches!(code, 403 | 429 | 502 | 503) {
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
#[allow(clippy::await_holding_lock, reason = "serialize upstream environment")]
async fn codex_forbidden_policy_body_falls_back_without_banning_same_session() {
    let _guard = crate::CODEX_UPSTREAM_ENV_LOCK.lock().expect("environment");
    let previous = std::env::var("CODEX_UPSTREAM_BASE_URL").ok();
    for code in ["permission_denied", "policy_violation", "cyber_policy"] {
        let native_calls = Arc::new(AtomicUsize::new(0));
        let seen = native_calls.clone();
        let upstream = Router::new().route(
            "/v1/responses",
            post(move || {
                seen.fetch_add(1, Ordering::SeqCst);
                async move {
                    (
                        StatusCode::FORBIDDEN,
                        Json(json!({"error":{
                            "code":code,"message":"Forbidden by upstream policy"
                        }})),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        std::env::set_var(
            "CODEX_UPSTREAM_BASE_URL",
            format!("http://{}", listener.local_addr().expect("address")),
        );
        let upstream_task = tokio::spawn(async move {
            axum::serve(listener, upstream).await.expect("serve");
        });
        for terminal in [200, 403] {
            for stream in [false, true] {
                native_calls.store(0, Ordering::SeqCst);
                let fixture = TargetFixture {
                    first_status: terminal,
                    second_status: terminal,
                    ..Default::default()
                };
                let fallback_calls = fixture.calls.clone();
                let (mut state, store, server) = setup(fixture).await;
                let mut route = codex_route_for_account("primary", "token");
                route.codex_strict_session_rejection_enabled = true;
                state.route_store = Arc::new(StaticRouteStore {
                    codex_route: route,
                    kiro_route: static_kiro_route(),
                });
                for _ in 0..2 {
                    let (status, body) =
                        invoke(state.clone(), "/v1/responses", stream, "hello").await;
                    assert_eq!(status.as_u16(), terminal, "{code}: {body}");
                }
                assert_eq!(native_calls.load(Ordering::SeqCst), 2, "both requests reach upstream");
                assert_eq!(
                    fallback_calls.lock().expect("calls").len(),
                    if terminal == 200 { 2 } else { 4 }
                );
                wait_for_usage_event_count(&store, 2).await;
                let events = store.usage_events.lock().expect("usage");
                assert_eq!(events.len(), 2);
                for event in events.iter() {
                    assert!(!event.session_blocked);
                    assert_eq!(request_attempts(event)[0]["status_code"], 403);
                }
                assert!(store.moderation_records.lock().expect("bans").is_empty());
                server.abort();
            }
        }
        upstream_task.abort();
    }
    match previous {
        Some(value) => std::env::set_var("CODEX_UPSTREAM_BASE_URL", value),
        None => std::env::remove_var("CODEX_UPSTREAM_BASE_URL"),
    }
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

#[tokio::test]
async fn automatic_fallback_rejects_upstream_bound_history_before_target_http() {
    for extra in [
        json!({"previous_response_id":"resp_remote"}),
        json!({"conversation":"conv_remote"}),
        json!({"prompt":{"id":"pmpt_remote"}}),
        json!({"input":[{"type":"item_reference","id":"msg_remote"}]}),
        json!({"input":[{"role":"user","content":[{"type":"input_file","file_id":"file_remote"}]}]}),
    ] {
        let fixture = TargetFixture::default();
        let calls = fixture.calls.clone();
        let (state, store, task) = setup(fixture).await;
        let (parts, _) = request("/v1/responses", false, "hello").into_parts();
        let mut body = json!({"model":"gpt-5.5","input":[{"role":"user","content":"hello"}]});
        body.as_object_mut()
            .expect("valid replay fixture")
            .extend(extra.as_object().expect("valid replay fixture").clone());
        let response = super::super::provider_entry(
            state,
            Request::from_parts(parts, Body::from(body.to_string())),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{extra}");
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("valid replay fixture");
        assert!(calls.lock().expect("valid replay fixture").is_empty());
        wait_for_usage_event_count(&store, 1).await;
        assert_eq!(
            store
                .usage_events
                .lock()
                .expect("valid replay fixture")
                .len(),
            1
        );
        task.abort();
    }
}
