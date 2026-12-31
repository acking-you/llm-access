use super::*;

const SESSION: &str = "0dec2a26-4426-4e0a-beb1-d2e8e6fa060d";

fn ping(path: &str, stream: bool, secret: &str) -> Request<Body> {
    let mut payload = json!({"model":"claude-sonnet-5-6","stream":stream});
    if path.ends_with("/responses") {
        payload["input"] = if stream {
            json!([{"role":"user","type":"message","content":[{"type":"input_text","text":"PING"}]}])
        } else {
            json!("ping")
        };
        payload["max_output_tokens"] = json!(8);
    } else {
        payload["messages"] = json!([{"role":"user","content":if stream {json!([{"type":"text","text":"  Ping\n"}])} else {json!("ping")}}]);
        payload["max_tokens"] = json!(8);
    }
    Request::builder()
        .method("POST")
        .uri(path)
        .header("x-api-key", secret)
        .header("x-session-id", SESSION)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .expect("request")
}

#[tokio::test]
async fn unknown_responses_cannot_use_a_spoofed_client_or_ban_the_next_request() {
    let store = Arc::new(RecordingControlStore::default());
    let mut state =
        super::super::ProviderState::new(store.clone(), Arc::new(EmptyProviderRouteStore));
    state.block_unknown_with_system = true;
    let path = "/v1/responses";
    let mut request = ping(path, true, "valid-secret");
    request
        .headers_mut()
        .insert(header::USER_AGENT, "claude-cli/1.2.3".parse().expect("header"));
    *request.body_mut() = Body::from(json!({
        "model":"claude-sonnet-5-6", "stream":true, "input":"ping", "instructions":"Keep this private",
        "tools":[{"type":"function","name":"custom_fixture","parameters":{"type":"object","properties":{}}}]
    }).to_string());
    let response = super::super::provider_entry(state.clone(), request).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let id = response.headers()["x-llm-usage-id"].clone();
    let bytes = to_bytes(response.into_body(), 8192)
        .await
        .expect("bounded error");
    let error: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(error["error"]["code"], "unknown_harness_with_system");
    assert!(!error.to_string().contains("Keep this private"));
    let next = super::super::provider_entry(state, ping(path, false, "valid-secret")).await;
    assert_eq!(next.status(), StatusCode::OK);
    let _ = to_bytes(next.into_body(), 8192).await.expect("local ping");
    wait_for_usage_event_count(&store, 2).await;
    let events = store.usage_events.lock().expect("usage");
    assert_eq!(events.len(), 2);
    let denied = events
        .iter()
        .find(|event| event.event_id == id.to_str().expect("ascii"))
        .expect("denied");
    assert_eq!(denied.error_class.as_deref(), Some(crate::harness_gate::CODE));
    assert!(!denied.session_blocked);
    let meta: serde_json::Value =
        serde_json::from_str(denied.routing_diagnostics_json.as_deref().expect("stored"))
            .expect("json");
    assert_eq!(meta["harness"]["unknown_policy"], json!({"source":"instructions","blocked":true}));
    assert!(store.moderation_records.lock().expect("records").is_empty());
}

#[tokio::test]
async fn local_probe_needs_no_route_and_bills_nothing_in_both_protocols() {
    let store = Arc::new(RecordingControlStore::default());
    store
        .kiro_thinking_guard_enabled
        .store(true, Ordering::SeqCst);
    let state = super::super::ProviderState::new(store.clone(), Arc::new(EmptyProviderRouteStore));
    let mut total = 0;
    for path in ["/api/kiro-gateway/v1/messages", "/cc/v1/messages", "/v1/responses"] {
        for stream in [false, true] {
            let response =
                super::super::provider_entry(state.clone(), ping(path, stream, "valid-secret"))
                    .await;
            let status = response.status();
            let headers = response.headers().clone();
            let bytes = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            let s = std::str::from_utf8(&bytes).expect("UTF-8");
            assert_eq!(status, StatusCode::OK, "{path}: {s}");
            assert_eq!(headers["x-llm-access-local"], "ping");
            let responses = path.ends_with("/responses");
            if stream {
                assert!(headers["content-type"]
                    .to_str()
                    .expect("content-type header")
                    .starts_with("text/event-stream"));
                let frames: Vec<serde_json::Value> = s
                    .lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .filter_map(|raw| serde_json::from_str(raw).ok())
                    .collect();
                if responses {
                    assert!(frames.iter().any(|f| f["type"] == "response.completed"), "{s}");
                    assert_eq!(
                        frames
                            .iter()
                            .filter(|f| f["type"] == "response.output_text.delta"
                                && f["delta"] == "pong")
                            .count(),
                        1
                    );
                } else {
                    assert_eq!(frames.len(), 6);
                    assert_eq!(frames[2]["delta"]["text"], "pong");
                    assert_eq!(frames[5]["type"], "message_stop");
                }
            } else {
                let obj: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
                assert_eq!(obj["model"], "claude-sonnet-5-6");
                let pointer =
                    if responses { "/output/0/content/0/text" } else { "/content/0/text" };
                assert_eq!(obj.pointer(pointer), Some(&json!("pong")), "{s}");
                assert_eq!(obj["usage"]["input_tokens"], 0, "{s}");
                assert_eq!(obj["usage"]["output_tokens"], 0);
            }
            total += 1;
            wait_for_usage_event_count(&store, total).await;
            let events = store.usage_events.lock().expect("usage fixture");
            assert_eq!(events.len(), total);
            let ev = events.last().expect("ping usage present");
            assert_eq!(ev.event_id, headers["x-llm-usage-id"].to_str().expect("usage id header"));
            assert_eq!(
                ev.endpoint,
                if responses {
                    "/v1/responses"
                } else if path.starts_with("/cc/") {
                    "/cc/v1/messages"
                } else {
                    "/v1/messages"
                }
            );
            assert_eq!(ev.model.as_deref(), Some("claude-sonnet-5-6"));
            assert_eq!(ev.credit_usage.as_deref(), Some("0"));
            assert_eq!(
                (
                    ev.input_uncached_tokens,
                    ev.input_cached_tokens,
                    ev.output_tokens,
                    ev.billable_tokens
                ),
                (0, 0, 0, 0)
            );
            assert!(ev.account_name.is_none() && !ev.usage_missing && !ev.credit_usage_missing);
            assert!(ev.client_request_body_json.is_none());
            let d: serde_json::Value = serde_json::from_str(
                ev.routing_diagnostics_json
                    .as_deref()
                    .expect("local diagnostics"),
            )
            .expect("valid diagnostics");
            assert_eq!(d["local_ping"]["upstream_called"], false);
            assert_eq!(d["protocol_attempts"], json!([]));
        }
    }
}

#[tokio::test]
async fn local_probe_exact_ok_handles_plain_and_wrapped_health_checks_without_a_model() {
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(store.clone(), Arc::new(EmptyProviderRouteStore));
    let mut total = 0;
    for path in ["/v1/messages", "/v1/responses"] {
        for stream in [true, false] {
            let responses = path.ends_with("/responses");
            let prompt = "Reply with exactly: OK";
            let system = "Respond with only OK to the health check.";
            let mut input = json!({"model":"claude-sonnet-5-6","stream":stream});
            if responses {
                input["input"] = json!(prompt);
                input["max_output_tokens"] = json!(8);
                if stream {
                    input["instructions"] = json!(system);
                }
            } else {
                input["max_tokens"] = json!(8);
                input["messages"] =
                    json!([{"role":"user","content":[{"type":"text","text":prompt}]}]);
                if stream {
                    input["system"] = json!(system);
                }
            }
            let mut request = ping(path, stream, "valid-secret");
            *request.body_mut() = Body::from(input.to_string());
            let response = super::super::provider_entry(state.clone(), request).await;
            let status = response.status();
            let headers = response.headers().clone();
            let bytes = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            let s = std::str::from_utf8(&bytes).expect("UTF-8");
            assert_eq!(status, StatusCode::OK, "{path} {s}");
            assert_eq!(headers["x-llm-access-local"], "ping");
            if stream {
                let fragments: Vec<_> = s
                    .lines()
                    .filter_map(|l| l.strip_prefix("data: "))
                    .filter_map(|data| serde_json::from_str::<serde_json::Value>(data).ok())
                    .filter_map(|v| {
                        if responses && v["type"] == "response.output_text.delta" {
                            Some(v["delta"].clone())
                        } else if !responses && v["type"] == "content_block_delta" {
                            Some(v["delta"]["text"].clone())
                        } else {
                            None
                        }
                    })
                    .collect();
                assert_eq!(fragments, [json!("OK")]);
            } else {
                let obj: serde_json::Value = serde_json::from_slice(&bytes).expect("body");
                let at = if responses { "/output/0/content/0/text" } else { "/content/0/text" };
                assert_eq!(obj.pointer(at), Some(&json!("OK")));
            }
            total += 1;
            wait_for_usage_event_count(&store, total).await;
            let saved = store.usage_events.lock().expect("usage");
            let event = saved.last().expect("event");
            assert!(event.account_name.is_none());
            assert_eq!(event.billable_tokens, 0);
            let d: serde_json::Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("gateway diagnostics"),
            )
            .expect("valid diagnostics");
            assert_eq!(d["local_ping"]["kind"], "exact_ok");
            assert_eq!(d["local_ping"]["upstream_called"], false);
            assert_eq!(d["protocol_attempts"], json!([]));
        }
    }
}

#[tokio::test]
async fn local_probe_keeps_auth_key_limits_and_existing_session_bans() {
    let store = Arc::new(RecordingControlStore::default());
    let mut state =
        super::super::ProviderState::new(store.clone(), Arc::new(EmptyProviderRouteStore));
    let request = |secret: &str| ping("/v1/messages", false, secret);
    let invalid = super::super::provider_entry(state.clone(), request("invalid")).await;
    assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);
    let key = store
        .authenticate_bearer_secret("valid-secret")
        .await
        .expect("test store")
        .expect("fixture key");
    let permit =
        super::super::limiter::try_acquire_key_permit(&state.request_limiter, &key, Some(1), None)
            .expect("first permit");
    let limited = super::super::provider_entry(state.clone(), request("valid-secret")).await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    drop(permit);
    store
        .moderation_snapshot
        .lock()
        .expect("moderation fixture")
        .banned_sessions
        .push(llm_access_core::store::ModerationBannedSessionRef {
            session_key: crate::moderation::moderation_session_key("kiro", &key.key_id, SESSION),
            hit_key: "review-id".into(),
            review_confirmed: true,
        });
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("gate");
    state.set_moderation_gate(gate);
    let blocked = super::super::provider_entry(state, request("valid-secret")).await;
    assert_eq!(blocked.status(), StatusCode::FORBIDDEN);
    assert!(!blocked.headers().contains_key("x-llm-access-local"));
    assert!(store
        .usage_events
        .lock()
        .expect("usage fixture")
        .iter()
        .any(|ev| ev.session_blocked && ev.account_name.is_none()));
}
