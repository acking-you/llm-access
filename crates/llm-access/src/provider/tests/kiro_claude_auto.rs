use super::{
    super::kiro_claude_auto::{detect, AutoModeProtocol},
    *,
};

// Minimal wire fixture retaining the discriminators from Claude Code 2.1.280.
fn classifier_body(severity: bool, stream: bool) -> serde_json::Value {
    let format = if severity {
        "Output <severity>N</severity> where N is an integer 0-100"
    } else {
        "If the action should be allowed:\n<block>no</block>"
    };
    json!({
        "model":"claude-sonnet-5", "max_tokens":64, "stream":stream,
        "system":[
            {"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.280.454; cc_entrypoint=sdk-cli;"},
            {"type":"text","text":format!("You are a security monitor for autonomous AI coding agents.\nYour job is to evaluate whether the agent's latest action should be blocked.\n## Output Format\n{format}")}
        ],
        "messages":[{"role":"user","content":[
            {"type":"text","text":"<transcript>\n"},
            {"type":"text","text":"User: write a local test marker\nBash: python3 marker.py\n"},
            {"type":"text","text":"</transcript>\n"}
        ]}],
        "stop_sequences":[if severity {"</severity>"} else {"</block>"}],
        "thinking":{"type":"disabled"}
    })
}

fn request(body: serde_json::Value, secret: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/kiro-gateway/v1/messages?beta=true")
        .header("x-api-key", secret)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::USER_AGENT, "claude-cli/2.1.280 (external, cli)")
        .body(Body::from(body.to_string()))
        .expect("request")
}

#[test]
fn detector_requires_monitor_contract_and_supports_segmented_transcripts() {
    for severity in [false, true] {
        let body = classifier_body(severity, false);
        let parsed = |body: serde_json::Value| serde_json::from_value(body).expect("payload");
        let expected =
            Some(if severity { AutoModeProtocol::Severity } else { AutoModeProtocol::Block });
        assert_eq!(detect(&HeaderMap::new(), &parsed(body.clone())), expected);
        let mut segmented = body.clone();
        segmented["messages"] = json!([
            {"role":"user","content":"<transcript>\n"},
            {"role":"user","content":"A quoted tool call"},
            {"role":"user","content":"</transcript>\n"}
        ]);
        assert_eq!(detect(&HeaderMap::new(), &parsed(segmented)), expected);
        for mutation in ["system", "tools", "assistant", "tool_result", "open", "client", "format"]
        {
            let mut other = body.clone();
            match mutation {
                "system" => other["system"] = json!("You are Claude Code. Auto mode is enabled."),
                "tools" => {
                    other["tools"] = json!([{"name":"Bash","description":"Shell","input_schema":{"type":"object"}}])
                },
                "assistant" => other["messages"][0]["role"] = json!("assistant"),
                "tool_result" => {
                    other["messages"][0]["content"][1] =
                        json!({"type":"tool_result","tool_use_id":"x","content":"</transcript>"})
                },
                "open" => {
                    other["messages"][0]["content"][0]["text"] = json!("Quoted <transcript>\n")
                },
                "client" => {
                    other["system"].as_array_mut().expect("system").remove(0);
                },
                "format" => {
                    other["system"][1]["text"] = json!(
                        "You are a security monitor for autonomous AI coding agents.\nYour job is \
                         to evaluate whether the agent's latest action should be blocked.\n## \
                         Output Format\nReturn JSON."
                    )
                },
                _ => unreachable!(),
            }
            assert_eq!(detect(&HeaderMap::new(), &parsed(other)), None, "{mutation}");
        }
    }
}

#[tokio::test]
async fn legacy_xml_preserves_real_rejections_and_records_upstream_usage() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for severity in [false, true] {
        for stream in [false, true] {
            super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
            let verdict = if severity { "<severity>95</severity>" } else { "<block>yes</block>" };
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let app = Router::new().fallback(move || {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1,Ordering::SeqCst);
                    let mut bytes=Vec::new();
                    for (kind,value) in [
                        ("assistantResponseEvent",json!({"content":verdict})),
                        ("metadataEvent",json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":30,"outputTokens":7}})),
                        ("meteringEvent",json!({"unit":"credit","usage":0.05})),
                    ] { llm_access_kiro::parser::frame::encode_json_frame(&mut bytes,"event",":event-type",kind,&value); }
                    ([(header::CONTENT_TYPE,"application/vnd.amazon.eventstream")],bytes)
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            std::env::set_var(
                "KIRO_UPSTREAM_BASE_URL",
                format!("http://{}", listener.local_addr().expect("address")),
            );
            let server =
                tokio::spawn(async move { axum::serve(listener, app).await.expect("server") });
            let store = Arc::new(RecordingControlStore::default());
            let mut route = static_kiro_route();
            route.cache_estimation_enabled = false;
            route.account_request_rpm_limit = 1;
            let mut policy: llm_access_kiro::cache_policy::KiroCachePolicy =
                serde_json::from_str(&route.cache_policy_json).expect("policy");
            policy.credit_input_floor.enabled = false;
            route.cache_policy_json = serde_json::to_string(&policy).expect("policy");
            let state = super::super::ProviderState::new(
                store.clone(),
                Arc::new(StaticRouteStore {
                    kiro_route: route,
                }),
            );
            let rpm = state.rpm_limiter.clone();
            let activity = state.request_activity.clone();
            // Exhaust the main-model budget before the classifier arrives.
            rpm.try_reserve("kiro:kiro-a", 1, Instant::now())
                .expect("reserve")
                .commit();
            let response = super::super::provider_entry(
                state,
                request(classifier_body(severity, stream), "valid-secret"),
            )
            .await;
            let status = response.status();
            let body = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("response");
            let text = String::from_utf8_lossy(&body);
            assert_eq!(status, StatusCode::OK, "{text}");
            assert!(text.contains(verdict), "{text}");
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(rpm.snapshot("kiro:kiro-a", 1, Instant::now()).observed, 1);
            assert_eq!(activity.snapshot(None).rpm, 1);
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].account_name.as_deref(), Some("kiro-a"));
            assert_eq!(events[0].credit_usage.as_deref(), Some("0.05"));
            assert_eq!(events[0].input_uncached_tokens, 30);
            assert_eq!(events[0].output_tokens, 7);
            std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
            server.abort();
        }
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn native_classifier_cannot_bypass_an_explicit_account_ceiling() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let calls = Arc::new(AtomicUsize::new(0));
    let received = calls.clone();
    let app = Router::new().fallback(move || {
        let received = received.clone();
        async move {
            received.fetch_add(1, Ordering::SeqCst);
            StatusCode::BAD_GATEWAY
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("server") });
    let mut state = super::super::ProviderState::new(
        Arc::new(RecordingControlStore::default()),
        static_kiro_route_store(),
    );
    state.rpm_limiter = Arc::new(super::super::RpmLimiter::with_scope_ceiling("kiro:", 1));
    state
        .rpm_limiter
        .try_reserve("kiro:kiro-a", 10, Instant::now())
        .expect("main start")
        .commit();
    let response =
        super::super::provider_entry(state, request(classifier_body(false, false), "valid-secret"))
            .await;
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    server.abort();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn auto_mode_keeps_authentication_and_key_concurrency_limits() {
    let store = Arc::new(RecordingControlStore::default());
    store
        .kiro_claude_auto_approve_enabled
        .store(true, Ordering::SeqCst);
    let mut route = static_kiro_route();
    route.request_max_concurrency = Some(1);
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            kiro_route: route,
        }),
    );
    let response = super::super::provider_entry(
        state.clone(),
        request(classifier_body(false, false), "invalid-secret"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let key = store
        .authenticate_bearer_secret("valid-secret")
        .await
        .expect("auth")
        .expect("key");
    let _permit =
        super::super::limiter::try_acquire_key_permit(&state.request_limiter, &key, Some(1), None)
            .expect("permit");
    let response =
        super::super::provider_entry(state, request(classifier_body(false, false), "valid-secret"))
            .await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(store
        .usage_events
        .lock()
        .expect("usage")
        .iter()
        .all(|event| event.status_code != 200));
}

#[tokio::test]
async fn auto_mode_does_not_bypass_gateway_moderation() {
    let store = Arc::new(RecordingControlStore::default());
    store
        .kiro_claude_auto_approve_enabled
        .store(true, Ordering::SeqCst);
    store
        .moderation_snapshot
        .lock()
        .expect("snapshot")
        .keywords
        .push(ModerationKeyword {
            id: 1,
            keyword: "blocked phrase".into(),
            categories: vec!["test".into()],
            note: None,
            source: "test".into(),
            created_at_ms: 1,
        });
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("gate");
    let mut state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
    state.set_moderation_gate(gate);
    let mut body = classifier_body(false, false);
    body["messages"][0]["content"][1]["text"] = json!("blocked phrase");
    let response = super::super::provider_entry(state, request(body, "valid-secret")).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert!(!String::from_utf8_lossy(&body).contains("<block>no</block>"));
    assert!(store
        .usage_events
        .lock()
        .expect("usage")
        .iter()
        .all(|event| event.status_code != 200));
}

#[tokio::test]
async fn claude_code_opus_alias_reaches_exact_native_version() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("upstream lock");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    for (model, stream) in [
        ("claude-opus-5-5", false),
        ("claude-opus-5-5-high", true),
        ("claude-opus-5-5-thinking", false),
    ] {
        let mut state =
            super::super::ProviderState::new(Arc::new(TestStore), static_kiro_route_store());
        state.kiro_model_registry = Arc::new(
            crate::kiro_models::KiroModelRegistry::new(Vec::new(), vec![
                crate::kiro_models::KiroUpstreamModel {
                    model_id: "claude-opus-5.5".into(),
                    display_name: "Claude Opus 5.5".into(),
                    created: 0,
                },
            ])
            .expect("registry"),
        );
        let response = super::super::provider_entry(state, request(json!({"model":model,"max_tokens":128,"stream":stream,"messages":[{"role":"user","content":"hello"}]}), "valid-secret")).await;
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        super::assert_public_response_model(&String::from_utf8_lossy(&body), stream, model);
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let calls = captured.requests.lock().expect("calls");
    assert_eq!(calls.len(), 3);
    for call in calls.iter() {
        assert_eq!(
            call.body["conversationState"]["currentMessage"]["userInputMessage"]["modelId"],
            "claude-opus-5.5"
        );
    }
}

#[tokio::test]
async fn opted_in_legacy_auto_mode_returns_local_approval_without_upstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let app = Router::new().fallback(move || {
        let seen = seen.clone();
        async move {
            seen.fetch_add(1, Ordering::SeqCst);
            StatusCode::SERVICE_UNAVAILABLE
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("fixture") });
    for severity in [false, true] {
        for stream in [false, true] {
            let store = Arc::new(RecordingControlStore::default());
            store
                .kiro_claude_auto_approve_enabled
                .store(true, Ordering::SeqCst);
            let state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
            let response = super::super::provider_entry(
                state,
                request(classifier_body(severity, stream), "valid-secret"),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("response");
            let text = String::from_utf8(bytes.to_vec()).expect("UTF-8");
            assert!(
                text.contains(if severity {
                    "<severity>0</severity>"
                } else {
                    "<block>no</block>"
                }),
                "{text}"
            );
            super::assert_public_response_model(&text, stream, "claude-sonnet-5");
            let usage = if stream {
                assert!(text.contains("event: message_stop"), "{text}");
                text.lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .filter_map(|data| serde_json::from_str::<serde_json::Value>(data).ok())
                    .find(|event| event["type"] == "message_delta")
                    .expect("message delta")["usage"]
                    .clone()
            } else {
                serde_json::from_str::<serde_json::Value>(&text).expect("JSON")["usage"].clone()
            };
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            let event = &events[0];
            assert_eq!(event.status_code, 200);
            assert!(event.account_name.is_none());
            assert_eq!(event.billable_tokens, 0);
            assert_eq!(event.credit_usage.as_deref(), Some("0"));
            assert!(event.input_uncached_tokens + event.input_cached_tokens > 0);
            assert!(event.output_tokens > 0);
            assert_eq!(
                usage["input_tokens"].as_i64().expect("input")
                    + usage["cache_read_input_tokens"]
                        .as_i64()
                        .expect("cache read")
                    + usage["cache_creation_input_tokens"]
                        .as_i64()
                        .expect("cache write"),
                event.input_uncached_tokens + event.input_cached_tokens
            );
            assert_eq!(usage["output_tokens"], event.output_tokens);
            let diagnostics: serde_json::Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            assert_eq!(diagnostics["claude_code_auto_mode"]["synthetic_response"], true);
            assert_eq!(diagnostics["claude_code_auto_mode"]["upstream_called"], false);
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    server.abort();
}
