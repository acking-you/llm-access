use super::{
    super::kiro_claude_auto::{detect, AutoModeReply},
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

async fn count_via_http(
    body: &serde_json::Value,
    runtime: crate::runtime::LlmAccessRuntime,
) -> i64 {
    use tower::ServiceExt;

    let response = crate::router(runtime)
        .oneshot(
            Request::post("/v1/messages/count_tokens")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .expect("count request"),
        )
        .await
        .expect("count response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("count body");
    serde_json::from_slice::<serde_json::Value>(&body).expect("count JSON")["input_tokens"]
        .as_i64()
        .expect("input count")
}

async fn response_usage(response: axum::response::Response, stream: bool) -> serde_json::Value {
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let text = String::from_utf8(body.to_vec()).expect("utf8");
    if !stream {
        let response: serde_json::Value = serde_json::from_str(&text).expect("JSON");
        assert_eq!(response["stop_reason"], "end_turn");
        return response["usage"].clone();
    }
    let events: Vec<serde_json::Value> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|line| serde_json::from_str(line).expect("SSE JSON"))
        .collect();
    assert_eq!(events.last().expect("stop")["type"], "message_stop");
    let start = &events
        .iter()
        .find(|e| e["type"] == "message_start")
        .expect("start")["message"]["usage"];
    let usage = &events
        .iter()
        .find(|e| e["type"] == "message_delta")
        .expect("delta")["usage"];
    assert_eq!(start["output_tokens"], 0);
    for field in ["input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"] {
        assert_eq!(start[field], usage[field], "{field}");
    }
    usage.clone()
}

#[test]
fn detector_requires_monitor_contract_and_supports_segmented_transcripts() {
    for severity in [false, true] {
        let body = classifier_body(severity, false);
        let parsed = |body: serde_json::Value| serde_json::from_value(body).expect("payload");
        let expected = Some(if severity { AutoModeReply::Severity } else { AutoModeReply::Block });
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
async fn auto_mode_returns_local_estimates_in_both_protocols() {
    for severity in [false, true] {
        for stream in [false, true] {
            let store = Arc::new(RecordingControlStore::default());
            // Client classifier transcripts must not launch our model-intent review.
            store
                .kiro_thinking_guard_enabled
                .store(true, Ordering::SeqCst);
            let request_body = classifier_body(severity, stream);
            let expected_input = count_via_http(
                &request_body,
                crate::runtime::LlmAccessRuntime::new(Arc::new(TestStore)),
            )
            .await;
            let state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
            let response =
                super::super::provider_entry(state, request(request_body, "valid-secret")).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let text = String::from_utf8(body.to_vec()).expect("utf8");
            super::assert_public_response_model(&text, stream, "claude-sonnet-5");
            assert!(
                text.contains(if severity {
                    "<severity>0</severity>"
                } else {
                    "<block>no</block>"
                }),
                "{text}"
            );
            let usage =
                response_usage(axum::response::Response::new(Body::from(text)), stream).await;
            assert_eq!(usage["input_tokens"], expected_input);
            assert!(usage["output_tokens"].as_i64().expect("output") > 0);
            assert_eq!(usage["cache_read_input_tokens"], 0);
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            assert_eq!(events.len(), 1);
            let event = &events[0];
            assert_eq!(event.status_code, 200);
            assert_eq!(event.model.as_deref(), Some("claude-sonnet-5"));
            assert!(event.account_name.is_none());
            assert_eq!(event.billable_tokens, 0);
            assert_eq!(event.input_uncached_tokens, expected_input);
            assert_eq!(event.input_cached_tokens, 0);
            assert_eq!(event.output_tokens, usage["output_tokens"].as_i64().expect("output"));
            assert_eq!(event.credit_usage.as_deref(), Some("0"));
            assert!(!event.usage_missing);
            assert!(!event.credit_usage_missing);
            let diagnostics: serde_json::Value = serde_json::from_str(
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("json");
            assert_eq!(diagnostics["claude_code_auto_mode"]["upstream_called"], false);
            assert_eq!(
                diagnostics["claude_code_auto_mode"]["usage_source"],
                "local_token_estimate"
            );
            assert_eq!(
                diagnostics["claude_code_auto_mode"]["estimated_input_tokens"],
                expected_input
            );
            assert!(diagnostics.get("kiro_runtime_token_usage").is_none());
        }
    }
}

#[tokio::test]
async fn auto_mode_applies_key_cache_policy_without_provider_credit_or_prefix_evidence() {
    for mode in ["formula", "prefix_tree"] {
        for enabled in [false, true] {
            for stream in [false, true] {
                let store = Arc::new(RecordingControlStore::default());
                let mut route = static_kiro_route();
                route.cache_estimation_enabled = enabled;
                route.prefix_cache_mode = mode.into();
                let mut policy = llm_access_kiro::cache_policy::default_kiro_cache_policy();
                policy.minimum_cache_hit_rate.enabled = true;
                policy.minimum_cache_hit_rate.ratio = 0.75;
                policy.minimum_cache_hit_rate.max_input_growth_multiplier = 5.0;
                policy.anthropic_cache_creation_input_ratio = 0.25;
                // Zero-cost local work must not be treated as provider credit
                // evidence, even when the key defines a band beginning at zero.
                policy.prefix_tree_credit_ratio_bands =
                    vec![llm_access_kiro::cache_policy::KiroCreditRatioBand {
                        credit_start: 0.0,
                        credit_end: 1.0,
                        cache_ratio_start: 0.1,
                        cache_ratio_end: 0.0,
                    }];
                route.cache_policy_json = serde_json::to_string(&policy).expect("policy");
                let state = super::super::ProviderState::new(
                    store.clone(),
                    Arc::new(StaticRouteStore {
                        codex_route: codex_route_for_account("codex-a", "unused"),
                        kiro_route: route,
                    }),
                );
                let mut body = classifier_body(false, stream);
                body["messages"][0]["content"][1]["text"] = json!("local transcript ".repeat(3000));
                let input = count_via_http(
                    &body,
                    crate::runtime::LlmAccessRuntime::new(Arc::new(TestStore)),
                )
                .await;
                let response =
                    super::super::provider_entry(state.clone(), request(body, "valid-secret"))
                        .await;
                let usage = response_usage(response, stream).await;
                let uncached = if enabled { (input as f64 * 0.25).floor() as i64 } else { input };
                let creation = (uncached as f64 * 0.25).floor() as i64;
                assert_eq!(usage["input_tokens"], uncached - creation);
                assert_eq!(usage["cache_creation_input_tokens"], creation);
                assert_eq!(usage["cache_read_input_tokens"], input - uncached);
                wait_for_usage_event_count(&store, 1).await;
                let events = store.usage_events.lock().expect("usage");
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].input_uncached_tokens, uncached);
                assert_eq!(events[0].input_cached_tokens, input - uncached);
                assert_eq!(
                    events[0].output_tokens,
                    usage["output_tokens"].as_i64().expect("output")
                );
                assert_eq!(events[0].credit_usage.as_deref(), Some("0"));
                assert_eq!(events[0].billable_tokens, 0);
                assert!(events[0].account_name.is_none());
                let stats = state.kiro_cache_simulator.snapshot_stats(
                    llm_access_kiro::cache_sim::KiroCacheSimulationConfig {
                        mode: llm_access_kiro::cache_sim::KiroCacheSimulationMode::PrefixTree,
                        prefix_cache_max_tokens: 100_000,
                        prefix_cache_entry_ttl: Duration::from_secs(300),
                        conversation_anchor_max_entries: 32,
                        conversation_anchor_ttl: Duration::from_secs(300),
                    },
                    std::time::Instant::now(),
                );
                assert_eq!(stats.prefix_tree.resident_tokens, 0);
                assert_eq!(stats.conversation_anchors.entries, 0);
            }
        }
    }
}

#[tokio::test]
async fn auto_mode_counting_matches_http_with_model_prompt_and_offset() {
    for stream in [false, true] {
        let store = Arc::new(RecordingControlStore::default());
        let runtime = crate::runtime::LlmAccessRuntime::new(Arc::new(TestStore));
        let registry = runtime.kiro_model_registry();
        registry
            .upsert(llm_access_core::store::AdminKiroModelProfile {
                model_id: "claude-sonnet-5".into(),
                kind: llm_access_core::store::KIRO_MODEL_PROFILE_KIND_BUILTIN_OVERRIDE.into(),
                display_name: "Sonnet profile".into(),
                target_model_id: "claude-sonnet-5".into(),
                system_prompt: Some("local profile instruction ".repeat(1000)),
                subtract_system_prompt_tokens: true,
                system_prompt_token_offset: 100,
                enabled: true,
                created_at_ms: 1,
                updated_at_ms: 1,
            })
            .expect("profile");
        let body = classifier_body(true, stream);
        let expected = count_via_http(&body, runtime).await;
        assert!(expected > 1000);
        let mut state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
        state.kiro_model_registry = registry;
        let response = super::super::provider_entry(state, request(body, "valid-secret")).await;
        let usage = response_usage(response, stream).await;
        assert_eq!(usage["input_tokens"], expected);
        wait_for_usage_event_count(&store, 1).await;
        assert_eq!(store.usage_events.lock().expect("usage")[0].input_uncached_tokens, expected);
    }
}

#[tokio::test]
async fn auto_mode_rejects_invalid_cache_policy_without_recording_success() {
    let store = Arc::new(RecordingControlStore::default());
    let mut route = static_kiro_route();
    route.cache_policy_json = "{bad policy".into();
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            codex_route: codex_route_for_account("codex-a", "unused"),
            kiro_route: route,
        }),
    );
    let response =
        super::super::provider_entry(state, request(classifier_body(false, false), "valid-secret"))
            .await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(store
        .usage_events
        .lock()
        .expect("usage")
        .iter()
        .all(|event| event.status_code != 200));
}

#[tokio::test]
async fn auto_mode_keeps_authentication_and_key_concurrency_limits() {
    let store = Arc::new(RecordingControlStore::default());
    let mut route = static_kiro_route();
    route.request_max_concurrency = Some(1);
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            codex_route: codex_route_for_account("codex-a", "unused"),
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
