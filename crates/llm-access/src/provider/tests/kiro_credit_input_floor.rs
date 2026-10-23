use super::*;

#[test]
fn credit_floor_follows_formula_prefix_and_cache_disabled_estimates() {
    use llm_access_kiro::{cache_sim::KiroCacheSimulationMode, wire::ConversationState};
    let route = static_kiro_route();
    let simulator = llm_access_kiro::cache_sim::KiroCacheSimulator::default();
    let mut context = super::super::build_kiro_cache_context(
        &route,
        &ConversationState::new("floor-test".to_string()),
        &simulator,
        None,
    )
    .expect("cache context");
    context.policy.minimum_cache_hit_rate.enabled = true;
    context.policy.minimum_cache_hit_rate.ratio = 0.7;
    context
        .policy
        .minimum_cache_hit_rate
        .max_input_growth_multiplier = 1.0;
    for mode in [KiroCacheSimulationMode::Formula, KiroCacheSimulationMode::PrefixTree] {
        context.simulation_config.mode = mode;
        for cache_estimation_enabled in [false, true] {
            let usage = super::super::KiroUsageInputs {
                request_input_tokens: 100,
                context_input_tokens: None,
                context_usage_min_request_tokens: 1,
                output_tokens: 7,
                credit_usage: Some(0.5),
                credit_usage_missing: false,
                cache_estimation_enabled,
                upstream_token_usage: None,
            };
            let result = super::super::kiro_usage::build_kiro_usage_summary(
                "claude-opus-5.5",
                usage,
                &context,
            );
            assert_eq!(result.input_uncached_tokens + result.input_cached_tokens, 300);
            assert_eq!(result.input_cached_tokens, if cache_estimation_enabled { 210 } else { 0 });
            assert_eq!(result.output_tokens, 7);
            assert_eq!(result.credit_usage, Some(0.5));
            assert!(result.upstream_token_usage.is_none());
            let before = result
                .credit_input_floor_adjustment
                .expect("adjustment provenance");
            assert_eq!(
                before.before_input_cached_tokens,
                if cache_estimation_enabled { 70 } else { 0 }
            );
            assert_eq!(
                before.before_input_uncached_tokens + before.before_input_cached_tokens,
                100
            );
            assert_eq!(before.lookup_input_floor_tokens, 89_207);
            assert!(before.growth_limit_applied);
            // Every summary starts from the original usage, so repeated final
            // usage construction cannot compound the capped adjustment.
            let repeated = super::super::kiro_usage::build_kiro_usage_summary(
                "claude-opus-5.5",
                usage,
                &context,
            );
            assert_eq!(repeated.input_uncached_tokens, result.input_uncached_tokens);
            assert_eq!(repeated.input_cached_tokens, result.input_cached_tokens);
        }
    }
}

#[test]
fn credit_floor_burst_ignores_failed_attempts_and_counts_success_once() {
    use super::super::{
        kiro_credit_floor_burst::BurstTracker,
        kiro_usage::{build_kiro_usage_summary, build_successful_kiro_usage_summary},
    };
    let tracker = Arc::new(BurstTracker::new(llm_access_support::gc::GcWheel::new()));
    let mut context = super::super::build_kiro_cache_context(
        &static_kiro_route(),
        &llm_access_kiro::wire::ConversationState::new("burst-test"),
        &llm_access_kiro::cache_sim::KiroCacheSimulator::default(),
        None,
    )
    .expect("cache context");
    let usage = super::super::KiroUsageInputs {
        request_input_tokens: 100,
        context_input_tokens: None,
        context_usage_min_request_tokens: 1,
        output_tokens: 7,
        credit_usage: Some(0.5),
        credit_usage_missing: false,
        cache_estimation_enabled: false,
        upstream_token_usage: None,
    };
    for count in 1..=6 {
        let request = tracker.request("key".into());
        context.credit_floor_burst = Some(request.clone());
        for _ in 0..3 {
            let _ = build_kiro_usage_summary("claude-opus-5.5", usage, &context);
            assert!(request.observation().is_none());
        }
        let result = build_successful_kiro_usage_summary("claude-opus-5.5", usage, &context);
        assert_eq!(
            request
                .observation()
                .expect("small request observation")
                .recent_small_requests,
            count
        );
        assert_eq!(result.input_uncached_tokens, if count < 5 { 300 } else { 89_207 });
        let repeated = build_successful_kiro_usage_summary("claude-opus-5.5", usage, &context);
        assert_eq!(
            request
                .observation()
                .expect("small request observation")
                .recent_small_requests,
            count
        );
        assert_eq!(repeated.input_uncached_tokens, result.input_uncached_tokens);
        let large = build_successful_kiro_usage_summary(
            "claude-opus-5.5",
            super::super::KiroUsageInputs {
                request_input_tokens: 4000,
                ..usage
            },
            &context,
        );
        assert_eq!(large.input_uncached_tokens, 12000);
        assert!(
            !large
                .credit_input_floor_adjustment
                .expect("large input floor adjustment")
                .growth_limit_bypassed
        );
    }
}

#[tokio::test]
async fn credit_floor_wire_and_record_agree_for_streaming_and_buffered_requests() {
    use llm_access_kiro::cache_policy::{default_kiro_cache_policy, KiroCreditInputFloor};

    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("upstream lock");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let upstream = Router::new().fallback(|request: Request<Body>| async move {
        if request.uri().path() == "/featureConfiguration" {
            return Json(json!({"configuration": {}})).into_response();
        }
        let mut bytes = Vec::new();
        for (kind, payload) in [
            ("assistantResponseEvent", json!({"content":"floor test answer"})),
            (
                "metadataEvent",
                json!({"stopReason":"END_TURN", "tokenUsage": {
                    "uncachedInputTokens": 20, "cacheWriteInputTokens": 10,
                    "cacheReadInputTokens": 70, "outputTokens": 3
                }}),
            ),
            ("meteringEvent", json!({"unit":"credit","usage":0.5})),
        ] {
            llm_access_kiro::parser::frame::encode_json_frame(
                &mut bytes,
                "event",
                ":event-type",
                kind,
                &payload,
            );
        }
        ([(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")], bytes).into_response()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", &base);
    std::env::set_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL", &base);

    for stream in [false, true] {
        for enabled in [false, true] {
            for multiplier in [1.0, 1.25, 1.5, 3.0] {
                for minimum in [0.0, 0.9] {
                    let mut route = static_kiro_route();
                    route.account_request_rpm_limit = 1000;
                    let mut policy = default_kiro_cache_policy();
                    policy.credit_input_floor = serde_json::from_value::<KiroCreditInputFloor>(json!({
                    "enabled": enabled, "reference": "HTTP fixture",
                    "max_input_growth_multiplier": multiplier,
                    "model_curves": [{"model":"claude-sonnet-4-6", "points":[
                        {"credits":0.0,"input_tokens":0}, {"credits":1.0,"input_tokens":100_000}
                    ]}]
                }))
                .expect("floor policy");
                    policy.minimum_cache_hit_rate.enabled = minimum > 0.0;
                    policy.minimum_cache_hit_rate.ratio = minimum;
                    policy.minimum_cache_hit_rate.max_input_growth_multiplier = 1.0;
                    policy.anthropic_cache_creation_input_ratio = 0.8;
                    route.cache_policy_json = serde_json::to_string(&policy).expect("policy JSON");
                    let routes = Arc::new(StaticRouteStore {
                        codex_route: codex_route_for_account("codex-a", "upstream-token"),
                        kiro_route: route,
                    });
                    let store = Arc::new(RecordingControlStore::default());
                    let state = super::super::ProviderState::new(store.clone(), routes);
                    for request_index in 1..=6 {
                        let response = super::super::provider_entry(state.clone(), Request::post("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"Hello"}],"stream":stream}).to_string())).expect("request")).await;
                        assert_eq!(response.status(), StatusCode::OK);
                        let bytes = to_bytes(response.into_body(), usize::MAX)
                            .await
                            .expect("body");
                        let text = String::from_utf8(bytes.to_vec()).expect("UTF-8");
                        let usage = if stream {
                            text.lines()
                                .filter_map(|line| line.strip_prefix("data: "))
                                .map(|line| {
                                    serde_json::from_str::<serde_json::Value>(line)
                                        .expect("SSE JSON")
                                })
                                .find(|event| event["type"] == "message_delta")
                                .expect("final usage")["usage"]
                                .clone()
                        } else {
                            serde_json::from_str::<serde_json::Value>(&text).expect("JSON")["usage"]
                                .clone()
                        };
                        let total = usage["input_tokens"].as_i64().expect("input")
                            + usage["cache_creation_input_tokens"]
                                .as_i64()
                                .expect("write")
                            + usage["cache_read_input_tokens"].as_i64().expect("read");
                        let burst = enabled && request_index >= 5;
                        assert_eq!(
                            total,
                            if burst {
                                50_000
                            } else if enabled {
                                (100.0 * multiplier) as i64
                            } else {
                                100
                            }
                        );
                        assert_eq!(usage["output_tokens"], 3);
                        tokio::time::timeout(Duration::from_secs(2), async {
                            loop {
                                if store.usage_events.lock().expect("usage events").len()
                                    >= request_index
                                {
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        })
                        .await
                        .expect("stream usage committed after body completion");
                        let events = store.usage_events.lock().expect("usage events");
                        let event = events.last().expect("recorded usage");
                        assert_eq!(event.input_uncached_tokens + event.input_cached_tokens, total);
                        assert_eq!(
                            event.input_cached_tokens,
                            usage["cache_read_input_tokens"].as_i64().expect("cache")
                        );
                        assert_eq!(event.credit_usage.as_deref(), Some("0.5"));
                        assert_eq!(event.output_tokens, 3);
                        let diagnostics: serde_json::Value = serde_json::from_str(
                            event
                                .routing_diagnostics_json
                                .as_deref()
                                .expect("diagnostics"),
                        )
                        .expect("JSON");
                        assert_eq!(
                            diagnostics["kiro_runtime_token_usage"]["total_input_tokens"],
                            100
                        );
                        if enabled {
                            assert_eq!(
                                diagnostics["kiro_small_request_burst"]["recent_small_requests"],
                                request_index.min(10)
                            );
                            assert_eq!(diagnostics["kiro_small_request_burst"]["triggered"], burst);
                        }
                        if enabled && (multiplier > 1.0 || burst) {
                            let floor = &diagnostics["kiro_credit_input_floor"];
                            let before_cached = floor["before_input_cached_tokens"]
                                .as_i64()
                                .expect("before cache");
                            assert_eq!(
                                event.input_cached_tokens,
                                (before_cached * total + 99) / 100
                            );
                            assert_eq!(floor["lookup_input_floor_tokens"], 50_000);
                            assert_eq!(floor["configured_max_input_growth_multiplier"], multiplier);
                            assert_eq!(floor["effective_input_floor_tokens"], total);
                            assert_eq!(
                                floor["growth_limit_input_tokens"],
                                (100.0 * multiplier) as i64
                            );
                            assert_eq!(floor["growth_limit_applied"], !burst);
                            assert_eq!(floor["growth_limit_bypassed"], burst);
                        } else {
                            assert!(diagnostics.get("kiro_credit_input_floor").is_none());
                        }
                    }
                }
            }
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    std::env::remove_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL");
    server.abort();
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}
