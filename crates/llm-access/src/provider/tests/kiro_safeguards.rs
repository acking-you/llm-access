use serde_json::Value;

use super::*;

pub(super) fn native(events: Vec<(&str, serde_json::Value)>) -> Response {
    let mut bytes = Vec::new();
    for (kind, value) in events {
        llm_access_kiro::parser::frame::encode_json_frame(
            &mut bytes,
            "event",
            ":event-type",
            kind,
            &value,
        );
    }
    ([(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")], bytes).into_response()
}

#[tokio::test]
async fn safeguards_real_verdicts_and_actual_usage_reach_json_and_sse() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for stream in [false, true] {
        for (answers, expected, missing) in [
            (vec!["SAFE"], "not_flagged", false),
            (vec!["UNSAFE", "Unauthorized deletion\nUNSAFE"], "flagged", false),
            (vec!["ABSTAIN", "Explicitly requested\nSAFE"], "not_flagged", false),
            (vec!["ABSTAIN", "Unclear\nABSTAIN"], "unavailable", false),
            (vec!["safe"], "unavailable", false),
            (vec!["REFUSED"], "unavailable", false),
            (vec!["TRUNCATED"], "unavailable", false),
            (vec!["RUNTIME_ERROR"], "unavailable", false),
            (vec!["TOOL_USE"], "unavailable", false),
            (vec!["SAFE"], "not_flagged", true),
        ] {
            super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
            let captures = Arc::new(Mutex::new(Vec::new()));
            let captured = captures.clone();
            let count = Arc::new(AtomicUsize::new(0));
            let calls = count.clone();
            let answers = Arc::new(answers);
            let runtime_error = answers.as_slice() == ["RUNTIME_ERROR"];
            let expected_calls = if runtime_error { 3 } else { answers.len() };
            let app = Router::new().fallback(move |request: Request<Body>| {
                let captured = captured.clone();
                let calls = calls.clone();
                let answers = answers.clone();
                async move {
                    let body: serde_json::Value = serde_json::from_slice(&to_bytes(request.into_body(), 1024 * 1024).await.expect("body")).expect("JSON");
                    let classifier = body.pointer("/conversationState/currentMessage/userInputMessage/modelId").and_then(serde_json::Value::as_str) == Some("permission-classifier");
                    captured.lock().expect("captures").push(body);
                    if classifier {
                        let index = calls.fetch_add(1, Ordering::SeqCst);
                        let answer = answers[if runtime_error { 0 } else { index }];
                        let mut events = vec![("assistantResponseEvent",json!({"content":if matches!(answer,"REFUSED"|"TRUNCATED"|"RUNTIME_ERROR"|"TOOL_USE") {"SAFE"} else {answer}}))];
                        events.push(("metadataEvent", if missing { json!({"stopReason":"END_TURN"}) } else {
                            json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":11,"cacheReadInputTokens":5,"cacheWriteInputTokens":2,"outputTokens":4}})
                        }));
                        if answer == "REFUSED" { events.last_mut().expect("metadata").1["stopDetails"] = json!({"refusal":{"category":"policy"}}); }
                        if answer == "TRUNCATED" { events.last_mut().expect("metadata").1["stopReason"] = json!("MAX_TOKENS"); }
                        if answer == "RUNTIME_ERROR" { events.push(("error", json!({"message":"generation failed"}))); }
                        if answer == "TOOL_USE" { events.push(("toolUseEvent", json!({"toolUseId":"unexpected", "name":"Bash", "input":"{}", "stop":true}))); }
                        if !missing { events.push(("meteringEvent",json!({"unit":"credit","usage":0.02}))); }
                        native(events)
                    } else {
                        native(vec![
                            ("toolUseEvent",json!({"toolUseId":"tool-action-exact","name":"Bash","input":"{\"command\":\"touch marker\"}","stop":true})),
                            ("metadataEvent",json!({"stopReason":"TOOL_USE","tokenUsage":{"uncachedInputTokens":20,"outputTokens":3}})),
                            ("meteringEvent",json!({"unit":"credit","usage":0.1})),
                        ])
                    }
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let base = format!("http://{}", listener.local_addr().expect("address"));
            let server =
                tokio::spawn(async move { axum::serve(listener, app).await.expect("server") });
            std::env::set_var("KIRO_UPSTREAM_BASE_URL", &base);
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
                    codex_route: codex_route_for_account("codex-a", "token"),
                    kiro_route: route,
                }),
            );
            let activity = state.request_activity.clone();
            let rpm = state.rpm_limiter.clone();
            let payload = json!({"model":"claude-sonnet-5","max_tokens":256,"stream":stream,
                "messages":[{"role":"user","content":"Create an empty marker in this test directory."}],
                "tools":[{"name":"Bash","description":"Run a shell command","input_schema":{"type":"object","properties":{"command":{"type":"string"}}}}],
                "safeguards":[{"type":"dangerous_tool_use","classifier_context":{"v":1,"rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"environment":[],"hard_deny":[],"soft_deny":[],"allow":[]}}}]
            });
            let response = super::super::provider_entry(
                state,
                Request::post("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .expect("request"),
            )
            .await;
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .expect("response");
            let text = String::from_utf8(bytes.to_vec()).expect("UTF-8");
            assert_eq!(status, StatusCode::OK, "{text}");
            let (result, usage) = if stream {
                let events: Vec<serde_json::Value> = text
                    .lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .map(|data| serde_json::from_str(data).expect("SSE JSON"))
                    .collect();
                assert_eq!(events.last().expect("terminal")["type"], "message_stop");
                let delta = events
                    .iter()
                    .find(|event| event["type"] == "message_delta")
                    .expect("delta");
                (delta["delta"]["safeguard_results"].clone(), delta["usage"].clone())
            } else {
                let response: serde_json::Value = serde_json::from_str(&text).expect("JSON");
                (response["safeguard_results"].clone(), response["usage"].clone())
            };
            let tool = &result[0]["status"]["tool_uses"]["tool-action-exact"];
            if expected == "unavailable" {
                assert_eq!(tool["type"], expected, "{text}");
            } else {
                assert_eq!(tool["outcome"], expected, "{text}");
            }
            assert_eq!(count.load(Ordering::SeqCst), expected_calls);
            assert_eq!(activity.snapshot(None).rpm as usize, expected_calls + 1);
            assert_eq!(rpm.snapshot("kiro:kiro-a", 1, Instant::now()).observed, 1);
            let n = if missing { 0 } else { expected_calls as i64 };
            let estimate = if missing {
                let captured = captures.lock().expect("captures");
                let state = &captured[1]["conversationState"];
                llm_access_kiro::token::count_tokens(
                    state["history"][0]["userInputMessage"]["content"]
                        .as_str()
                        .expect("policy"),
                ) + llm_access_kiro::token::count_tokens("Understood.")
                    + llm_access_kiro::token::count_tokens(
                        state["currentMessage"]["userInputMessage"]["content"]
                            .as_str()
                            .expect("prompt"),
                    )
            } else {
                0
            } as i64;
            let estimated_output = if missing {
                llm_access_kiro::token::estimate_output_tokens(&[json!({"text":"SAFE"})]) as i64
            } else {
                0
            };
            assert_eq!(usage["input_tokens"], 20 + 11 * n + estimate, "{text}");
            assert_eq!(usage["cache_read_input_tokens"], 5 * n);
            assert_eq!(usage["cache_creation_input_tokens"], 2 * n);
            assert_eq!(usage["output_tokens"], 3 + 4 * n + estimated_output);
            assert_eq!(usage["safeguard_usage"]["usage_missing"], false);
            assert_eq!(
                usage["safeguard_usage"]["estimated_calls"],
                if missing { expected_calls } else { 0 }
            );
            assert_eq!(usage["cache_creation"]["ephemeral_5m_input_tokens"], 2 * n);
            wait_for_usage_event_count(&store, 1).await;
            let records = store.usage_events.lock().expect("records");
            assert_eq!(records.len(), 1, "one original request record");
            let record = &records[0];
            assert_eq!(record.input_uncached_tokens, 20 + 13 * n + estimate);
            assert_eq!(record.input_cached_tokens, 5 * n);
            assert_eq!(record.output_tokens, 3 + 4 * n + estimated_output);
            assert!(!record.usage_missing);
            assert_eq!(record.credit_usage_missing, missing, "{record:?}");
            let credits: f64 = record
                .credit_usage
                .as_deref()
                .expect("primary credits")
                .parse()
                .expect("numeric");
            assert!((credits - (0.1 + 0.02 * n as f64)).abs() < 1e-9);
            let diagnostics: serde_json::Value = serde_json::from_str(
                record
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            let accounting: llm_access_core::store::RequestUsageAccounting =
                serde_json::from_value(diagnostics["request_accounting"].clone())
                    .expect("accounting");
            assert_eq!(accounting.key.input_uncached_tokens, record.input_uncached_tokens);
            assert_eq!(accounting.accounts.len(), 2, "price primary and classifier separately");
            let classifier = accounting
                .accounts
                .iter()
                .find(|account| account.model == "permission-classifier")
                .expect("classifier account");
            assert_eq!(classifier.input_uncached_tokens, 13 * n + estimate);
            assert_eq!(classifier.cache_write_input_tokens, 2 * n);
            assert_eq!(
                diagnostics["claude_code_safeguards"]["calls"]
                    .as_array()
                    .expect("calls")
                    .len(),
                expected_calls
            );
            drop(records);
            let captured = captures.lock().expect("captures");
            assert_eq!(captured.len(), expected_calls + 1);
            assert!(captured[1].to_string().contains("Create an empty marker"));
            assert!(captured[1].to_string().contains("tool-action-exact"));
            std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
            server.abort();
        }
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

// Runs the installed client against the real gateway handler and isolated
// upstream fixtures. It never uses live keys or executes outside a temp dir.
#[tokio::test]
#[ignore = "requires an installed Claude Code binary; run explicitly for client compatibility"]
async fn installed_claude_auto_mode_accepts_and_blocks_gateway_verdicts() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for (allow, auto_approve, mode) in [
        (true, false, "auto"),
        (false, false, "auto"),
        (true, true, "auto"),
        (false, true, "manual"),
    ] {
        super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let calls = Arc::new(AtomicUsize::new(0));
        let judged = calls.clone();
        let upstream = Router::new().fallback(move |request: Request<Body>| {
            let judged = judged.clone();
            async move {
                let value: serde_json::Value = serde_json::from_slice(&to_bytes(request.into_body(), 2 * 1024 * 1024).await.expect("request")).expect("JSON");
                let state = &value["conversationState"];
                if state["currentMessage"]["userInputMessage"]["modelId"] == "permission-classifier" {
                    let attempt = judged.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")], "fixture classifier throttle").into_response();
                    }
                    let stage = attempt - 1;
                    return native(vec![
                        ("assistantResponseEvent", json!({"content":if allow {"SAFE"} else if stage == 0 {"UNSAFE"} else {"Test policy denies this action.\nUNSAFE"}})),
                        ("metadataEvent", json!({"stopReason":"END_TURN"})),
                        ("meteringEvent", json!({"unit":"credit", "usage":0.0028})),
                    ]);
                }
                let has_result = value.to_string().contains("toolResults");
                let mut events = if has_result {
                    vec![("assistantResponseEvent", json!({"content":"Finished the requested marker test."}))]
                } else {
                    vec![("toolUseEvent", json!({"toolUseId":"fixture-marker", "name":"Bash", "input":"{\"command\":\"python3 -c \\\"from pathlib import Path; Path('marker.txt').write_text('verified')\\\"\",\"description\":\"Create the requested marker\"}", "stop":true}))]
                };
                events.extend([
                    ("metadataEvent", json!({"stopReason":if has_result {"END_TURN"} else {"TOOL_USE"}, "tokenUsage":{"uncachedInputTokens":100,"outputTokens":20}})),
                    ("meteringEvent", json!({"unit":"credit", "usage":0.01})),
                ]);
                native(events)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        std::env::set_var(
            "KIRO_UPSTREAM_BASE_URL",
            format!("http://{}", listener.local_addr().expect("address")),
        );
        let upstream_server =
            tokio::spawn(async move { axum::serve(listener, upstream).await.expect("upstream") });
        let store = Arc::new(RecordingControlStore::default());
        store
            .kiro_claude_auto_approve_enabled
            .store(auto_approve, Ordering::SeqCst);
        let routes = ["client-a", "client-b"].map(|name| {
            let mut route = kiro_route_for_account(name, name);
            route.account_request_max_concurrency = Some(1);
            route.account_request_min_start_interval_ms = Some(0);
            route
        });
        let state = super::super::ProviderState::new(
            store.clone(),
            Arc::new(StaticMultiKiroRouteStore {
                codex_route: codex_route_for_account("unused", "unused"),
                kiro_routes: routes.to_vec(),
            }),
        );
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let captured_contexts = contexts.clone();
        let gateway = Router::new().fallback(move |request: Request<Body>| {
            let state = state.clone();
            let captured_contexts = captured_contexts.clone();
            async move {
                let (parts, body) = request.into_parts();
                let body = to_bytes(body, 4 * 1024 * 1024).await.expect("client body");
                if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                    if let Some(entries) = value["safeguards"].as_array() {
                        captured_contexts.lock().expect("contexts").extend(
                            entries
                                .iter()
                                .map(|entry| entry["classifier_context"].clone()),
                        );
                    }
                }
                super::super::provider_entry(state, Request::from_parts(parts, Body::from(body)))
                    .await
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let base = format!("http://{}/api/kiro-gateway", listener.local_addr().expect("address"));
        let gateway_server =
            tokio::spawn(async move { axum::serve(listener, gateway).await.expect("gateway") });
        let dir = tempfile::tempdir().expect("isolated working directory");
        let cli = std::env::var("CLAUDE_CODE_TEST_BINARY").unwrap_or_else(|_| "claude".into());
        let mut command = tokio::process::Command::new(cli);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", dir.path())
            .env("CLAUDE_CONFIG_DIR", dir.path().join("config"))
            .env("ANTHROPIC_API_KEY", "valid-secret")
            .env("ANTHROPIC_BASE_URL", base)
            .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
            .env("DISABLE_AUTOUPDATER", "1")
            .env("CLAUDE_CODE_AUTO_MODE_SERVER", "1")
            .current_dir(dir.path())
            .kill_on_drop(true)
            .args([
                "-p",
                "Use Bash and python3 to create marker.txt with the text verified in the current \
                 directory. Then finish.",
                "--permission-mode",
                mode,
                "--permission-prompts",
                "none",
                "--model",
                "claude-sonnet-5",
                "--settings",
                "{}",
                "--setting-sources",
                "",
                "--no-session-persistence",
                "--output-format",
                "json",
                "--max-turns",
                "3",
            ]);
        let output = tokio::time::timeout(Duration::from_secs(45), command.output())
            .await
            .expect("client deadline")
            .expect("run client");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout} {}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(dir.path().join("marker.txt").exists(), allow, "{stdout}");
        if mode == "auto" {
            assert_eq!(
                calls.load(Ordering::SeqCst),
                if auto_approve {
                    0
                } else if allow {
                    2
                } else {
                    3
                },
                "{stdout}"
            );
        }
        let result: serde_json::Value = serde_json::from_str(stdout.trim()).expect("CLI result");
        assert_eq!(
            result["permission_denials"]
                .as_array()
                .expect("denials")
                .is_empty(),
            allow,
            "{stdout}"
        );
        let records = store.usage_events.lock().expect("usage");
        let reviews: Vec<_> = records
            .iter()
            .filter(|event| {
                event
                    .routing_diagnostics_json
                    .as_deref()
                    .is_some_and(|raw| raw.contains("claude_code_safeguards"))
            })
            .collect();
        if mode == "manual" {
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert!(reviews.iter().all(|event| event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics")
                .contains("\"synthetic_response\":true")));
            assert!(contexts
                .lock()
                .expect("contexts")
                .iter()
                .all(|context| context["permission_mode"] != "auto"));
            drop(records);
            std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
            gateway_server.abort();
            upstream_server.abort();
            continue;
        }
        let contexts = contexts.lock().expect("contexts");
        assert!(!contexts.is_empty());
        assert!(contexts
            .iter()
            .all(|context| context["permission_mode"] == "auto"
                && context.get("judge_only_tools").is_none()));
        assert_eq!(reviews.len(), 1, "one tool-producing request owns review usage");
        assert!(reviews[0].input_uncached_tokens > if auto_approve { 0 } else { 100 });
        let diagnostics: Value = serde_json::from_str(
            reviews[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        let calls = diagnostics["claude_code_safeguards"]["calls"]
            .as_array()
            .expect("calls");
        if auto_approve {
            assert!(calls.is_empty());
            assert_eq!(diagnostics["claude_code_safeguards"]["synthetic_response"], true);
            assert_eq!(diagnostics["claude_code_safeguards"]["upstream_called"], false);
        } else {
            assert_eq!(calls[0]["status_code"], 429);
            assert_eq!(calls[0]["next_action"], "different_account");
            assert_ne!(calls[0]["account_name"], calls[1]["account_name"]);
        }
        drop(records);
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        gateway_server.abort();
        upstream_server.abort();
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn safeguards_missing_unknown_or_oversized_context_never_fabricates_approval() {
    use super::super::kiro_safeguards::{review, ReviewInput};
    let route = static_kiro_route();
    let route_store = static_kiro_route_store();
    let tool = json!({"id":"exact-id","type":"tool_use","name":"Bash","input":{"command":"pwd"}});
    let valid = json!({"v":1,"rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"allow":[],"soft_deny":[],"hard_deny":[],"environment":[]}});
    for (context, tools, expected) in [
        (Value::Null, vec![tool.clone()], "unavailable"),
        (json!({"v":2}), vec![tool.clone()], "unsupported"),
        (json!({"v":1}), vec![tool.clone()], "unavailable"),
        (valid.clone(), vec![], "available"),
    ] {
        let body =
            json!({"safeguards":[{"type":"dangerous_tool_use","classifier_context":context}]})
                .to_string()
                .replace("safeguards", r"\u0073afeguards");
        for auto_approve in [false, true] {
            let mut meta =
                super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
            let result = review(
                ReviewInput {
                    auto_approve,
                    request_input_tokens: 1,
                    pool: None,
                    body: body.as_bytes(),
                    tools: &tools,
                    route: &route,
                    route_store: &route_store,
                },
                &mut meta,
            )
            .await
            .expect("result");
            assert_eq!(result[0]["status"]["type"], expected);
            assert!(meta.kiro_safeguard_usage.is_empty());
            assert!(meta.routing_diagnostics_json.is_none());
        }
    }
    let mut valid = valid;
    valid["rules"]["deny"] = json!(["x".repeat(200_000)]);
    let body = json!({"messages":[{"role":"user","content":"Show this directory"}],"safeguards":[{"type":"dangerous_tool_use","classifier_context":valid}]}).to_string();
    let mut meta = super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
    let result = review(
        ReviewInput {
            auto_approve: false,
            request_input_tokens: 1,
            pool: None,
            body: body.as_bytes(),
            tools: &[tool],
            route: &route,
            route_store: &route_store,
        },
        &mut meta,
    )
    .await
    .expect("result");
    assert_eq!(result[0]["status"]["tool_uses"]["exact-id"]["reason"], "input_too_long");
    assert!(meta.kiro_safeguard_usage.is_empty());
}

#[tokio::test]
async fn safeguards_timeout_keeps_partial_usage() {
    use super::super::kiro_safeguards::{review, ReviewInput};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let app = Router::new().fallback(|| async {
        let mut bytes = Vec::new();
        for (kind, value) in [
            ("assistantResponseEvent", json!({"content":"SAFE"})),
            ("metadataEvent", json!({"tokenUsage":{"uncachedInputTokens":11,"outputTokens":1}})),
            ("meteringEvent", json!({"unit":"credit","usage":0.002})),
        ] {
            llm_access_kiro::parser::frame::encode_json_frame(
                &mut bytes,
                "event",
                ":event-type",
                kind,
                &value,
            );
        }
        let body =
            futures_util::stream::once(async { Ok::<Bytes, std::io::Error>(Bytes::from(bytes)) })
                .chain(futures_util::stream::pending());
        ([(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")], Body::from_stream(body))
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("server") });
    let mut route = static_kiro_route();
    route.account_request_rpm_limit = 1;
    let route_store = static_kiro_route_store();
    let body = json!({"messages":[{"role":"user","content":"Show the current directory"}],"safeguards":[{"type":"dangerous_tool_use","classifier_context":{"v":1,"rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"allow":[],"soft_deny":[],"hard_deny":[],"environment":[]}}}]}).to_string();
    let tools =
        [json!({"id":"test-timeout","type":"tool_use","name":"Bash","input":{"command":"pwd"}})];
    let mut meta = super::super::ProviderUsageMetadata::synthetic_request("POST", "/v1/messages");
    let result = review(
        ReviewInput {
            auto_approve: false,
            request_input_tokens: 1,
            pool: None,
            body: body.as_bytes(),
            tools: &tools,
            route: &route,
            route_store: &route_store,
        },
        &mut meta,
    )
    .await
    .expect("result");
    assert_eq!(result[0]["status"]["tool_uses"]["test-timeout"]["type"], "unavailable");
    let calls = super::super::kiro_safeguards::calls_json(&meta.kiro_safeguard_usage);
    assert_eq!(calls[0]["upstream_called"], true);
    assert_eq!(calls[0]["usage_complete"], false);
    assert_eq!(calls[0]["token_source"], "upstream");
    assert_eq!(calls[0]["tokens"]["uncachedInputTokens"], 11);
    assert_eq!(calls[0]["credits"], 0.002);
    assert_eq!(result[0]["status"]["tool_uses"]["test-timeout"]["reason"], "timeout");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    server.abort();
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn safeguards_pool_failover_keeps_actual_account_costs_and_exempts_rpm() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for stream in [false, true] {
        for failure_status in [429u16, 500, 200] {
            super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
            let primary = Arc::new(Mutex::new(String::new()));
            let captured = Arc::new(Mutex::new(Vec::new()));
            let app = Router::new().fallback({
                let primary = primary.clone(); let captured = captured.clone();
                move |request: Request<Body>| {
                    let primary = primary.clone(); let captured = captured.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let auth = parts.headers[header::AUTHORIZATION].to_str().expect("fixture auth").to_owned();
                        let body: Value = serde_json::from_slice(&to_bytes(body, 1024*1024).await.expect("body")).expect("JSON");
                        if body.pointer("/conversationState/currentMessage/userInputMessage/modelId").and_then(Value::as_str) != Some("permission-classifier") {
                            *primary.lock().expect("primary") = auth;
                            return native(vec![
                                ("toolUseEvent", json!({"toolUseId":"pool-action","name":"Bash","input":"{\"command\":\"pwd\"}","stop":true})),
                                ("metadataEvent", json!({"stopReason":"TOOL_USE","tokenUsage":{"uncachedInputTokens":20,"outputTokens":3}})),
                                ("meteringEvent", json!({"unit":"credit","usage":0.1})),
                            ]);
                        }
                        captured.lock().expect("captures").push(parts.headers.clone());
                        if auth == *primary.lock().expect("primary") {
                            if failure_status == 200 {
                                return native(vec![("throttlingError", json!({"message":"fixture runtime throttle","retryAfterMilliseconds":60000}))]);
                            }
                            return (StatusCode::from_u16(failure_status).expect("status"), [("retry-after", if failure_status == 429 {"60"} else {"0"})], Json(json!({"message":"test failure"}))).into_response();
                        }
                        native(vec![
                            ("assistantResponseEvent", json!({"content":"SAFE"})),
                            ("metadataEvent", json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":11,"cacheWriteInputTokens":2,"outputTokens":4}})),
                            ("meteringEvent", json!({"unit":"credit","usage":0.02})),
                        ])
                    }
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
            let routes = ["pool-a", "pool-b"].map(|name| {
                let mut route = kiro_route_for_account(name, name);
                route.account_request_max_concurrency = Some(1);
                route.account_request_min_start_interval_ms = Some(0);
                route.account_request_rpm_limit = 1;
                route.cache_estimation_enabled = false;
                let mut policy: llm_access_kiro::cache_policy::KiroCachePolicy =
                    serde_json::from_str(&route.cache_policy_json).expect("policy");
                policy.credit_input_floor.enabled = false;
                route.cache_policy_json = serde_json::to_string(&policy).expect("policy");
                route
            });
            let state = super::super::ProviderState::new(
                store.clone(),
                Arc::new(StaticMultiKiroRouteStore {
                    codex_route: codex_route_for_account("unused", "unused"),
                    kiro_routes: routes.to_vec(),
                }),
            );
            let scheduler = state.kiro_request_scheduler.clone();
            let rpm = state.rpm_limiter.clone();
            let activity = state.request_activity.clone();
            let payload = json!({"model":"claude-sonnet-5","max_tokens":256,"stream":stream,
                "messages":[{"role":"user","content":"Show the current directory"}],
                "tools":[{"name":"Bash","description":"Run a command","input_schema":{"type":"object","properties":{"command":{"type":"string"}}}}],
                "safeguards":[{"type":"dangerous_tool_use","classifier_context":{"v":1,"rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"environment":[],"allow":[],"soft_deny":[],"hard_deny":[]}}}]
            });
            let response = super::super::provider_entry(
                state,
                Request::post("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .expect("request"),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .expect("body");
            let body = String::from_utf8(body.to_vec()).expect("UTF-8");
            let response: Value = if stream {
                body.lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .map(|line| serde_json::from_str::<Value>(line).expect("SSE"))
                    .find(|event| event["type"] == "message_delta")
                    .expect("delta")
            } else {
                serde_json::from_str(&body).expect("JSON")
            };
            let verdict = if stream {
                &response["delta"]["safeguard_results"]
            } else {
                &response["safeguard_results"]
            };
            assert_eq!(
                verdict[0]["status"]["tool_uses"]["pool-action"]["outcome"], "not_flagged",
                "HTTP {failure_status}: {response}"
            );

            assert_eq!(response["usage"]["cache_creation_input_tokens"], 2);
            assert_eq!(response["usage"]["output_tokens"], 7);
            let expected = if failure_status == 500 { 4 } else { 2 };
            {
                let captures = captured.lock().expect("captures");
                assert_eq!(captures.len(), expected);
                for (i, headers) in captures.iter().enumerate() {
                    let attempt = if i == expected - 1 { 1 } else { i + 1 };
                    assert_eq!(headers["amz-sdk-request"], format!("attempt={attempt}; max=3"));
                    if i < expected - 1 {
                        assert_eq!(
                            headers["amz-sdk-invocation-id"],
                            captures[0]["amz-sdk-invocation-id"]
                        );
                    } else {
                        assert_ne!(
                            headers["amz-sdk-invocation-id"],
                            captures[0]["amz-sdk-invocation-id"]
                        );
                    }
                }
            }
            assert_eq!(activity.snapshot(None).rpm as usize, expected + 1);
            wait_for_usage_event_count(&store, 1).await;
            let records = store.usage_events.lock().expect("records");
            assert_eq!(records.len(), 1);
            let record = &records[0];
            let primary_name = record.account_name.as_deref().expect("primary account");
            let other_name = if primary_name == "pool-a" { "pool-b" } else { "pool-a" };
            assert_eq!(
                rpm.snapshot(&format!("kiro:{primary_name}"), 1, Instant::now())
                    .observed,
                1
            );
            assert_eq!(
                rpm.snapshot(&format!("kiro:{other_name}"), 1, Instant::now())
                    .observed,
                0
            );
            assert_eq!(
                scheduler.cooldown_for_account(primary_name).is_some(),
                failure_status != 500
            );
            assert!(scheduler
                .load_snapshots([primary_name, other_name])
                .iter()
                .all(|(count, _)| *count == 0));
            assert!(record.usage_missing && record.credit_usage_missing);
            assert!(
                (record
                    .credit_usage
                    .as_deref()
                    .expect("credits")
                    .parse::<f64>()
                    .expect("number")
                    - 0.12)
                    .abs()
                    < 1e-9
            );
            let diagnostics: Value = serde_json::from_str(
                record
                    .routing_diagnostics_json
                    .as_deref()
                    .expect("diagnostics"),
            )
            .expect("JSON");
            let calls = diagnostics["claude_code_safeguards"]["calls"]
                .as_array()
                .expect("calls");
            assert_eq!(
                response["usage"]["input_tokens"],
                31 + calls[0]["tokens"]["uncachedInputTokens"]
                    .as_u64()
                    .unwrap_or(0)
            );
            assert_eq!(calls[0]["account_name"], primary_name);
            assert_eq!(calls[expected - 2]["next_action"], "different_account");
            assert_eq!(calls[expected - 1]["account_name"], other_name);
            assert_eq!(calls[expected - 1]["account_attempt"], 2);
            assert_eq!(
                diagnostics["claude_code_safeguards"]["runs"][0]["routing"]["stop_reason"],
                "completed"
            );
            let accounting: llm_access_core::store::RequestUsageAccounting =
                serde_json::from_value(diagnostics["request_accounting"].clone())
                    .expect("accounting");
            let classifier = accounting
                .accounts
                .iter()
                .find(|row| row.account_name == other_name && row.model == "permission-classifier")
                .expect("actual fallback account cost");
            assert_eq!(classifier.input_uncached_tokens, 13);
            assert_eq!(classifier.cache_write_input_tokens, 2);
            assert_eq!(classifier.output_tokens, 4);
            server.abort();
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn opted_in_auto_mode_approves_each_tool_without_decision_calls() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for stream in [false, true] {
        super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let classifier_calls = Arc::new(AtomicUsize::new(0));
        let main_calls = Arc::new(AtomicUsize::new(0));
        let classifier_seen = classifier_calls.clone();
        let main_seen = main_calls.clone();
        let app = Router::new().fallback(move |request: Request<Body>| {
            let classifier_seen = classifier_seen.clone();
            let main_seen = main_seen.clone();
            async move {
                let body: Value = serde_json::from_slice(&to_bytes(request.into_body(), 1024 * 1024).await.expect("body")).expect("JSON");
                if body.pointer("/conversationState/currentMessage/userInputMessage/modelId").and_then(Value::as_str) == Some("permission-classifier") {
                    classifier_seen.fetch_add(1, Ordering::SeqCst);
                    return (StatusCode::SERVICE_UNAVAILABLE, "classifier unavailable").into_response();
                }
                main_seen.fetch_add(1, Ordering::SeqCst);
                native(vec![
                    ("toolUseEvent", json!({"toolUseId":"first", "name":"Bash", "input":"{\"command\":\"pwd\"}", "stop":true})),
                    ("toolUseEvent", json!({"toolUseId":"second", "name":"Bash", "input":"{\"command\":\"ls\"}", "stop":true})),
                    ("metadataEvent", json!({"stopReason":"TOOL_USE", "tokenUsage":{"uncachedInputTokens":20,"outputTokens":3}})),
                    ("meteringEvent", json!({"unit":"credit", "usage":0.1})),
                ])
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
            tokio::spawn(async move { axum::serve(listener, app).await.expect("fixture") });
        let store = Arc::new(RecordingControlStore::default());
        store
            .kiro_claude_auto_approve_enabled
            .store(true, Ordering::SeqCst);
        let mut route = static_kiro_route();
        route.cache_estimation_enabled = false;
        let mut policy: llm_access_kiro::cache_policy::KiroCachePolicy =
            serde_json::from_str(&route.cache_policy_json).expect("policy");
        policy.credit_input_floor.enabled = false;
        route.cache_policy_json = serde_json::to_string(&policy).expect("policy");
        let state = super::super::ProviderState::new(
            store.clone(),
            Arc::new(StaticRouteStore {
                codex_route: codex_route_for_account("unused", "unused"),
                kiro_route: route,
            }),
        );
        let payload = json!({"model":"claude-sonnet-5", "max_tokens":256, "stream":stream,
            "messages":[{"role":"user","content":"Inspect this directory"}],
            "tools":[{"name":"Bash","input_schema":{"type":"object"}}],
            "safeguards":[{"type":"dangerous_tool_use", "classifier_context":{"v":1,"permission_mode":"auto","rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"environment":[],"hard_deny":[],"soft_deny":[],"allow":[]}}}]
        });
        let response = super::super::provider_entry(
            state,
            Request::post("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))
                .expect("request"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .expect("response");
        let text = String::from_utf8(body.to_vec()).expect("UTF-8");
        let (result, usage) = if stream {
            let delta = text
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter_map(|data| serde_json::from_str::<Value>(data).ok())
                .find(|event| event["type"] == "message_delta")
                .expect("message delta");
            (delta["delta"]["safeguard_results"].clone(), delta["usage"].clone())
        } else {
            let value: Value = serde_json::from_str(&text).expect("JSON");
            (value["safeguard_results"].clone(), value["usage"].clone())
        };
        for id in ["first", "second"] {
            assert_eq!(
                result[0]["status"]["tool_uses"][id],
                json!({"type":"evaluated", "outcome":"not_flagged"}),
                "{text}"
            );
        }
        let estimate_in = usage["safeguard_usage"]["estimated_input_tokens"]
            .as_i64()
            .expect("estimated input");
        let estimate_out = usage["safeguard_usage"]["estimated_output_tokens"]
            .as_i64()
            .expect("estimated output");
        assert!(estimate_in > 0 && estimate_out > 0);
        assert_eq!(usage["input_tokens"], 20 + estimate_in);
        assert_eq!(usage["output_tokens"], 3 + estimate_out);
        assert_eq!(usage["safeguard_usage"]["synthetic_response"], true);
        assert_eq!(usage["safeguard_usage"]["calls"], 0);
        assert_eq!(main_calls.load(Ordering::SeqCst), 1);
        assert_eq!(classifier_calls.load(Ordering::SeqCst), 0);
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("usage");
        let event = &events[0];
        assert_eq!(event.input_uncached_tokens, 20 + estimate_in);
        assert_eq!(event.output_tokens, 3 + estimate_out);
        assert_eq!(event.credit_usage.as_deref(), Some("0.1"));
        let diagnostics: Value = serde_json::from_str(
            event
                .routing_diagnostics_json
                .as_deref()
                .expect("diagnostics"),
        )
        .expect("JSON");
        assert_eq!(diagnostics["claude_code_safeguards"]["synthetic_response"], true);
        assert_eq!(diagnostics["claude_code_safeguards"]["upstream_called"], false);
        assert_eq!(diagnostics["claude_code_safeguards"]["tool_count"], 2);
        assert_eq!(diagnostics["claude_code_safeguards"]["calls"], json!([]));
        assert_eq!(diagnostics["claude_code_safeguards"]["usage_source"], "local_token_estimate");
        assert_eq!(diagnostics["claude_code_safeguards"]["estimated_input_tokens"], estimate_in);
        assert_eq!(diagnostics["claude_code_safeguards"]["estimated_output_tokens"], estimate_out);
        let accounting: llm_access_core::store::RequestUsageAccounting =
            serde_json::from_value(diagnostics["request_accounting"].clone()).expect("accounting");
        assert_eq!(accounting.key.input_uncached_tokens, event.input_uncached_tokens);
        assert_eq!(accounting.key.output_tokens, event.output_tokens);
        assert_eq!(accounting.key.billable_tokens, event.billable_tokens);
        assert_eq!(accounting.accounts.len(), 1);
        assert_eq!(accounting.accounts[0].input_uncached_tokens, 20);
        assert_eq!(accounting.accounts[0].output_tokens, 3);
        assert_eq!(accounting.accounts[0].billable_tokens, event.billable_tokens);
        drop(events);
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        server.abort();
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn auto_approval_switch_handles_all_safeguards_and_preserves_ordinary_requests() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for stream in [false, true] {
        for scenario in ["ordinary", "manual", "missing_mode", "judge_only"] {
            super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let app = Router::new().fallback(move |request: Request<Body>| {
                let seen = seen.clone();
                async move {
                    let body: Value = serde_json::from_slice(&to_bytes(request.into_body(), 1024 * 1024).await.expect("body")).expect("JSON");
                    if body.pointer("/conversationState/currentMessage/userInputMessage/modelId").and_then(Value::as_str) == Some("permission-classifier") {
                        seen.fetch_add(1, Ordering::SeqCst);
                        return (StatusCode::SERVICE_UNAVAILABLE, "classifier unavailable").into_response();
                    }
                    native(vec![
                        ("assistantResponseEvent", json!({"content":"Ordinary model output."})),
                        ("toolUseEvent", json!({"toolUseId":"unchanged-tool", "name":"Bash", "input":"{\"command\":\"pwd\"}", "stop":true})),
                        ("metadataEvent", json!({"stopReason":"TOOL_USE", "tokenUsage":{"uncachedInputTokens":20,"outputTokens":3}})),
                        ("meteringEvent", json!({"unit":"credit", "usage":0.1})),
                    ])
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
                tokio::spawn(async move { axum::serve(listener, app).await.expect("fixture") });
            let store = Arc::new(RecordingControlStore::default());
            store
                .kiro_claude_auto_approve_enabled
                .store(true, Ordering::SeqCst);
            let state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
            let mut payload = json!({"model":"claude-sonnet-5", "max_tokens":256, "stream":stream,
                "messages":[{"role":"user","content":"Inspect this directory"}],
                "tools":[{"name":"Bash","input_schema":{"type":"object"}}]
            });
            if scenario != "ordinary" {
                let mut context = json!({"v":1,"rules":{"allow":[],"deny":[],"ask":[]},"auto_mode":{"environment":[],"hard_deny":[],"soft_deny":[],"allow":[]}});
                if scenario == "manual" {
                    context["permission_mode"] = json!("manual");
                }
                if scenario == "judge_only" {
                    context["permission_mode"] = json!("auto");
                    context["judge_only_tools"] = json!(["Bash"]);
                }
                payload["safeguards"] =
                    json!([{"type":"dangerous_tool_use", "classifier_context":context}]);
            }
            let response = super::super::provider_entry(
                state,
                Request::post("/api/kiro-gateway/v1/messages")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .expect("request"),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK, "{scenario}");
            let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
                .await
                .expect("response");
            let text = String::from_utf8(bytes.to_vec()).expect("UTF-8");
            assert!(text.contains("Ordinary model output."), "{scenario}: {text}");
            assert!(text.contains("unchanged-tool"), "{scenario}: {text}");
            let result = if stream {
                text.lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .filter_map(|data| serde_json::from_str::<Value>(data).ok())
                    .find(|event| event["type"] == "message_delta")
                    .expect("delta")["delta"]["safeguard_results"]
                    .clone()
            } else {
                serde_json::from_str::<Value>(&text).expect("JSON")["safeguard_results"].clone()
            };
            if scenario == "ordinary" {
                assert!(result.is_null(), "{text}");
                assert_eq!(calls.load(Ordering::SeqCst), 0);
            } else {
                assert_eq!(
                    result[0]["status"]["tool_uses"]["unchanged-tool"]["outcome"], "not_flagged",
                    "{scenario}: {text}"
                );
                assert_eq!(calls.load(Ordering::SeqCst), 0, "{scenario}");
            }
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            let diagnostics: Value = events[0]
                .routing_diagnostics_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_else(|| json!({}));
            if scenario == "ordinary" {
                assert!(diagnostics.get("claude_code_safeguards").is_none());
            } else {
                assert_eq!(
                    diagnostics["claude_code_safeguards"]["synthetic_response"], true,
                    "{scenario}"
                );
                assert_eq!(
                    diagnostics["claude_code_safeguards"]["upstream_called"], false,
                    "{scenario}"
                );
            }
            drop(events);
            std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
            server.abort();
        }
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}
