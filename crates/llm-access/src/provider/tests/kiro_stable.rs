use serde_json::Value;

use super::*;

#[tokio::test]
async fn responses_refusal_rotates_only_eligible_same_account_models_before_commit() {
    use sha2::{Digest, Sha256};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let captured = bodies.clone();
    let app = Router::new()
        .route("/featureConfiguration", get(|| async {
            let key = format!("{:x}", Sha256::digest("kiro-feature-config-key-salt-3e9b1d7acreate_response_api"));
            Json(json!({"configuration":{key:"create_response"}}))
        }))
        .route("/List-Available-Models", get(|| async {
            Json(json!({"models":[
                {"modelId":"claude-opus-4.8","rateMultiplier":2.0},
                {"modelId":"claude-opus-4.7","rateMultiplier":5.0},
                {"modelId":"claude-opus-4.6","rateMultiplier":2.0},
                {"modelId":"claude-sonnet-5.5","consentStatus":"REQUIRED"},
                {"modelId":"claude-sonnet-4.6","rateMultiplier":1.0},
                {"modelId":"other-model"}
            ]}))
        }))
        .route("/v1/responses",post(move |req: Request<Body>| {
            let captured=captured.clone();
            async move {
                assert_eq!(req.headers()[header::AUTHORIZATION],"Bearer kiro-upstream-token");
                let body: Value = serde_json::from_slice(&to_bytes(req.into_body(),1024*1024).await.expect("body")).expect("json");
                let model=body["model"].as_str().expect("model");
                captured.lock().expect("captured").push(model.to_owned());
                let (piece,terminal)=if model=="claude-sonnet-4.6"{
                    (json!({"type":"response.output_text.delta","delta":"accepted by alternate"}),
                     json!({"type":"response.completed","response":{"usage":{"input_tokens":32,"output_tokens":4}}}))
                }else{
                    (json!({"type":"response.refusal.done","refusal":"synthetic refusal"}),
                     json!({"type":"response.incomplete","response":{"id":"filtered","incomplete_details":{"reason":"content_filter"}}}))
                };
                ([(header::CONTENT_TYPE,"text/event-stream")], format!("data: {piece}\n\ndata: {terminal}\n\n"))
            }
        }));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", socket.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(socket, app).await.expect("serve") });
    let env = [
        "KIRO_UPSTREAM_BASE_URL",
        "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
        "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
    ];
    for name in env {
        std::env::set_var(name, &base);
    }
    let mut traces = Vec::new();
    for stream in [false, true] {
        super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let store = Arc::new(RecordingControlStore::default());
        let state =
            super::super::ProviderState::new(store.clone(), policy_fallback_kiro_route_store());
        let request = Request::builder()
            .method("POST")
            .uri("/api/kiro-gateway/v1/messages")
            .header("x-api-key", "valid-secret")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"model":"claude-opus-4-8","max_tokens":64,"stream":stream,
                "messages":[{"role":"user","content":"A synthetic alternate trial"}]})
                .to_string(),
            ))
            .expect("request");
        let response = super::super::provider_entry(state, request).await;
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("read");
        wait_for_usage_event_count(&store, 1).await;
        let events = store.usage_events.lock().expect("events");
        let diagnostics: Value = serde_json::from_str(
            events[0]
                .routing_diagnostics_json
                .as_deref()
                .expect("trace"),
        )
        .expect("json");
        traces.push((
            status,
            String::from_utf8_lossy(&bytes).into_owned(),
            events.len(),
            diagnostics,
            std::mem::take(&mut *bodies.lock().expect("calls")),
        ));
    }
    for name in env {
        std::env::remove_var(name);
    }
    server.abort();
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    for (status, text, rows, trace, wire) in traces {
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(wire, ["claude-opus-4.8", "claude-opus-4.6", "claude-sonnet-4.6"], "{text}");
        assert!(
            text.contains("accepted by alternate") && !text.contains("synthetic refusal"),
            "{text}"
        );
        assert_eq!(rows, 1);
        let cache = &trace["kiro_cache_routing"];
        assert_eq!(cache["catalog_selection"]["candidates"], 1);
        assert_eq!(cache["catalog_selection"]["unknown"], 1);
        assert_eq!(cache["attempts"][0]["catalog"]["refreshed"], true);
        assert_eq!(cache["attempts"][0]["catalog"]["memory_hit"], false);
        let steps = &trace["kiro_policy_fallback"]["switches"];
        assert_eq!(steps[0]["selection"], "configured");
        assert_eq!(steps[0]["result"], "refused");
        assert_eq!(steps[1]["result"], "succeeded");
        for (index, step) in steps.as_array().expect("switches").iter().enumerate() {
            assert_eq!(step["sent_upstream"], true);
            assert_eq!(step["first_protocol_attempt"], index + 2);
            assert!(step.get("local_rpm").is_none());
        }
        let sends = trace["protocol_attempts"].as_array().expect("sends");
        assert_eq!(sends.len(), wire.len());
        for (row, model) in sends.iter().zip(wire) {
            assert_eq!(row["protocol"], "kiro_responses");
            assert_eq!(row["model"], model);
        }
    }
}

#[tokio::test]
async fn stable_protocol_checks_bundled_models_against_each_account_catalog() {
    use sha2::{Digest, Sha256};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    let mut outcomes = Vec::new();
    for model in ["claude-opus-4-6", "claude-opus-4-8"] {
        for available in [false, true] {
            for stream in [false, true] {
                super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
                let native_model =
                    llm_access_kiro::anthropic::converter::map_model(model).expect("bundled model");
                let calls = Arc::new(Mutex::new(Vec::new()));
                let captured = calls.clone();
                let upstream = Router::new().fallback(move |request: Request<Body>| {
                    let calls = captured.clone();
                    let native_model = native_model.clone();
                    async move {
                        let path = request.uri().path().to_string();
                        let auth = request.headers().get(header::AUTHORIZATION)
                            .and_then(|value| value.to_str().ok()).unwrap_or_default().to_string();
                        if path == "/featureConfiguration" {
                            let key = format!("{:x}", Sha256::digest("kiro-feature-config-key-salt-3e9b1d7acreate_response_api"));
                            return Json(json!({"configuration":{key:"create_response"}})).into_response();
                        }
                        let supported = available && auth == "Bearer supported-token";
                        if path == "/List-Available-Models" {
                            return Json(json!({"models":if supported {
                                vec![json!({"modelId":native_model})]
                            } else { vec![json!({"modelId":"claude-opus-5.5"})] }})).into_response();
                        }
                        calls.lock().expect("calls").push(auth);
                        if !supported {
                            return (StatusCode::NOT_FOUND, Json(json!({"message":format!("Invalid model ID: {native_model}")}))).into_response();
                        }
                        let body: Value = serde_json::from_slice(&to_bytes(request.into_body(), 1024 * 1024).await.expect("body")).expect("JSON");
                        assert_eq!(body["model"], native_model);
                        let events = format!("data: {}\n\ndata: {}\n\n",
                            json!({"type":"response.output_text.delta","delta":"same model answer"}),
                            json!({"type":"response.completed","response":{"usage":{"input_tokens":10,"output_tokens":3}}}));
                        ([(header::CONTENT_TYPE,"text/event-stream")],events).into_response()
                    }
                });
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind");
                let base = format!("http://{}", listener.local_addr().expect("address"));
                let server =
                    tokio::spawn(
                        async move { axum::serve(listener, upstream).await.expect("serve") },
                    );
                for name in [
                    "KIRO_UPSTREAM_BASE_URL",
                    "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
                    "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
                ] {
                    std::env::set_var(name, &base);
                }
                // Put five misses ahead of the only advertised account. They
                // must not exhaust a five-account generation retry budget.
                let absent = if available { 5 } else { 1 };
                let names = (0..absent).map(|i| format!("unsupported-{i}")).collect::<Vec<_>>();
                let preferred = BTreeMap::from([(model.to_string(), names.clone())]);
                let mut routes = names.iter().map(|name| kiro_route_for_account(name, name)).collect::<Vec<_>>();
                routes.push(kiro_route_for_account("supported","supported-token"));
                for route in &mut routes {
                    route.model_group_preferred_account_names = preferred.clone();
                }
                let store = Arc::new(RecordingControlStore::default());
                let state = super::super::ProviderState::new(
                    store.clone(),
                    Arc::new(StaticMultiKiroRouteStore {
                        kiro_routes: routes,
                    }),
                );
                let response = super::super::provider_entry(state.clone(), Request::builder().method("POST")
                    .uri("/api/kiro-gateway/v1/messages").header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE,"application/json")
                    .body(Body::from(json!({"model":model,"max_tokens":128,"messages":[{"role":"user","content":"Hello"}],"stream":stream}).to_string())).expect("request")).await;
                let status = response.status();
                let body = String::from_utf8(
                    to_bytes(response.into_body(), 1024 * 1024)
                        .await
                        .expect("response")
                        .to_vec(),
                )
                .expect("UTF-8");
                if !available {
                    // A new request with an entirely cold session still skips
                    // both negative entries before scheduler admission.
                    let before = state.kiro_request_scheduler.last_started_snapshot();
                    let retry = super::super::provider_entry(state.clone(), Request::builder().method("POST")
                        .uri("/api/kiro-gateway/v1/messages").header("x-api-key","valid-secret")
                        .header(header::CONTENT_TYPE,"application/json")
                        .body(Body::from(json!({"model":model,"max_tokens":128,"messages":[{"role":"user","content":"fresh session"}],"stream":stream}).to_string())).expect("retry")).await;
                    assert_eq!(retry.status(),StatusCode::BAD_REQUEST);
                    assert_eq!(state.kiro_request_scheduler.last_started_snapshot(),before);
                }
                for name in [
                    "KIRO_UPSTREAM_BASE_URL",
                    "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
                    "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
                ] {
                    std::env::remove_var(name);
                }
                server.abort();
                wait_for_usage_event_count(&store, if available { 1 } else { 2 }).await;
                let calls = calls.lock().expect("calls").clone();
                {
                    let events = store.usage_events.lock().expect("events");
                    let diagnostics: Value = serde_json::from_str(
                        events.iter().find(|event| event.account_name.as_deref()==Some("supported"))
                            .expect("usage")
                            .routing_diagnostics_json
                            .as_deref()
                            .expect("diagnostics"),
                    )
                    .expect("JSON");
                    let detail = diagnostics
                        .pointer("/request_chain/attempts/0/routing_diagnostics_json")
                        .unwrap_or(&diagnostics);
                    let attempts = detail["kiro_cache_routing"]["attempts"]
                        .as_array()
                        .expect("account history");
                    assert_eq!(attempts.len(), absent + 1);
                    for check in &attempts[..absent] {
                        assert!(check["selected_account"].as_str().expect("account").starts_with("unsupported-"));
                        assert_eq!(check["capability"],"not_listed");
                        assert_eq!(check["exit_reason"],"model_not_listed");
                    }
                    let last = &attempts[absent];
                    assert_eq!(last["selected_account"],"supported");
                    assert_eq!(last["capability"],if available {"listed"} else {"not_listed"});
                    assert_eq!(last["upstream_model"],llm_access_kiro::anthropic::converter::map_model(model).expect("model"));
                    if !available {
                        assert!(events.iter().any(|event|event.routing_diagnostics_json.as_deref().is_some_and(|json|json.contains("kiro_model_cooldown"))));
                    }
                }
                let accounts = store
                    .usage_events
                    .lock()
                    .expect("usage")
                    .iter()
                    .filter_map(|event| event.account_name.clone())
                    .collect::<Vec<_>>();
                outcomes.push((model, available, stream, status, body, calls, accounts));
            }
        }
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    for (model, available, stream, status, body, calls, accounts) in outcomes {
        assert_eq!(
            status,
            if available { StatusCode::OK } else { StatusCode::BAD_REQUEST },
            "{model} available={available} stream={stream}: {body}"
        );
        assert_eq!(
            calls,
            if available { vec!["Bearer supported-token"] } else { vec![] },
            "unsupported accounts must never receive inference"
        );
        if available {
            assert!(body.contains("same model answer"), "{body}");
            assert!(accounts.iter().all(|account| account == "supported"), "{accounts:?}");
            if stream {
                assert!(body.contains("message_stop"), "{body}");
            }
        } else {
            assert!(body.contains("model is not available for the routed accounts"), "{body}");
        }
    }
}

#[tokio::test]
async fn stable_protocol_gate_dispatches_native_or_responses_for_both_client_modes() {
    use sha2::{Digest, Sha256};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for (use_responses, toggleable, system_field) in [
        (false, false, true),
        (false, true, true),
        (true, false, true),
        (true, true, true),
        (true, true, false),
        (false, true, false),
    ] {
        super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&captured);
        let upstream = Router::new().fallback(move |request: Request<Body>| {
            let captured = Arc::clone(&seen);
            async move {
                let path = request.uri().path().to_string();
                if path == "/featureConfiguration" {
                    let key = |name: &str| format!("{:x}",Sha256::digest(format!("kiro-feature-config-key-salt-3e9b1d7a{name}")));
                    return Json(json!({"configuration":{
                        key("system_field_injection"):system_field,
                        key("create_response_api"):if use_responses { "create_response" } else { "disabled" }
                    }})).into_response();
                }
                if path == "/List-Available-Models" {
                    let mut properties = json!({"output_config":{"properties":{"effort":{
                        "enum":["low","medium","high","max"],"default":"high"
                    }}}});
                    if toggleable {
                        properties["thinking"] = json!({"properties":{"type":{"enum":["disabled","adaptive"]}}});
                    }
                    return Json(json!({"models":[{
                        "modelId":"claude-opus-5.5",
                        "additionalModelRequestFieldsSchema":{"properties":properties}
                    }]})).into_response();
                }
                let headers = request.headers().clone();
                let body: Value = serde_json::from_slice(&to_bytes(request.into_body(),2*1024*1024).await.expect("request bytes")).expect("request JSON");
                captured.lock().expect("capture").push((path.clone(),headers,body.clone()));
                if path == "/v1/responses" {
                    if body.pointer("/reasoning/summary").is_some() && body.pointer("/reasoning/type").is_none() {
                        return (StatusCode::BAD_REQUEST, Json(json!({"message":"reasoning.summary requires reasoning.type to be set for this model."}))).into_response();
                    }
                    let text = format!("data: {}\n\ndata: {}\n\n",
                        json!({"type":"response.output_text.delta","delta":"stable answer"}),
                        json!({"type":"response.completed","response":{"model":"claude-sonnet-5.5","usage":{"input_tokens":20,"output_tokens":3,"kiro:credits":{"value":0.1}}}}));
                    ([(header::CONTENT_TYPE,"text/event-stream")],text).into_response()
                } else if path == "/generateAssistantResponse" {
                    let mut bytes = Vec::new();
                    for (kind,payload) in [("assistantResponseEvent",json!({"content":"stable answer","modelId":"claude-opus-5-5"})),("metadataEvent",json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":20,"outputTokens":3}})),("meteringEvent",json!({"usage":0.1}))] {
                        llm_access_kiro::parser::frame::encode_json_frame(&mut bytes,"event",":event-type",kind,&payload);
                    }
                    ([(header::CONTENT_TYPE,"application/vnd.amazon.eventstream")],bytes).into_response()
                } else { StatusCode::NOT_FOUND.into_response() }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let base = format!("http://{}", listener.local_addr().expect("address"));
        let server =
            tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
        std::env::set_var("KIRO_UPSTREAM_BASE_URL", &base);
        std::env::set_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL", &base);
        std::env::set_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL", &base);
        let registry = Arc::new(
            crate::kiro_models::KiroModelRegistry::new(Vec::new(), vec![
                crate::kiro_models::KiroUpstreamModel {
                    model_id: "claude-opus-5.5".into(),
                    display_name: "claude-opus-5.5".into(),
                    created: 1_800_000_000,
                },
            ])
            .expect("registry"),
        );
        let mut outcomes = Vec::new();
        for stream in [false, true] {
            for display in ["omitted", "summarized", "updates"] {
                let legacy_max = display == "summarized";
                let input = match display {
                    "omitted" => json!({
                        "model": "claude-opus-5.5",
                        "thinking": {"type":"enabled", "budget_tokens":1024, "display":display},
                    }),
                    "summarized" => json!({
                        "model": "claude-opus-5-5-max",
                        "thinking": {"type":"enabled", "budget_tokens":8192, "display":display},
                    }),
                    _ => json!({
                        "model": "claude-opus-5.5",
                        "thinking": {"type":"adaptive", "display":display},
                        "output_config": {"effort":"high"},
                    }),
                };
                let mut request_body = json!({
                    "max_tokens":128, "system":"Answer concisely.",
                    "metadata":{"agent_task_type":"spectask"},
                    "messages":[{"role":"user","content":"Hello"}], "stream":stream,
                });
                request_body
                    .as_object_mut()
                    .expect("request object")
                    .extend(input.as_object().expect("controls object").clone());
                let store = Arc::new(RecordingControlStore {
                        reasoning_mode: if legacy_max {
                            llm_access_core::store::KeyReasoningMode::Default
                        } else {
                            llm_access_core::store::KeyReasoningMode::Cap
                        },
                        ..Default::default()
                    });
                let mut state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
                state.set_kiro_model_registry(registry.clone());
                let response = super::super::provider_entry(
                    state,
                    Request::builder()
                        .method("POST")
                        .uri("/api/kiro-gateway/v1/messages")
                        .header("x-api-key", "valid-secret")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(request_body.to_string()))
                        .expect("client request"),
                )
                .await;
                let status = response.status();
                let body = to_bytes(response.into_body(), 2 * 1024 * 1024)
                    .await
                    .expect("response bytes");
                let body = String::from_utf8(body.to_vec()).expect("UTF-8 response");
                wait_for_usage_event_count(&store, 1).await;
                let usage = store.usage_events.lock().expect("events");
                let details: Value = serde_json::from_str(usage[0].routing_diagnostics_json.as_deref().expect("diagnostics")).expect("JSON");
                outcomes.push((stream, status, body, details, false));
            }
        }
        for stream in [false, true] {
            let store = Arc::new(RecordingControlStore::default());
            let mut state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
            state.set_kiro_model_registry(registry.clone());
            let client_body = json!({
                "model":"claude-opus-5.5","instructions":"Answer concisely.",
                "input":"Hello", "store":false, "stream":stream, "max_output_tokens":128,
            }).to_string();
            let response = super::super::provider_entry(
                state, Request::post("/v1/responses")
                    .header("x-api-key", "valid-secret")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(client_body.clone())).expect("Responses client"),
            ).await;
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024).await.expect("body");
            let body = String::from_utf8(bytes.to_vec()).expect("UTF-8");
            wait_for_usage_event_count(&store,1).await;
            let usage = store.usage_events.lock().expect("events");
            assert_eq!(usage.len(),1, "{status} {body}");
            assert_eq!(usage[0].endpoint,"/v1/responses");
            assert_eq!(usage[0].request_body_bytes,Some(client_body.len() as i64));
            let details = serde_json::from_str(usage[0].routing_diagnostics_json.as_deref().expect("diagnostics")).expect("JSON");
            outcomes.push((stream, status, body, details, true));
        }
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
        server.abort();
        for (stream, status, body, diagnostics, responses_client) in outcomes {
            let protocol = if use_responses { "kiro_responses" } else { "kiro_generate" };
            let path = if use_responses { "/v1/responses" } else { "/generateAssistantResponse" };
            assert_eq!(diagnostics["client_protocol"], if responses_client { "openai_responses" } else { "anthropic_messages" });
            assert_eq!(diagnostics["upstream_protocol"], protocol);
            assert_eq!(diagnostics["kiro_reasoning"]["instruction_placement"], if system_field { "dedicated" } else { "history" });
            let sends = diagnostics["protocol_attempts"].as_array().expect("sends");
            assert_eq!(sends.len(), 1);
            assert_eq!(sends[0]["protocol"], protocol);
            assert_eq!(sends[0]["endpoint"], path);
            assert_eq!(sends[0]["model"], "claude-opus-5.5");
            let receipt = if use_responses {
                json!({"status":"different","reported":"claude-sonnet-5.5"})
            } else {
                json!({"status":"alias","reported":"claude-opus-5-5"})
            };
            assert_eq!(sends[0]["model_receipt"], receipt);
            assert_eq!(sends[0]["status_code"], 200);
            assert_eq!(sends[0]["outcome"], "headers_received");
            assert_eq!(sends[0]["account_name"], diagnostics["kiro_cache_routing"]["selected_account"]);
            assert_eq!(diagnostics["kiro_cache_routing"]["attempts"][0]["protocol_attempt_ids"], json!([1]));
            assert_eq!(
                status,
                StatusCode::OK,
                "responses={use_responses} toggleable={toggleable}: {body}"
            );
            assert!(body.contains("stable answer"), "{body}");
            if stream {
                assert!(body.contains(if responses_client { "response.completed" } else { "message_stop" }), "{body}");
            }
        }
        let calls = captured.lock().expect("calls");
        assert_eq!(calls.len(), 8);
        for (_, _, body) in calls.iter() {
            let field = if use_responses { "instructions" } else { "systemPrompt" };
            if system_field {
                assert_eq!(body[field], "Answer concisely.");
            } else {
                assert!(body.get(field).is_none());
                let content = if use_responses {
                    "/input/0/content"
                } else {
                    "/conversationState/history/0/userInputMessage/content"
                };
                assert_eq!(
                    body.pointer(content).and_then(Value::as_str),
                    Some("Answer concisely.")
                );
            }
        }
        for (path, _, body) in &calls[6..] {
            if use_responses {
                assert_eq!(path, "/v1/responses");
                assert!(body.get("conversationState").is_none());
            } else {
                assert_eq!(path, "/generateAssistantResponse");
                assert!(body.get("input").is_none());
            }
        }
        for ((path, headers, body), display) in calls
            .iter()
            .take(6)
            .zip(["omitted", "summarized", "updates"].into_iter().cycle())
        {
            let effort = match display {
                "omitted" => "low",
                "summarized" => "max",
                _ => "medium",
            };
            assert!(!body.to_string().contains("<max_thinking_length>"));
            assert_eq!(headers.get_all(header::ACCEPT).iter().count(), 1);
            assert_eq!(headers["x-amzn-kiro-fallback"], "0;max=0");
            if use_responses {
                assert_eq!(path, "/v1/responses");
                assert_eq!(body["model"], "claude-opus-5.5");
                assert_eq!(
                    body["reasoning"],
                    if toggleable {
                        json!({"type":"adaptive","effort":effort,"summary":if display == "updates" { "summarized" } else { display }})
                    } else {
                        json!({"effort":effort})
                    }
                );
                assert_eq!(body["metadata"]["kiro:agent_task_type"], "spectask");
                assert_eq!(body["metadata"]["kiro:mode_identifier"], "spec");
                assert!(headers.get("x-amzn-kiro-mode-identifier").is_none());
                assert_eq!(headers[header::ACCEPT], "text/event-stream");
                assert_eq!(headers["x-amzn-kiro-origin"], "AI_EDITOR");
                assert_eq!(headers["x-amzn-kiro-profile"], "arn:aws:kiro:test");
            } else {
                assert_eq!(path, "/generateAssistantResponse");
                assert_eq!(headers["x-amzn-kiro-mode-identifier"], "spec");
                assert_eq!(headers[header::ACCEPT], "application/vnd.amazon.eventstream");
                assert_eq!(
                    body["additionalModelRequestFields"],
                    if toggleable {
                        json!({"thinking":{"type":"adaptive"},"output_config":{"effort":effort}})
                    } else {
                        json!({"output_config":{"effort":effort}})
                    }
                );
                assert!(body
                    .pointer("/additionalModelRequestFields/thinking/display")
                    .is_none());
            }
        }
    }
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
}

#[tokio::test]
async fn suspension_is_account_scoped_and_audited_without_replaying_a_denied_request() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let upstream = Router::new().route(
        "/generateAssistantResponse",
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(
                    json!({"__type":"AccessDeniedException","reason":"TEMPORARILY_SUSPENDED"}),
                ),
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fixture");
    std::env::set_var(
        "KIRO_UPSTREAM_BASE_URL",
        format!("http://{}", listener.local_addr().expect("address")),
    );
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    let store = Arc::new(RecordingControlStore::default());
    let routes = Arc::new(StaticMultiKiroRouteStore {
        kiro_routes: vec![kiro_route_for_account("blocked", "fixture")],
    });
    let state = super::super::ProviderState::new(store.clone(), routes);
    let response = super::super::provider_entry(state, Request::builder().method("POST")
        .uri("/api/kiro-gateway/v1/messages").header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}]}).to_string())).expect("request")).await;
    let status = response.status();
    let _body = to_bytes(response.into_body(), 65536).await.expect("denial");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    server.abort();
    assert_eq!(status, StatusCode::FORBIDDEN);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("usage");
    let event = events.first().expect("denial usage");
    assert_eq!(event.account_name.as_deref(), Some("blocked"));
    assert_eq!(event.retry.same_account_retry_count, 0);
    let diagnostics = event.routing_diagnostics_json.as_deref().expect("routing");
    assert!(diagnostics.contains("account_suspended"));
    assert!(diagnostics.contains("TEMPORARILY_SUSPENDED"));
    // This read-only fixture has no account writer. A storage failure must
    // never appear as a successful disable in the audit trail.
    assert!(diagnostics.contains("account_disable_failed"));
    assert!(!diagnostics.contains("fixture"));
}

#[tokio::test]
async fn kiro_short_429_recovers_on_fourth_call_without_changing_account() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let upstream = spawn_fake_kiro_rate_limit_route_then_success_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", upstream);
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticMultiKiroRouteStore {
            kiro_routes: vec![kiro_route_for_account("recover", "kiro-rate-recover-token")],
        }),
    );
    let response = super::super::provider_entry(state, Request::builder().method("POST")
        .uri("/api/kiro-gateway/v1/messages").header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}]}).to_string())).expect("request")).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert!(String::from_utf8_lossy(&body).contains("hello"));
    let calls = captured.requests.lock().expect("calls");
    assert_eq!(calls.len(), 4);
    assert!(calls
        .iter()
        .all(|call| call.authorization.as_deref() == Some("Bearer kiro-rate-recover-token")));
    drop(calls);
    wait_for_usage_event_count(&store, 1).await;
    let events = store.usage_events.lock().expect("events");
    assert_eq!(events[0].account_name.as_deref(), Some("recover"));
    assert_eq!(events[0].retry.same_account_retry_count, 3);
    assert_eq!(events[0].retry.same_account_retry_delay_ms, 6);
    assert_eq!(events[0].quota_failover_count, 0);
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

async fn retry_across_accounts(success_on: Option<usize>) -> (StatusCode, String, Vec<String>) {
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let recorded = calls.clone();
    let upstream = Router::new().route(
        "/generateAssistantResponse",
        post(move |request: Request<Body>| {
            let recorded = recorded.clone();
            async move {
                let account = request
                    .headers()
                    .get(header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                let attempt = {
                    let mut calls = recorded.lock().expect("calls");
                    calls.push(account);
                    calls.len()
                };
                if success_on == Some(attempt) {
                    let body = kiro_eventstream_body(vec![
                        kiro_event_frame("assistantResponseEvent", &json!({"content":"recovered"})),
                        kiro_event_frame(
                            "contextUsageEvent",
                            &json!({"contextUsagePercentage":0.01}),
                        ),
                        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
                    ]);
                    return Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
                        .body(Body::from(body))
                        .expect("success response");
                }
                Response::builder()
                    .status(StatusCode::TOO_MANY_REQUESTS)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-amzn-kiro-ratelimit-retry-after", "1")
                    .body(Body::from(r#"{"message":"Too many requests"}"#))
                    .expect("throttle response")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", base);
    let routes = [("retry-a", "token-a"), ("retry-b", "token-b"), ("retry-c", "token-c")]
        .map(|(name, token)| kiro_route_for_account(name, token));
    let state = super::super::ProviderState::new(
        Arc::new(RecordingControlStore::default()),
        Arc::new(StaticMultiKiroRouteStore {
            kiro_routes: routes.to_vec(),
        }),
    );
    let response = super::super::provider_entry(state, Request::builder().method("POST")
        .uri("/api/kiro-gateway/v1/messages").header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}]}).to_string())).expect("request")).await;
    let status = response.status();
    let body = String::from_utf8(
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .expect("response")
            .to_vec(),
    )
    .expect("UTF-8");
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    server.abort();
    let calls = calls.lock().expect("calls").clone();
    (status, body, calls)
}

#[tokio::test]
async fn kiro_retries_each_account_before_recovering_on_a_later_account() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, body, calls) = retry_across_accounts(Some(9)).await;
    assert_eq!(status, StatusCode::OK, "{body}; calls={calls:?}");
    assert!(body.contains("recovered"));
    assert_eq!(calls.len(), 9);
    assert!(calls[..4].iter().all(|account| account == &calls[0]));
    assert!(calls[4..8].iter().all(|account| account == &calls[4]));
    assert_ne!(calls[0], calls[4]);
    assert_ne!(calls[8], calls[0]);
    assert_ne!(calls[8], calls[4]);
}

#[tokio::test]
async fn kiro_total_attempt_budget_includes_retries_and_account_changes() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let (status, _, calls) = retry_across_accounts(None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.len(), 10);
    assert!(calls[..4].iter().all(|account| account == &calls[0]));
    assert!(calls[4..8].iter().all(|account| account == &calls[4]));
    assert!(calls[8..].iter().all(|account| account == &calls[8]));
    assert_ne!(calls[0], calls[4]);
    assert_ne!(calls[8], calls[0]);
    assert_ne!(calls[8], calls[4]);
}

#[tokio::test]
async fn kiro_stream_keeps_connection_alive_during_runtime_retry_hint() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env");
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = attempts.clone();
    let upstream = Router::new().route(
        "/generateAssistantResponse",
        post(move || {
            let attempts = seen.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                let body = if attempt == 0 {
                    let first = kiro_event_frame(
                        "contextUsageEvent",
                        &json!({"contextUsagePercentage":0.01}),
                    );
                    let error = kiro_exception_frame(
                        "ThrottlingException",
                        &json!({"message":"busy","retryAfterMilliseconds":15_000}).to_string(),
                    );
                    Body::from_stream(async_stream::stream! {
                        yield Ok::<_, std::io::Error>(Bytes::from(first));
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        yield Ok(Bytes::from(error));
                    })
                } else {
                    Body::from(kiro_eventstream_body(vec![
                        kiro_event_frame("assistantResponseEvent", &json!({"content":"recovered"})),
                        kiro_event_frame(
                            "contextUsageEvent",
                            &json!({"contextUsagePercentage":0.01}),
                        ),
                        kiro_event_frame("meteringEvent", &json!({"unit":"credit","usage":0.25})),
                    ]))
                };
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/vnd.amazon.eventstream")
                    .body(body)
                    .expect("upstream response")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", base);
    let state = super::super::ProviderState::new(
        Arc::new(RecordingControlStore::default()),
        static_kiro_route_store(),
    );
    let response = super::super::provider_entry(state, Request::builder().method("POST")
        .uri("/api/kiro-gateway/v1/messages").header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"model":"claude-sonnet-4-6","max_tokens":128,"messages":[{"role":"user","content":"hello"}],"stream":true}).to_string())).expect("request")).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut chunks = response.into_body().into_data_stream();
    let first = chunks
        .next()
        .await
        .expect("initial comment")
        .expect("chunk");
    assert_eq!(&first[..], b": keep-alive\n\n");

    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let heartbeat = chunks
        .next()
        .await
        .expect("retry heartbeat")
        .expect("chunk");
    assert!(
        heartbeat == Bytes::from_static(b": keep-alive\n\n")
            || heartbeat == Bytes::from_static(b": keepalive\n\n")
    );
    assert!(start.elapsed() >= Duration::from_secs(9));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();

    let mut body = Vec::new();
    while let Some(chunk) = chunks.next().await {
        body.extend_from_slice(&chunk.expect("stream chunk"));
    }
    assert!(String::from_utf8_lossy(&body).contains("recovered"));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    server.abort();
}

#[tokio::test]
async fn responses_refusal_preserves_diagnostics_and_the_next_turn() {
    use sha2::{Digest, Sha256};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    super::super::kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests();
    let calls = Arc::new(AtomicUsize::new(0));
    let captured = calls.clone();
    let upstream = Router::new()
        .route(
            "/featureConfiguration",
            get(|| async {
                let key = format!(
                    "{:x}",
                    Sha256::digest("kiro-feature-config-key-salt-3e9b1d7acreate_response_api")
                );
                Json(json!({"configuration":{key:"create_response"}}))
            }),
        )
        .route(
            "/List-Available-Models",
            get(|| async { Json(json!({"models":[{"modelId":"claude-opus-5.5"}]})) }),
        )
        .route(
            "/v1/responses",
            post(move || {
                let filtered = captured.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    let terminal = if filtered {
                        json!({"type":"response.incomplete","response":{"id":"resp-filter",
                        "incomplete_details":{"reason":"content_filter"}}})
                    } else {
                        json!({"type":"response.completed","response":{"id":"resp-text"}})
                    };
                    let text = if filtered {
                        "Unavailable for this turn. Bearer private-value"
                    } else {
                        "Try a still image."
                    };
                    let events = format!(
                        "data: {}\n\ndata: {}\n\n",
                        json!({"type":"response.refusal.done","refusal":text}),
                        terminal
                    );
                    (
                        [
                            (header::CONTENT_TYPE, "text/event-stream"),
                            (header::HeaderName::from_static("x-amzn-requestid"), "request-123"),
                        ],
                        events,
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.expect("serve") });
    let env = [
        "KIRO_UPSTREAM_BASE_URL",
        "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
        "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
    ];
    for name in env {
        std::env::set_var(name, &base);
    }
    let store = Arc::new(RecordingControlStore::default());
    let gate = crate::moderation::ModerationGate::new(store.clone());
    gate.reload().await.expect("load moderation");
    let mut state = super::super::ProviderState::new(store.clone(), static_kiro_route_store());
    state.set_moderation_gate(gate);
    let registry = crate::kiro_models::KiroModelRegistry::new(Vec::new(), vec![
        crate::kiro_models::KiroUpstreamModel {
            model_id: "claude-opus-5.5".into(),
            display_name: "claude-opus-5.5".into(),
            created: 1_800_000_000,
        },
    ])
    .expect("model registry");
    state.set_kiro_model_registry(Arc::new(registry));
    for (expected, stream) in [("refusal", true), ("end_turn", false)] {
        let request = Request::builder().method("POST").uri("/v1/messages")
            .header("x-api-key", "valid-secret").header("x-session-id", "responses-filter-session")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({"model":"claude-opus-5.5","max_tokens":128,
                "messages":[{"role":"user","content":"Make a video of a mountain."}],"stream":stream}).to_string()))
            .expect("request");
        let response = super::super::provider_entry(state.clone(), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let body = std::str::from_utf8(&body).expect("UTF-8");
        assert!(body.contains(&format!(r#""stop_reason":"{expected}""#)), "{body}");
        assert!(!body.contains("private-value"), "{body}");
        if !stream {
            assert!(body.contains("Try a still image."), "{body}");
        }
    }
    for name in env {
        std::env::remove_var(name);
    }
    server.abort();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(store
        .moderation_records
        .lock()
        .expect("moderation records")
        .is_empty());
    wait_for_usage_event_count(&store, 2).await;
    let usage = store.usage_events.lock().expect("Usage");
    let filtered = usage
        .iter()
        .find(|event| event.status_code == 403)
        .expect("refused usage");
    let details: Value = serde_json::from_str(
        filtered
            .routing_diagnostics_json
            .as_deref()
            .expect("diagnostics"),
    )
    .expect("JSON");
    let evidence = &details["kiro_refusals"][0];
    assert_eq!(evidence["terminal_event"], "response.incomplete");
    assert_eq!(evidence["incomplete_reason"], "content_filter");
    assert_eq!(evidence["upstream_request_id"], "request-123");
    assert_eq!(evidence["response_id"], "resp-filter");
    assert_eq!(evidence["message"], "Unavailable for this turn. Bearer [redacted]");
}

#[test]
fn discovery_and_rotation_share_identity_slots_and_skip_cached_misses() {
    use llm_access_kiro::scheduler::KiroRequestScheduler;

    use super::super::kiro_capabilities::{discovery_lease, model_available, reject_model};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    let scheduler = KiroRequestScheduler::new();
    let mut route = kiro_route_for_account("catalog-lease-account", "test");
    route.account_request_max_concurrency = Some(2);
    route.account_request_min_start_interval_ms = Some(0);
    let mut alias = route.clone();
    alias.account_name = "alias".into();
    alias.account_request_max_concurrency = Some(5);
    let mut routes = [route, alias];
    super::super::kiro_dispatch::normalize_kiro_limits(&mut routes);
    let primary = scheduler
        .try_acquire(&routes[0].routing_identity, 2, 0, std::time::Instant::now())
        .expect("generation");
    let checked = discovery_lease(&scheduler, &routes[1]).expect("second slot");
    assert!(discovery_lease(&scheduler, &routes[1]).is_none());
    assert!(scheduler
        .try_acquire(&routes[0].routing_identity, 2, 0, std::time::Instant::now())
        .is_err());
    drop(checked);
    assert!(discovery_lease(&scheduler, &routes[0]).is_some());
    drop(primary);
    reject_model(&routes[0], "a");
    assert_eq!(model_available(&routes[1], "a"), Some(false));
    assert_eq!(model_available(&routes[0], "b"), None);
    assert_eq!(model_available(&kiro_route_for_account("other", "other"), "a"), None);
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "isolated local Kiro endpoints")]
async fn missing_opus_and_fable_use_only_authorized_native_directory_entries() {
    use sha2::{Digest, Sha256};

    use super::super::{
        kiro_capabilities::clear_kiro_runtime_capability_cache_for_tests, provider_entry,
        ProviderState,
    };
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let app = Router::new().fallback(move |req: Request<Body>| {
        let seen = seen.clone();
        async move {
            let path = req.uri().path();
            let auth = req.headers()[header::AUTHORIZATION]
                .to_str().expect("auth").to_owned();
            if path == "/featureConfiguration" {
                let key = format!("{:x}", Sha256::digest(
                    "kiro-feature-config-key-salt-3e9b1d7acreate_response_api"
                ));
                return Json(json!({"configuration":{key:"create_response"}})).into_response();
            }
            if path == "/List-Available-Models" {
                if auth.ends_with("-unknown") {
                    return StatusCode::SERVICE_UNAVAILABLE.into_response();
                }
                let mut models = vec![
                    json!({"modelId":"claude-opus-4.6"}),
                    json!({"modelId":"claude-opus-6","consentStatus":"REQUIRED"}),
                    json!({"modelId":"claude-opus-6.0"}),
                ];
                if auth.ends_with("-strong") {
                    models.push(json!({"modelId":"claude-opus-5.5"}));
                }
                if auth.ends_with("-exact") {
                    models.push(json!({"modelId":"claude-fable-5.1"}));
                    models.push(json!({"modelId":"claude-fable-5-2"}));
                }
                return Json(json!({"models":models})).into_response();
            }
            let bytes = to_bytes(req.into_body(), 1_048_576).await.expect("body");
            let b: Value = serde_json::from_slice(&bytes).expect("JSON");
            let wire_model = b["model"].as_str().unwrap_or("-").to_owned();
            seen.lock().expect("captured").push((auth, wire_model));
            let events = format!(
                "data: {}\n\ndata: {}\n\n",
                json!({"type":"response.output_text.delta","delta":"catalog hit"}),
                json!({"type":"response.completed","response":{"usage":{"input_tokens":12,"output_tokens":2}}}),
            );
            ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
        }
    });
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}", socket.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(socket, app).await.expect("server") });
    let env = [
        "KIRO_UPSTREAM_BASE_URL",
        "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
        "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
    ];
    for var in env {
        std::env::set_var(var, &base);
    }
    let mut results = Vec::new();
    for (model, stream, enabled, exact, manual, expected) in [
        ("claude-fable-5-1", false, true, false, false, "claude-opus-5.5"),
        ("claude-fable-5-2", true, true, false, false, "claude-opus-5.5"),
        ("claude-fable-5.2", false, true, true, false, "claude-fable-5-2"),
        ("claude-fable-5-2", false, false, false, false, ""),
        ("claude-opus-5.6", true, true, false, false, "claude-opus-5.5"),
        ("claude-fable-5.1", false, true, false, false, "claude-opus-5.5"),
        ("claude-fable-5.1", true, true, true, false, "claude-fable-5.1"),
        ("claude-fable-5.1", false, false, false, false, ""),
        ("claude-opus-5-6", false, true, false, true, "claude-opus-4.6"),
    ] {
        clear_kiro_runtime_capability_cache_for_tests();
        let store = Arc::new(RecordingControlStore::default());
        let mut routes = vec![
            kiro_route_for_account("standard", "test-standard"),
            kiro_route_for_account("strong", "test-strong"),
        ];
        if exact {
            routes.push(kiro_route_for_account("exact", "test-exact"));
        } else if model == "claude-fable-5.1" && enabled {
            routes.push(kiro_route_for_account("unknown", "test-unknown"));
        }
        for route in &mut routes {
            route.policy_fallback_enabled = enabled;
            if manual {
                route.model_name_map_json = json!({(model):"claude-opus-4-6"}).to_string();
            }
        }
        let state = ProviderState::new(
            store.clone(),
            Arc::new(StaticMultiKiroRouteStore {
                kiro_routes: routes,
            }),
        );
        // Repeat with the now-warm catalog. Neither pass may send a discovery
        // placeholder.
        for _ in 0..2 {
            let request = Request::builder()
                .method("POST")
                .uri("/api/kiro-gateway/v1/messages")
                .header("x-api-key", "valid-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"model":model,"max_tokens":64,"stream":stream,
                "messages":[{"role":"user","content":"fixture question"}]})
                    .to_string(),
                ))
                .expect("request");
            let before = store.usage_events.lock().expect("events").len();
            let response = provider_entry(state.clone(), request).await;
            let status = response.status();
            let output = to_bytes(response.into_body(), 1_048_576)
                .await
                .expect("response");
            if status.is_success() {
                wait_for_usage_event_count(&store, before + 1).await;
            }
            let events = store.usage_events.lock().expect("usage");
            let trace: Value = events
                .last()
                .and_then(|e| e.routing_diagnostics_json.as_deref())
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_default();
            results.push((
                model,
                expected,
                status,
                String::from_utf8_lossy(&output).to_string(),
                std::mem::take(&mut *calls.lock().expect("calls")),
                trace,
            ));
        }
    }
    for var in env {
        std::env::remove_var(var);
    }
    clear_kiro_runtime_capability_cache_for_tests();
    server.abort();
    for (model, expected, status, output, wire, trace) in results {
        if expected.is_empty() {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{output}");
            assert!(wire.is_empty());
            continue;
        }
        assert_eq!(status, StatusCode::OK, "{model} {output}");
        assert!(output.contains(model) && output.contains("catalog hit"), "{output}");
        assert_eq!(wire.len(), 1, "{model} {wire:?}");
        assert_eq!(wire[0].1, expected, "{model} {wire:?}");
        assert_eq!(trace["protocol_attempts"][0]["model"], expected);
        let local = &trace["kiro_catalog_discovery"]["substitute"];
        if expected == "claude-opus-5.5" {
            assert!(wire[0].0.ends_with("-strong"));
            assert_eq!(local["model"], expected);
            assert_eq!(local["accounts"], 1);
            let reason =
                if model == "claude-fable-5.1" { "no_verified_match" } else { "not_listed" };
            assert_eq!(local["reason"], reason, "{trace}");
            assert_eq!(trace["requested_model"], model);
            assert_eq!(trace["effective_model"], expected);
        } else {
            assert!(local.is_null(), "{local}");
        }
    }
}
