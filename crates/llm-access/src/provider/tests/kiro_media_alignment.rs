use super::*;
use crate::provider as gateway;

fn messages_request(payload: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/kiro-gateway/v1/messages")
        .header("x-api-key", "valid-secret")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .expect("messages request")
}

fn search_request(stream: bool) -> serde_json::Value {
    json!({
        "model":"claude-sonnet-4-6", "max_tokens":128, "stream":stream,
        "messages":[{"role":"user","content":"  Perform a web search for the query: Kiro docs"}],
        "tools":[{"type":"web_search_20250305","name":"web_search","max_uses":1}],
        "tool_choice":{"type":"tool","name":"web_search"}
    })
}

#[tokio::test]
async fn rejects_invalid_documents_before_upstream_even_without_strict_validation() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", base);
    for validation in [false, true] {
        for stream in [false, true] {
            for data in ["!!!!", "aGVsbG8="] {
                let mut route = static_kiro_route();
                route.request_validation_enabled = validation;
                let routes = Arc::new(StaticRouteStore {
                    codex_route: codex_route_for_account("codex-a", "upstream-token"),
                    kiro_route: route,
                });
                let store = Arc::new(RecordingControlStore::default());
                let state = gateway::ProviderState::new(store.clone(), routes);
                let response = gateway::provider_entry(
                    state,
                    messages_request(json!({
                        "model":"claude-sonnet-4-6","max_tokens":128,"stream":stream,
                        "messages":[{"role":"user","content":[
                            {"type":"text","text":"Summarize"},
                            {"type":"document","name":"attachment.pdf","source":{
                                "type":"base64","media_type":"application/pdf","data":data
                            }}
                        ]}]
                    })),
                )
                .await;
                assert_eq!(response.status(), StatusCode::BAD_REQUEST);
                let body = to_bytes(response.into_body(), usize::MAX)
                    .await
                    .expect("body");
                let body = String::from_utf8(body.to_vec()).expect("UTF8");
                assert!(body.contains("document"), "{body}");
                assert!(!body.contains(data));
                wait_for_usage_event_count(&store, 1).await;
                let events = store.usage_events.lock().expect("usage");
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].status_code, 400);
            }
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    assert!(captured.requests.lock().expect("requests").is_empty());
}

#[tokio::test]
async fn custom_search_tools_survive_single_and_mixed_tool_generation() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", base);
    for stream in [false, true] {
        for mixed in [false, true] {
            let mut payload = search_request(stream);
            payload["tools"] = json!([{
                "name":"web_search", "description":"Client search",
                "input_schema":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}
            }]);
            if mixed {
                payload["tools"].as_array_mut().expect("tools").push(json!({
                    "name":"read_file", "description":"Client file read",
                    "input_schema":{"type":"object","properties":{"path":{"type":"string"}}}
                }));
            }
            let store = Arc::new(RecordingControlStore::default());
            let state = gateway::ProviderState::new(store.clone(), static_kiro_route_store());
            let response = gateway::provider_entry(state, messages_request(payload)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let _body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let requests = captured.requests.lock().expect("requests");
            let request = requests.last().expect("generate request");
            assert_eq!(request.path, "/generateAssistantResponse");
            let tools = request.body["conversationState"]["currentMessage"]["userInputMessage"]
                ["userInputMessageContext"]["tools"]
                .as_array()
                .expect("tools");
            assert_eq!(tools.len(), if mixed { 2 } else { 1 });
            assert_eq!(tools[0]["toolSpecification"]["name"], "web_search");
            assert_eq!(
                tools[0]["toolSpecification"]["inputSchema"]["json"]["required"],
                json!(["query"])
            );
            drop(requests);
            wait_for_usage_event_count(&store, 1).await;
            assert_eq!(store.usage_events.lock().expect("usage")[0].status_code, 200);
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}

#[tokio::test]
async fn unsupported_hosted_search_constraints_return_retryable_error_before_upstream() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env lock");
    let captured = Arc::new(CapturedKiroUpstream::default());
    let base = spawn_fake_kiro_upstream(captured.clone()).await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", base);
    for stream in [false, true] {
        for mixed in [false, true] {
            let mut payload = search_request(stream);
            payload["tools"][0]["allowed_domains"] = json!(["kiro.dev"]);
            payload["messages"][0]["content"] = json!("Answer my question, searching if needed");
            payload["tool_choice"] = json!({"type":"auto"});
            if mixed {
                payload["tools"].as_array_mut().expect("tools").push(json!({
                    "name":"read_file", "input_schema":{"type":"object"}
                }));
            }
            let store = Arc::new(RecordingControlStore::default());
            let state = gateway::ProviderState::new(store.clone(), static_kiro_route_store());
            let response = gateway::provider_entry(state, messages_request(payload)).await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            assert!(String::from_utf8_lossy(&body).contains("usage_id"));
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].status_code, 503);
            assert_eq!(
                events[0].error_class.as_deref(),
                Some("kiro_hosted_web_search_unsupported")
            );
            assert!(events[0]
                .error_message
                .as_deref()
                .is_some_and(|message| message.contains("allowed_domains")));
            assert!(events[0].account_name.is_none());
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    assert!(captured.requests.lock().expect("requests").is_empty());
}

#[tokio::test]
async fn mcp_dispatch_accepts_current_results_and_propagates_failures() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK.lock().expect("Kiro env lock");
    let results = json!({"results":[{"title":"Kiro docs","url":"https://kiro.dev/docs/","snippet":"Documentation"}]});
    let cases = [
        (
            json!({"content":[
                {"type":"image","data":"AA==","mimeType":"image/png"},
                {"type":"text","text":"Search metadata"},
                {"type":"text","text":results.to_string()}
            ]}),
            true,
            true,
        ),
        (json!({"structuredContent":results}), true, true),
        (json!({"content":[{"type":"text","text":"{\"results\":[]}"}]}), true, false),
        (json!({"isError":true,"content":[{"type":"text","text":"search failed"}]}), false, false),
        (json!({"content":[{"type":"text","text":"malformed result"}]}), false, false),
        (json!({}), false, false),
    ];
    for stream in [false, true] {
        for (result, success, has_results) in &cases {
            let captured = Arc::new(CapturedKiroUpstream::default());
            let reply = json!({"jsonrpc":"2.0","result":result});
            let app = Router::new()
                .route(
                    "/mcp",
                    post(
                        move |state: State<Arc<CapturedKiroUpstream>>,
                              headers: HeaderMap,
                              request: Request<Body>| {
                            let reply = reply.clone();
                            async move {
                                let _ = fake_kiro_mcp(state, headers, request).await;
                                Json(reply).into_response()
                            }
                        },
                    ),
                )
                .with_state(captured.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let base = format!("http://{}", listener.local_addr().expect("address"));
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.expect("serve");
            });
            std::env::set_var("KIRO_UPSTREAM_BASE_URL", base);
            let store = Arc::new(RecordingControlStore::default());
            let state = gateway::ProviderState::new(store.clone(), static_kiro_route_store());
            let response =
                gateway::provider_entry(state, messages_request(search_request(stream))).await;
            let usage_id = response.headers()["x-llm-usage-id"]
                .to_str()
                .expect("usage id")
                .to_string();
            let expected_status = if *success { StatusCode::OK } else { StatusCode::BAD_GATEWAY };
            assert_eq!(response.status(), expected_status, "stream={stream}, result={result}");
            let body = to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let body = String::from_utf8(body.to_vec()).expect("UTF8");
            if *success {
                assert!(body.contains("web_search_tool_result"), "{body}");
                assert_eq!(body.contains("https://kiro.dev/docs/"), *has_results, "{body}");
                if stream {
                    assert!(body.contains("event: message_stop"));
                }
            } else {
                assert!(body.contains("usage_id"), "{body}");
                assert!(!body.contains("No results found"));
            }
            let requests = captured.requests.lock().expect("requests");
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].body["method"], "tools/call");
            assert_eq!(
                requests[0].body["params"],
                json!({"name":"web_search","arguments":{"query":"Kiro docs"}})
            );
            drop(requests);
            wait_for_usage_event_count(&store, 1).await;
            let events = store.usage_events.lock().expect("usage");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].status_code, i64::from(expected_status.as_u16()));
            assert_eq!(events[0].endpoint, "/v1/messages");
            assert_eq!(events[0].event_id, usage_id);
            if !success {
                assert!(events[0]
                    .error_message
                    .as_deref()
                    .is_some_and(|message| message.contains("web search returned")));
                assert!(events[0].usage_missing);
                assert_eq!(events[0].billable_tokens, 0);
            }
            server.abort();
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
}
