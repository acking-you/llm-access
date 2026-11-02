//! Real outer gateway -> managed protocol -> Grok adapter -> HTTP fixture.
//! Only account credentials and the two remote providers are fixtures.
use llm_access_core::{store::ManagedAccountProvider, usage::ModerationFallbackTrace};
use llm_access_cursor_protocol::providers::grok::GrokProvider;
use llm_access_managed_protocol::{provider::*, registry::ProviderRegistry};
use serde_json::Value;

use super::*;

struct Pool;
#[async_trait::async_trait]
impl ManagedAccountPool for Pool {
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        assert_eq!(upstream, ManagedAccountProvider::Grok);
        vec![ManagedCredential {
            upstream,
            account_name: "fixture".into(),
            access_token: "fixture-token".into(),
            selected_team_id: None,
            refresh_token: None,
            api_key: None,
            grok_bot_inference_renewal_credential: None,
            expires_at_ms: None,
            issuer: None,
            client_id: None,
            proxy: None,
        }]
    }
    fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
        Some(vec!["grok-4.7".into()].into())
    }
    fn try_acquire(
        &self,
        _: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        Ok(Arc::new(()))
    }
    async fn refresh(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
        panic!("unexpected refresh")
    }
}
struct Registry(Arc<GrokProvider>);
impl ProviderRegistry for Registry {
    fn provider(&self, name: &str) -> Option<Arc<dyn Provider>> {
        (name == "grok").then(|| self.0.clone() as Arc<dyn Provider>)
    }
    fn all_supported_models(&self) -> Vec<(String, String)> {
        vec![("grok-4.7".into(), "grok".into())]
    }
    fn provider_for_model(&self, _: &str) -> Option<Arc<dyn Provider>> {
        Some(self.0.clone())
    }
}
async fn authenticated_fixture(
    mut request: Request<Body>,
    next: axum::middleware::Next,
) -> Response {
    assert_eq!(request.headers()[header::AUTHORIZATION], "Bearer cursor-secret");
    // This is the authenticated metadata normally created by the data-plane gate.
    // The shared Responses path must therefore exercise PlaintextOnly conversion.
    let trace = ModerationFallbackTrace {
        request_chain: None,
        trigger: "key_route".into(),
        invocation_id: "fixture".into(),
        source_usage_event_id: "source".into(),
        cursor_usage_event_id: "managed".into(),
        review_id: String::new(),
        source_key_id: "key".into(),
        source_provider: "codex".into(),
    };
    let context = ManagedRequestContext::new(
        ManagedRouteMetadata {
            key_id: "fixture".into(),
            key_name: "fixture".into(),
            account_group_id_at_event: None,
            route_strategy_at_event: "auto".into(),
            moderation_enabled: false,
        },
        ManagedRequestMetadata {
            moderation_fallback: Some(trace),
            ..Default::default()
        },
        Arc::new(Pool),
        Arc::new(()),
    );
    request.extensions_mut().insert(context);
    let response = next.run(request).await;
    if !response.status().is_success() {
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, 1024 * 1024)
            .await
            .expect("valid replay fixture");
        eprintln!("managed fixture {}: {}", parts.status, String::from_utf8_lossy(&bytes));
        Response::from_parts(parts, Body::from(bytes))
    } else {
        response
    }
}
async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("valid replay fixture");
    let base = format!("http://{}", listener.local_addr().expect("valid replay fixture"));
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("valid replay fixture");
    });
    (base, task)
}
fn native_reasoning() -> Value {
    json!({"type":"reasoning","id":"rs_native","summary":[{"type":"summary_text","text":"read file"}],"encrypted_content":"grok-native-cipher"})
}
async fn call(
    state: super::super::super::ProviderState,
    kiro: bool,
    compact: bool,
    body: Value,
) -> Value {
    let endpoint = if kiro {
        "/api/kiro-gateway/v1/messages"
    } else if compact {
        "/v1/responses/compact"
    } else {
        "/v1/responses"
    };
    let request = Request::builder()
        .method("POST")
        .uri(endpoint)
        .header(
            header::AUTHORIZATION,
            if kiro { "Bearer valid-secret" } else { "Bearer codex-secret" },
        )
        .header(header::CONTENT_TYPE, "application/json")
        .header("session-id", "grok-replay-session")
        .body(Body::from(body.to_string()))
        .expect("valid replay fixture");
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        super::super::super::provider_entry(state, request),
    )
    .await
    .expect("valid replay fixture");
    let status = response.status();
    let bytes =
        tokio::time::timeout(Duration::from_secs(10), to_bytes(response.into_body(), 1024 * 1024))
            .await
            .expect("valid replay fixture")
            .expect("valid replay fixture");
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).expect("valid replay fixture")
}

#[tokio::test]
async fn codex_and_kiro_replay_grok_tools_and_reasoning_through_real_fallback() {
    let _env = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("valid replay fixture");
    let observed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let capture = observed.clone();
    let upstream = Router::new().route("/v1/responses", post(move |headers: HeaderMap, Json(body): Json<Value>| {
        let capture = capture.clone();
        async move {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-token");
            capture.lock().expect("valid replay fixture").push(body.clone());
            let finish = body["instructions"].as_str().is_some_and(|text| text.contains("context compaction operation")) || body["tool_choice"] == "none" || body["input"].as_array().expect("valid replay fixture").iter().any(|item| item["type"] == "function_call_output");
            let output = if finish {
                json!([{"type":"message","id":"msg_native","role":"assistant","status":"completed","content":[{"type":"output_text","text":"portable result"}]}])
            } else {
                json!([native_reasoning(), {"type":"function_call","id":"fc_native","call_id":"call_native","name":"view","arguments":"{\"path\":\"file\"}","status":"completed"}])
            };
            let response = json!({"id":"resp_native","object":"response","status":"completed","model":"grok-4.7","output":output,"usage":{"input_tokens":12,"input_tokens_details":{"cached_tokens":4},"output_tokens":5}});
            if body["stream"] == true {
                let mut stream = String::new();
                for (i, item) in response["output"].as_array().expect("valid replay fixture").iter().enumerate() {
                    stream.push_str(&format!("data: {}\n\n", json!({"type":"response.output_item.added","output_index":i,"item":item})));
                    if item["type"] == "message" {
                        stream.push_str(&format!("data: {}\n\n", json!({"type":"response.output_text.delta","output_index":i,"content_index":0,"item_id":item["id"],"delta":item["content"][0]["text"]})));
                    }
                    stream.push_str(&format!("data: {}\n\n", json!({"type":"response.output_item.done","output_index":i,"item":item})));
                }
                stream.push_str(&format!("data: {}\n\ndata: [DONE]\n\n", json!({"type":"response.completed","response":response})));
                ([(header::CONTENT_TYPE,"text/event-stream")], stream).into_response()
            } else { Json(response).into_response() }
        }
    }));
    let (base, upstream_task) = serve(upstream).await;
    let provider = GrokProvider::with_endpoint(format!("{base}/v1"), "1.0.45".into());
    let app = llm_access_managed_protocol::server::app(Arc::new(Registry(Arc::new(provider))))
        .layer(axum::middleware::from_fn(authenticated_fixture));
    let (managed_base, managed_task) = serve(app).await;
    let native_seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let capture = native_seen.clone();
    let (native_base, native_task) = serve(Router::new().route(
        "/generateAssistantResponse",
        post(move |Json(body): Json<Value>| {
            capture.lock().expect("valid replay fixture").push(body);
            async {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "300")],
                    Json(json!({"message":"rate limit exceeded"})),
                )
            }
        }),
    ))
    .await;
    std::env::set_var("KIRO_UPSTREAM_BASE_URL", native_base);
    for kiro in [false, true] {
        let store = Arc::new(RecordingControlStore::default());
        store
            .codex_fallback
            .lock()
            .expect("valid replay fixture")
            .enabled = true;
        let mut state = super::super::super::ProviderState::new_with_config_store(
            store.clone(),
            Arc::new(EmptyProviderRouteStore),
            Arc::new(StaticAdminConfigStore {
                config: AdminRuntimeConfig {
                    moderation_fallback_base_url: managed_base.clone(),
                    moderation_fallback_api_key: "cursor-secret".into(),
                    ..Default::default()
                },
            }),
        );
        if kiro {
            state.route_store = Arc::new(StaticRouteStore {
                // Keep the native account unavailable beyond the affinity wait
                // budget so every replay turn exercises the fallback protocol.
                kiro_route: ProviderKiroRoute {
                    rate_limit_cooldown_seconds: 300,
                    ..static_kiro_route()
                },
                codex_route: codex_route_for_account("unused", "unused"),
            });
        }
        let gate = crate::moderation::ModerationGate::new(store.clone());
        gate.reload().await.expect("valid replay fixture");
        state.set_moderation_gate(gate);
        let mut body = if kiro {
            json!({"model":"claude-sonnet-4-6","max_tokens":16384,"stream":false,"thinking":{"type":"enabled","budget_tokens":8192},"messages":[{"role":"user","content":"read file"}],"tools":[{"name":"view","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}]})
        } else {
            json!({"model":"gpt-5.5","stream":false,"input":[{"role":"user","content":"read file"}],"tools":[{"type":"function","name":"view","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}]})
        };
        let first = call(state.clone(), kiro, false, body.clone()).await;
        let content = &first[if kiro { "content" } else { "output" }];
        let signature = &content[0][if kiro { "signature" } else { "encrypted_content" }];
        assert!(
            signature
                .as_str()
                .expect("valid replay fixture")
                .starts_with("grok_reasoning_v1:"),
            "{first}"
        );
        if kiro {
            body["messages"].as_array_mut().expect("valid replay fixture").extend([
                json!({"role":"assistant","content":content}),
                json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"call_native","content":"file text"}]})
            ]);
        } else {
            body["input"]
                .as_array_mut()
                .expect("valid replay fixture")
                .extend(content.as_array().expect("valid replay fixture").clone());
            body["input"].as_array_mut().expect("valid replay fixture").push(
                json!({"type":"function_call_output","call_id":"call_native","output":"file text"}),
            );
        }
        let second = call(state.clone(), kiro, false, body).await;
        assert!(second.to_string().contains("portable result"), "{second}");
        wait_for_usage_event_count(&store, 2).await;
        let events = store
            .usage_events
            .lock()
            .expect("valid replay fixture")
            .clone();
        assert_eq!(events.len(), 2, "one usage per client turn");
        assert!(events
            .iter()
            .all(|event| event.status_code == 200 && event.output_tokens == 5));
        assert!(events.iter().all(|event| event.model.as_deref()
            == Some(if kiro { "claude-sonnet-4-6" } else { "gpt-5.5" })));
        let upstream = observed
            .lock()
            .expect("valid replay fixture")
            .last()
            .expect("valid replay fixture")
            .clone();
        assert_eq!(upstream["input"][1], native_reasoning());
        assert_eq!(upstream["input"][2]["call_id"], "call_native");
        assert_eq!(upstream["input"][3]["call_id"], "call_native");
        assert_eq!(upstream["input"][3]["output"], "file text");
        if kiro {
            assert_eq!(upstream["reasoning"]["effort"], "medium");
            assert!(upstream.get("thinking").is_none());
            let native = native_seen
                .lock()
                .expect("valid replay fixture")
                .last()
                .expect("valid replay fixture")
                .to_string();
            assert!(!native.contains("grok_reasoning_v1:"));
            assert!(!native.contains("grok-native-cipher"));
            assert!(native.contains("read file"));
        } else {
            let compact = call(
                state,
                false,
                true,
                json!({"model":"gpt-5.5","input":[{"role":"user","content":"summarize this"}]}),
            )
            .await;
            assert_eq!(compact["object"], "response.compaction");
            assert_eq!(compact["output"][0]["type"], "compaction");
            assert!(compact["output"][0]["encrypted_content"]
                .as_str()
                .expect("valid replay fixture")
                .starts_with("llm_access_compaction_v1:"));
        }
    }
    std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
    upstream_task.abort();
    managed_task.abort();
    native_task.abort();
}
