use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Extension, State},
    http::HeaderMap,
    response::IntoResponse,
    routing::post,
};
use llm_access_core::store::ManagedAccountProvider;
use prost::Message;
use serde_json::{Value, json};

use super::*;
use crate::{provider::*, providers::cursor::connect::encode_connect_frame};

fn token(kind: &str) -> String {
    use base64::Engine;
    format!(
        "fixture.{}.signature",
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(json!({"sub":"fixture-bot", "type":kind}).to_string())
    )
}

async fn renew(Json(body): Json<Value>) -> Json<Value> {
    assert_eq!(body["credential"], "fixture-renewal");
    Json(
        json!({"accessToken":token("backend"),"grokBotToken":token("grok_bot"),"expiresAtMs":4_102_444_800_000_u64}),
    )
}

struct Pool;
#[async_trait]
impl ManagedAccountPool for Pool {
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        if upstream != ManagedAccountProvider::GrokBot {
            return Vec::new();
        }
        vec![ManagedCredential {
            upstream,
            account_name: "bot-fixture".into(),
            access_token: token("oauth"),
            refresh_token: None,
            api_key: None,
            grok_bot_inference_renewal_credential: Some("fixture-renewal".into()),
            selected_team_id: Some(42),
            expires_at_ms: None,
            issuer: None,
            client_id: None,
            proxy: None,
        }]
    }
    fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
        Some(vec!["unrelated-agent-model".into()].into())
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

fn managed() -> ManagedRequestContext {
    ManagedRequestContext::new(
        ManagedRouteMetadata {
            key_id: "key-fixture".into(),
            key_name: "fixture".into(),
            account_group_id_at_event: None,
            route_strategy_at_event: "auto".into(),
            moderation_enabled: false,
        },
        ManagedRequestMetadata::default(),
        Arc::new(Pool),
        Arc::new(()),
    )
}

#[derive(Clone)]
struct Fixture {
    replies: Arc<Vec<Vec<proto::StreamResponse>>>,
    calls: Arc<Mutex<Vec<proto::StreamRequest>>>,
    searches: Arc<AtomicUsize>,
    trailer: bool,
    error_trailer: Option<Value>,
    gzip: bool,
}

async fn inference(
    State(state): State<Fixture>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    assert_eq!(headers["authorization"], format!("Bearer {}", token("grok_bot")));
    assert_eq!(headers["x-cursor-client-type"], "sand");
    assert_eq!(headers["x-cursor-team-id"], "42");
    assert_eq!(headers["content-type"], "application/connect+proto");
    assert_eq!(body[0], 0);
    let request = proto::StreamRequest::decode(&body[5..]).expect("request wire");
    let index = {
        let mut calls = state.calls.lock().expect("calls");
        let index = calls.len();
        calls.push(request);
        index
    };
    let mut bytes = Vec::new();
    for response in &state.replies[index] {
        let mut payload = response.encode_to_vec();
        if state.gzip {
            use std::io::Write;
            let mut gzip =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            gzip.write_all(&payload).unwrap();
            payload = gzip.finish().unwrap();
        }
        bytes.extend_from_slice(&encode_connect_frame(payload, u8::from(state.gzip)));
    }
    if state.trailer {
        let trailer = state
            .error_trailer
            .as_ref()
            .map(Value::to_string)
            .unwrap_or("{}".into());
        bytes.extend_from_slice(&encode_connect_frame(trailer.as_bytes(), 2));
    }
    let chunks: Vec<_> = bytes
        .chunks(3)
        .map(|b| Ok::<_, std::io::Error>(Bytes::copy_from_slice(b)))
        .collect();
    (
        [("content-type", "application/connect+proto")],
        Body::from_stream(futures_util::stream::iter(chunks)),
    )
        .into_response()
}

async fn search(
    State(state): State<Fixture>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(headers["authorization"], format!("Bearer {}", token("backend")));
    assert_eq!(headers["x-cursor-team-id"], "42");
    assert_eq!(body["searchTerm"], "Rust release");
    state.searches.fetch_add(1, Ordering::SeqCst);
    Json(
        json!({"answer":"A release is available", "documents":[{"url":"https://rust-lang.org/","title":"Rust","text":"Release details"}]}),
    )
}

fn text_frame(text: &str) -> proto::StreamResponse {
    proto::StreamResponse {
        text_part: Some(proto::TextStreamPart {
            text: text.into(),
            is_final: false,
        }),
        ..Default::default()
    }
}
fn usage_frame() -> proto::StreamResponse {
    proto::StreamResponse {
        extended_usage: Some(proto::ExtendedUsageInfo {
            input_tokens: 100,
            output_tokens: 9,
            cache_read_tokens: 80,
            cache_write_tokens: 5,
            max_tokens: 1000,
        }),
        ..Default::default()
    }
}
fn tool_frame(name: &str, args: &str) -> proto::StreamResponse {
    proto::StreamResponse {
        tool_call_part: Some(proto::ToolCallStreamPart {
            tool_call_id: "call-raw\nprovider-id".into(),
            tool_name: name.into(),
            args: args.into(),
            is_complete: true,
            tool_index: Some(0),
        }),
        ..Default::default()
    }
}

async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let address = listener.local_addr().expect("address");
    let task = tokio::spawn(async move { axum::serve(listener, router).await.expect("serve") });
    (format!("http://{address}"), task)
}

async fn exercise(
    path: &str,
    body: Value,
    replies: Vec<Vec<proto::StreamResponse>>,
    trailer: bool,
) -> (Result<Bytes, reqwest::Error>, crate::monitor::CompletedRequest, Fixture) {
    exercise_with_error(path, body, replies, trailer, None).await
}

async fn exercise_with_error(
    path: &str,
    body: Value,
    replies: Vec<Vec<proto::StreamResponse>>,
    trailer: bool,
    error_trailer: Option<Value>,
) -> (Result<Bytes, reqwest::Error>, crate::monitor::CompletedRequest, Fixture) {
    let fixture = Fixture {
        replies: Arc::new(replies),
        calls: Default::default(),
        searches: Default::default(),
        trailer,
        error_trailer,
        gzip: true,
    };
    let upstream = Router::new()
        .route("/sand-box/inference-credential", post(renew))
        .route(client::INFERENCE_PATH, post(inference))
        .route("/aiserver.v1.AiService/RunWebSearch", post(search))
        .route("/aiserver.v1.AiService/RunWebFetch", post(fetch))
        .with_state(fixture.clone());
    let (base, upstream_task) = serve(upstream).await;
    let mut registry = crate::Registry::new();
    registry.register_test_provider(Arc::new(GrokBotProvider {
        base,
    }));
    let (monitor, mut completions) = crate::monitor::MonitorHandle::with_completion_channel();
    let app = crate::server::app_with_monitor(Arc::new(registry), Some(monitor))
        .layer(Extension(managed()));
    let (base, app_task) = serve(app).await;
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .expect("request");
    let bytes = response.bytes().await;
    let completed = tokio::time::timeout(std::time::Duration::from_secs(5), completions.recv())
        .await
        .expect("completion timeout")
        .expect("completion");
    app_task.abort();
    upstream_task.abort();
    (bytes, completed, fixture)
}

#[tokio::test]
async fn upstream_quota_error_reaches_streaming_and_buffered_clients_and_usage() {
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            let body = if path.ends_with("messages") {
                json!({"model":"grok-bot:claude-fable-5-1","stream":streaming,"messages":[{"role":"user","content":"hi"}]})
            } else {
                json!({"model":"grok-bot:claude-fable-5-1","stream":streaming,"input":"hi"})
            };
            let (bytes, completed, _) = exercise_with_error(path, body, vec![vec![]], true,
                Some(json!({"error":{"code":"resource_exhausted","message":"Weekly allowance exhausted"}}))).await;
            let bytes =
                bytes.expect("error response must reach the client without a broken HTTP body");
            let rendered = String::from_utf8_lossy(&bytes);
            assert!(
                rendered.contains("The upstream provider is rate limited. Please retry later."),
                "{rendered}"
            );
            assert!(!rendered.contains("Weekly allowance exhausted"), "{rendered}");
            assert_eq!(completed.status, crate::monitor::RequestStatus::Failed);
            assert_eq!(completed.http_status, Some(429));
            assert!(
                completed
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("Weekly allowance exhausted")),
                "usage must retain the upstream error: {:?}",
                completed.error
            );
            if !streaming {
                assert!(rendered.contains("rate_limit_error"), "{rendered}");
            }
        }
    }
}

#[tokio::test]
async fn both_protocols_stream_and_buffer_with_real_usage_and_generic_models() {
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            let body = if path.ends_with("messages") {
                json!({"model":"grok-bot:claude-fable-5-1","max_tokens":1000,"stream":streaming,"messages":[{"role":"user","content":"hi"}]})
            } else {
                json!({"model":"grok-bot:claude-fable-5-1","max_output_tokens":1000,"stream":streaming,"input":"hi"})
            };
            let (bytes, completed, fixture) =
                exercise(path, body, vec![vec![text_frame("Hello"), usage_frame()]], true).await;
            let bytes = bytes.expect("response");
            let rendered = String::from_utf8_lossy(&bytes);
            assert!(rendered.contains("Hello"), "{rendered}");
            assert_eq!(completed.provider.as_deref(), Some("grok_bot"));
            let usage = completed.usage_provenance.expect("usage provenance");
            assert_eq!(usage.input_tokens, Some(100));
            assert_eq!(usage.uncached_input(), Some(15));
            assert_eq!(usage.cache_read_tokens, Some(80));
            assert_eq!(usage.output_tokens, Some(9));
            assert_eq!(usage.reasoning_tokens, None);
            assert_eq!(
                fixture.calls.lock().expect("calls")[0]
                    .requested_model
                    .as_ref()
                    .expect("model")
                    .model_id,
                "claude-fable-5-1"
            );
            if !streaming {
                let result: Value = serde_json::from_slice(&bytes).expect("JSON");
                if path.ends_with("responses") {
                    assert!(result["usage"].is_null());
                } else {
                    assert_eq!(result["usage"]["cache_read_input_tokens"], 80);
                }
            }
        }
    }
}

#[tokio::test]
async fn hosted_search_uses_same_account_then_continues_with_summed_usage() {
    for path in ["/v1/messages", "/v1/responses"] {
        let body = if path.ends_with("messages") {
            json!({"model":"grok-bot:grok-4.6","stream":true,"tools":[{"type":"web_search_20250305","name":"web_search"}],"messages":[{"role":"user","content":"search Rust"}]})
        } else {
            json!({"model":"grok-bot:grok-4.6","stream":true,"tools":[{"type":"web_search"}],"input":"search Rust"})
        };
        let (bytes, completed, fixture) = exercise(
            path,
            body,
            vec![
                vec![tool_frame("web_search", r#"{"query":"Rust release"}"#), usage_frame()],
                vec![text_frame("Found the release"), usage_frame()],
            ],
            true,
        )
        .await;
        let rendered = String::from_utf8_lossy(bytes.as_ref().expect("response"));
        assert!(rendered.contains("Found the release"));
        assert!(
            rendered.contains(if path.ends_with("responses") {
                "response.web_search_call.completed"
            } else {
                "web_search_tool_result"
            }),
            "{rendered}"
        );
        assert_eq!(fixture.searches.load(Ordering::SeqCst), 1);
        let calls = fixture.calls.lock().expect("calls");
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].messages.last().expect("result").role, 3);
        assert_eq!(
            calls[1]
                .messages
                .last()
                .expect("result")
                .tool_content
                .as_ref()
                .expect("content")
                .parts[0]
                .tool_call_id,
            "call-raw\nprovider-id"
        );
        assert_eq!(completed.usage_provenance.expect("usage").input_tokens, Some(200));
    }
}

#[tokio::test]
async fn missing_usage_and_truncated_stream_are_never_reported_as_zero_success() {
    let body = json!({"model":"grok-bot:future-model-v9","stream":true,"messages":[{"role":"user","content":"hi"}]});
    let (_, completed, _) =
        exercise("/v1/messages", body.clone(), vec![vec![text_frame("partial")]], false).await;
    assert_eq!(completed.status, crate::monitor::RequestStatus::Failed);
    assert_eq!(completed.usage_provenance.expect("usage").input_tokens, None);
    let (bytes, completed, _) =
        exercise("/v1/messages", body, vec![vec![text_frame("finished")]], true).await;
    assert!(bytes.is_ok());
    assert!(!completed.usage_provenance.expect("usage").complete());
}

#[test]
fn external_tool_history_keeps_protobuf_structs_signatures_and_roundtrip_ids() {
    let id = stream::public_tool_id("raw\nprovider");
    let body:MessagesRequest = serde_json::from_value(json!({"model":"arbitrary-model","grok_bot":{"max_mode":true,"parameters":{"context":"1m"}},"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"reason","signature":"real-signature"},{"type":"tool_use","id":id,"name":"read","input":{"path":"x"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":"result"}]}],"tools":[{"name":"read","input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}]})).expect("body");
    let request = request::prepare(&body, "arbitrary-model", "session").expect("prepare");
    assert_eq!(
        request.wire.messages[0].reasoning_parts[0]
            .signature
            .as_deref(),
        Some("real-signature")
    );
    assert_eq!(request.wire.messages[0].tool_calls[0].tool_call_id, "raw\nprovider");
    assert_eq!(
        request.wire.messages[1]
            .tool_content
            .as_ref()
            .expect("result")
            .parts[0]
            .tool_call_id,
        "raw\nprovider"
    );
    assert!(
        request.wire.tools[0]
            .parameters
            .as_ref()
            .expect("schema")
            .fields
            .contains_key("properties")
    );
}

#[tokio::test]
async fn native_functions_and_signed_thinking_survive_both_interfaces() {
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            let body = if path.ends_with("messages") {
                json!({"model":"grok-bot:claude-fable-5-1","stream":streaming,"messages":[{"role":"user","content":"read"}],"tools":[{"name":"read","input_schema":{"type":"object"}}]})
            } else {
                json!({"model":"grok-bot:claude-fable-5-1","stream":streaming,"input":"read","tools":[{"type":"function","name":"read","parameters":{"type":"object"}}],"grok_bot":{"max_mode":true,"parameters":{"context":"1m"}}})
            };
            let thinking = proto::StreamResponse {
                thinking_part: Some(proto::ThinkingStreamPart {
                    text: "consider".into(),
                    signature: Some("signed-upstream".into()),
                    is_final: true,
                }),
                ..Default::default()
            };
            let (bytes, completed, fixture) = exercise(
                path,
                body,
                vec![vec![thinking, tool_frame("read", r#"{"path":"file"}"#), usage_frame()]],
                true,
            )
            .await;
            let bytes = bytes.unwrap();
            assert_ne!(completed.status, crate::monitor::RequestStatus::Failed);
            let text = String::from_utf8_lossy(&bytes);
            assert!(text.contains("signed-upstream"), "{text}");
            assert!(text.contains(&stream::public_tool_id("call-raw\nprovider-id")), "{text}");
            if !streaming {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                if path.ends_with("responses") {
                    assert_eq!(value["output"][1]["name"], "read");
                    assert_eq!(value["output"][1]["type"], "function_call");
                } else {
                    assert_eq!(value["stop_reason"], "tool_use");
                    assert_eq!(value["content"][1]["name"], "read");
                }
            }
            let calls = fixture.calls.lock().unwrap();
            assert_eq!(calls[0].tools[0].name, "read");
            if path.ends_with("responses") {
                assert!(calls[0].requested_model.as_ref().unwrap().max_mode);
                assert_eq!(calls[0].requested_model.as_ref().unwrap().parameters[0].value, "1m");
            }
        }
    }
}

#[test]
fn responses_options_are_preserved_or_rejected_before_upstream_dispatch() {
    for extra in [
        json!({"max_output_tokens":-1}),
        json!({"max_output_tokens":4294967296_u64}),
        json!({"tool_choice":"required"}),
        json!({"tool_choice":"invalid"}),
        json!({"parallel_tool_calls":false}),
        json!({"tools":[{"type":"web_search","filters":{"allowed_domains":["example.com"]}}]}),
        json!({"tools":[{"type":"x_search"}]}),
    ] {
        let mut body = json!({"input":"hi"});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(request::from_responses(&body, "future-model").is_err(), "{body}");
    }
    for extra in [
        json!({"previous_response_id":"resp_old"}),
        json!({"tool_choice":"auto"}),
        json!({"tools":{}}),
        json!({"grok_bot":true}),
    ] {
        let mut body = json!({"messages":[{"role":"user","content":"hi"}]});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let body: MessagesRequest = serde_json::from_value(body).unwrap();
        assert!(request::prepare(&body, "future-model", "session").is_err());
    }
}

#[test]
fn routing_pins_bot_and_accepts_future_models_without_agent_catalog_entitlement() {
    let registry = crate::Registry::new();
    let managed = managed();
    assert_eq!(
        registry
            .provider_for_request("future-model", Some(&managed), "session")
            .unwrap()
            .name(),
        "grok_bot"
    );
    assert_eq!(
        registry
            .provider_for_model("grok-bot:claude-fable-5-1")
            .unwrap()
            .name(),
        "grok_bot"
    );
    assert_eq!(
        registry
            .provider_for_model("claude-fable-5-1")
            .unwrap()
            .name(),
        "cursor"
    );
    assert!(
        registry
            .failover_provider("grok-bot:future-model", "grok_bot", &managed)
            .is_none()
    );
    assert_eq!(
        managed
            .with_registry(Arc::new(registry))
            .with_model("future-model", None)
            .candidates(ManagedAccountProvider::GrokBot)
            .len(),
        1
    );
}

#[tokio::test]
async fn rate_limit_preserves_status_and_retry_after_without_cross_transport_fallback() {
    let router = Router::new()
        .route("/sand-box/inference-credential", post(renew))
        .route(
            client::INFERENCE_PATH,
            post(|| async {
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "37")], "quota exhausted")
            }),
        );
    let (base, server) = serve(router).await;
    let provider = GrokBotProvider {
        base,
    };
    let body: MessagesRequest = serde_json::from_value(
        json!({"model":"future-model","messages":[{"role":"user","content":"hi"}]}),
    )
    .unwrap();
    let ctx = RequestContext {
        req_id: "test".into(),
        client_request_id: None,
        stainless_helper: None,
        session_id: None,
        provider: "grok_bot".into(),
        monitor: None,
        managed_context: Some(managed()),
        claude_code: Default::default(),
        hold_http_until_live_open: false,
    };
    let response = provider.handle_messages(body, ctx).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()["retry-after"], "37");
    server.abort();
}

async fn fetch(headers: HeaderMap, Json(body): Json<Value>) -> Json<Value> {
    assert_eq!(headers["authorization"], format!("Bearer {}", token("backend")));
    assert_eq!(body["url"], "https://rust-lang.org/");
    Json(json!({"success":{"content":"The fetched page"}}))
}

#[tokio::test]
async fn hosted_fetch_continuation_retains_each_reasoning_signature_and_unknown_usage() {
    let body = json!({"model":"grok-bot:future","input":"fetch Rust","tools":[{"type":"web_fetch"}],"stream":false});
    let reasoning = |signature: &str| proto::StreamResponse {
        thinking_part: Some(proto::ThinkingStreamPart {
            text: "reason".into(),
            signature: Some(signature.into()),
            is_final: true,
        }),
        ..Default::default()
    };
    let (bytes, completed, fixture) = exercise(
        "/v1/responses",
        body,
        vec![
            vec![
                reasoning("sig1"),
                tool_frame("web_fetch", r#"{"url":"https://rust-lang.org/"}"#),
                usage_frame(),
            ],
            vec![reasoning("sig2"), text_frame("Read the page")],
        ],
        true,
    )
    .await;
    let response: Value = serde_json::from_slice(&bytes.unwrap()).unwrap();
    let reasoning: Vec<_> = response["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["type"] == "reasoning")
        .collect();
    assert_eq!(reasoning.len(), 2);
    assert_eq!(reasoning[0]["encrypted_content"], "sig1");
    assert_eq!(reasoning[1]["encrypted_content"], "sig2");
    assert!(
        completed.usage_provenance.unwrap().input_tokens.is_none(),
        "missing second-turn usage must remain unknown"
    );
    let replay = request::from_responses(&json!({"input":response["output"]}), "future").unwrap();
    let wire = request::prepare(&replay, "future", "session").unwrap();
    let signatures: Vec<_> = wire
        .wire
        .messages
        .iter()
        .flat_map(|m| &m.reasoning_parts)
        .filter_map(|p| p.signature.as_deref())
        .collect();
    assert_eq!(signatures, vec!["sig1", "sig2"]);
    assert_eq!(fixture.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn expired_unrefreshable_bot_credentials_fail_as_auth_before_inference() {
    struct Expired;
    #[async_trait]
    impl ManagedAccountPool for Expired {
        fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
            Pool.candidates(upstream)
                .into_iter()
                .map(|mut c| {
                    c.expires_at_ms = Some(1);
                    c
                })
                .collect()
        }
        fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
            None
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
            Ok(None)
        }
    }
    let metadata = managed();
    let managed = ManagedRequestContext::new(
        metadata.route.clone(),
        ManagedRequestMetadata::default(),
        Arc::new(Expired),
        Arc::new(()),
    );
    let ctx = RequestContext {
        req_id: "expired".into(),
        client_request_id: None,
        stainless_helper: None,
        session_id: None,
        provider: "grok_bot".into(),
        monitor: None,
        managed_context: Some(managed),
        claude_code: Default::default(),
        hold_http_until_live_open: false,
    };
    let provider = GrokBotProvider {
        base: "http://127.0.0.1:1".into(),
    };
    let body: MessagesRequest = serde_json::from_value(
        json!({"model":"future","messages":[{"role":"user","content":"hi"}]}),
    )
    .unwrap();
    assert_eq!(provider.handle_messages(body, ctx).await.status(), StatusCode::UNAUTHORIZED);
}
