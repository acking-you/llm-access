use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use http_body_util::BodyExt;
use llm_access_core::store::ManagedAccountProvider;
use serde_json::{Value, json};

use super::{GrokProvider, protocol};
use crate::{
    anthropic::schema::MessagesRequest,
    monitor::{EndpointKind, MonitorHandle},
    provider::{
        ManagedAccountPoolError, ManagedCredential, ManagedRequestContext, ManagedRequestLease,
        ManagedRouteMetadata, NativeProvider, RequestContext,
    },
};

struct Meter {
    calls: AtomicUsize,
    limit: usize,
}

impl ManagedRequestLease for Meter {
    fn begin_upstream(&self) -> Result<(), ManagedAccountPoolError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) >= self.limit {
            return Err(ManagedAccountPoolError {
                status: 429,
                message: "local RPM exhausted".into(),
                retry_after_secs: Some(60),
            });
        }
        Ok(())
    }
}

struct Pool(Option<Arc<Meter>>);


impl llm_access_managed_protocol::provider::NativeManagedAccountPool for Pool {
    fn candidates(&self, upstream: ManagedAccountProvider) -> Vec<ManagedCredential> {
        if upstream != ManagedAccountProvider::Grok {
            return vec![];
        }
        ["a", "b"]
            .into_iter()
            .map(|name| ManagedCredential {
                upstream,
                account_name: name.into(),
                access_token: "fixture-token".into(),
                selected_team_id: None,
                refresh_token: None,
                api_key: None,
                expires_at_ms: None,
                issuer: None,
                client_id: None,
                proxy: None,
            })
            .collect()
    }
    fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
        Some(vec!["grok-4.7".into()].into())
    }
    fn try_acquire(
        &self,
        _: &str,
    ) -> Result<Arc<dyn ManagedRequestLease>, ManagedAccountPoolError> {
        match &self.0 {
            Some(meter) => Ok(meter.clone()),
            None => Ok(Arc::new(())),
        }
    }
    async fn refresh(
        &self,
        name: &str,
        token: &str,
    ) -> Result<Option<ManagedCredential>, ManagedAccountPoolError> {
        assert!(self.0.is_some(), "unexpected credential refresh");
        assert_eq!(token, "fixture-token");
        let mut credential = self
            .candidates(ManagedAccountProvider::Grok)
            .into_iter()
            .find(|c| c.account_name == name)
            .unwrap();
        credential.access_token = "rotated-fixture".into();
        Ok(Some(credential))
    }
}

fn context() -> RequestContext {
    context_with_pool(Pool(None))
}

fn context_with_pool(pool: Pool) -> RequestContext {
    RequestContext {
        req_id: "gateway-request".into(),
        client_request_id: Some("client-request".into()),
        stainless_helper: None,
        session_id: Some("session-one".into()),
        provider: "grok".into(),
        monitor: None,
        claude_code: Default::default(),
        hold_http_until_live_open: false,
        managed_context: Some(
            ManagedRequestContext::new(
                ManagedRouteMetadata {
                    key_id: "key".into(),
                    key_name: "fixture".into(),
                    account_group_id_at_event: None,
                    route_strategy_at_event: "auto".into(),
                    moderation_enabled: false,
                },
                Default::default(),
                Arc::new(pool),
                Arc::new(()),
            )
            .with_model("grok-4.7", None),
        ),
    }
}

async fn serve(app: Router) -> (GrokProvider, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = GrokProvider::with_endpoint(
        format!("http://{}/v1", listener.local_addr().unwrap()),
        crate::config::grok_client_version(),
    );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (provider, task)
}

#[test]
fn native_request_defaults_preserve_replay_and_explicit_controls() {
    let reasoning = json!({"type":"reasoning","id":"reasoning-1","status":"completed","summary":[],"content":[{"text":"plan"}],"encrypted_content":"opaque-native"});
    let mut request = json!({"input":[reasoning,{"type":"web_search_call","id":"search-1"}], "temperature":0.2,"include":["web_search_call.action.sources"],"reasoning":{"effort":"high","summary":"detailed"},"store":true});
    assert!(protocol::normalize_responses(&mut request).unwrap());
    assert_eq!(request["store"], true);
    assert_eq!(request["reasoning"]["summary"], "detailed");
    assert_eq!(
        request["include"],
        json!(["web_search_call.action.sources", "reasoning.encrypted_content"])
    );
    assert!(request["input"][0].get("status").is_none());
    assert_eq!(request["input"][0]["content"][0], json!({"type":"reasoning_text","text":"plan"}));
    assert_eq!(request["input"][0]["encrypted_content"], "opaque-native");
    assert_eq!(request["input"][1]["id"], "search-1");
    assert!(!protocol::normalize_responses(&mut request).unwrap());
    for invalid in
        [json!([]), json!({"include":{}}), json!({"include":[1]}), json!({"reasoning":false})]
    {
        assert!(protocol::normalize_responses(&mut invalid.clone()).is_err());
    }
}

#[test]
fn conversation_cache_and_model_headers_follow_the_selected_route() {
    let ctx = context();
    let mut headers = vec![
        ("x-grok-conv-id".into(), "conversation-one".into()),
        ("x-grok-model-override".into(), "unrouted-model".into()),
    ];
    let mut body = json!({});
    assert!(protocol::request_context(&mut body, "grok-4.7", &ctx, &mut headers));
    assert_eq!(body["prompt_cache_key"], "conversation-one");
    assert!(headers.contains(&("x-grok-model-override".into(), "grok-4.7".into())));
    assert!(headers.contains(&("x-grok-req-id".into(), "client-request".into())));
    body["prompt_cache_key"] = json!("explicit-key");
    assert!(!protocol::request_context(&mut body, "grok-4.7", &ctx, &mut headers));
    assert_eq!(body["prompt_cache_key"], "explicit-key");
    assert_eq!(
        headers
            .iter()
            .filter(|(name, _)| name == "x-grok-model-override")
            .count(),
        1
    );
}

#[tokio::test]
async fn updates_display_hides_reasoning_without_blocking_messages() {
    let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let captured = seen.clone();
    let app = Router::new().route("/v1/responses", post(move |Json(body): Json<Value>| {
        let captured = captured.clone();
        async move {
            captured.lock().await.push(body);
            let data = format!("data: {}\n\ndata: {}\n\n",
                json!({"type":"response.output_text.delta","delta":"ok"}),
                json!({"type":"response.completed","response":{"id":"resp-updates","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}));
            ([("content-type", "text/event-stream")], data)
        }
    }));
    let (provider, task) = serve(app).await;
    for stream in [false, true] {
        let messages: MessagesRequest = serde_json::from_value(json!({
            "model":"grok-4.7", "max_tokens":1024, "stream":stream,
            "thinking":{"type":"adaptive","display":"updates"},
            "output_config":{"effort":"high"},
            "messages":[{"role":"user","content":"hello"}]
        }))
        .unwrap();
        let response = provider.handle_messages(messages, context()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        if stream {
            let text = String::from_utf8_lossy(&bytes);
            assert!(text.contains("message_stop") && text.contains("ok"));
        } else {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["content"][0], json!({"type":"text","text":"ok"}));
        }
    }
    let records = seen.lock().await;
    assert_eq!(records.len(), 2);
    for body in records.iter() {
        assert_eq!(body["reasoning"], json!({"effort":"high","summary":null}));
        assert!(body.get("thinking").is_none());
    }
    task.abort();
}

#[tokio::test]
async fn messages_and_responses_send_cli_compatible_requests_over_http() {
    let seen = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let captured = seen.clone();
    let app = Router::new().route("/v1/responses", post(move |headers: HeaderMap, Json(body): Json<Value>| {
        let captured = captured.clone();
        async move {
            captured.lock().await.push((headers, body.clone()));
            let response = json!({"id":"resp-1","status":"completed","output":[],"usage":{"input_tokens":12,"input_tokens_details":{"cached_tokens":4},"output_tokens":2}});
            let mut out = if body["stream"] == true {
                let data = format!("\u{feff}data: {}\n\ndata: {}\n\ndata: [DONE]\n\n", json!({"type":"response.output_text.delta","delta":"ok"}), json!({"type":"response.completed","response":response}));
                ([("content-type", "text/event-stream")], data).into_response()
            } else { Json(response).into_response() };
            out.headers_mut().insert("x-models-etag", "catalog-1".parse().unwrap());
            out
        }
    }));
    let (provider, task) = serve(app).await;
    for stream in [false, true] {
        let messages: MessagesRequest = serde_json::from_value(json!({
            "model":"grok-4.7","max_tokens":16384,"stream":stream,"temperature":0.3,"top_p":0.9,
            "thinking":{"type":"enabled","budget_tokens":8192},
            "output_config":{"format":{"type":"json_schema","schema":{"type":"object","properties":{}}}},
            "tools":[{"name":"view","input_schema":{"type":"object"},"eager_input_streaming":true}],
            "tool_choice":{"type":"auto","disable_parallel_tool_use":true},
            "messages":[{"role":"assistant","content":[{"type":"tool_use","id":"call-1","name":"view","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":[{"type":"text","text":"screenshot"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YWJj"}}]},{"type":"text","text":"ccp:input_image:literal text"}]}]
        })).unwrap();
        let (monitor, mut completed) = MonitorHandle::with_completion_channel();
        let mut ctx = context();
        monitor.request_started(&ctx.req_id, ctx.session_id.clone(), EndpointKind::Messages);
        ctx.monitor = Some(monitor.clone());
        let response = provider.handle_messages(messages, ctx).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-models-etag"], "catalog-1");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        if stream {
            assert!(String::from_utf8_lossy(&bytes).contains("message_stop"));
        } else {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["content"][0]["text"], "ok");
            assert_eq!(body["usage"]["input_tokens"], 8);
        }
        monitor.request_completed("gateway-request", 200, None, None);
        assert_eq!(
            completed.try_recv().unwrap().responses_adaptation.unwrap()["reasoning_effort"],
            json!({"requested":{"budget_tokens":8192,"effort":null},"effective":"medium"})
        );
    }
    for stream in [false, true] {
        let mut headers = HeaderMap::new();
        headers.insert("x-grok-model-override", "wrong-model".parse().unwrap());
        headers.insert("x-grok-conv-id", "native-conversation".parse().unwrap());
        let response = provider.handle_responses(json!({"model":"grok-4.7","stream":stream,"input":[{"role":"user","content":"hello"}]}), "grok-4.7".into(), context(), headers).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-models-etag"], "catalog-1");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        if stream {
            assert!(String::from_utf8_lossy(&bytes).contains("[DONE]"));
        } else {
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["id"], "resp-1");
        }
    }
    let records = seen.lock().await;
    assert_eq!(records.len(), 4);
    for (index, (headers, body)) in records.iter().enumerate() {
        assert_eq!(headers["authorization"], "Bearer fixture-token");
        assert_eq!(
            headers["accept"],
            if index == 2 { "application/json" } else { "text/event-stream" }
        );
        assert_eq!(headers["x-grok-model-override"], "grok-4.7");
        assert_eq!(headers["x-grok-req-id"], "client-request");
        assert_eq!(
            body["prompt_cache_key"],
            if index < 2 { "session-one" } else { "native-conversation" }
        );
        assert_eq!(body["store"], false);
        assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
        assert_eq!(body["reasoning"]["summary"], "concise");
        if index < 2 {
            assert_eq!(body["reasoning"]["effort"], "medium");
            assert!(body.get("thinking").is_none());
            assert_eq!(body["temperature"], 0.3);
            assert_eq!(body["top_p"], 0.9);
            assert_eq!(body["parallel_tool_calls"], false);
            assert_eq!(body["stream_tool_calls"], true);
            assert_eq!(body["text"]["format"]["name"], "structured_output");
            assert_eq!(
                body["input"][1]["output"][1],
                json!({"type":"input_image","image_url":"data:image/png;base64,YWJj","detail":"auto"})
            );
            assert_eq!(
                body["input"][2]["content"][0],
                json!({"type":"input_text","text":"ccp:input_image:literal text"})
            );
        }
    }
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn depleted_grok_balance_is_scoped_single_flight_and_cancel_safe() {
    use super::{
        balance::{Balance, BalanceWindows},
        client::GrokError,
    };
    let windows = BalanceWindows::default();
    let mut accounts = context()
        .managed_context
        .unwrap()
        .candidates(ManagedAccountProvider::Grok);
    let first = accounts.pop().unwrap();
    let other = accounts.pop().unwrap();
    let model = "grok-4.7";
    let mut error = GrokError {
        status: StatusCode::PAYMENT_REQUIRED,
        message: "invoice unavailable".into(),
        retry_after: None,
        should_retry: None,
    };
    let ticket = windows.admit(&first, model).unwrap();
    assert!(windows.rejected(&ticket, &error).is_none());
    error.message = "Grok Build usage balance exhausted".into();
    for status in [400, 403, 422, 429, 500] {
        error.status = StatusCode::from_u16(status).unwrap();
        assert!(windows.rejected(&ticket, &error).is_none());
    }
    error.status = StatusCode::PAYMENT_REQUIRED;
    assert_eq!(windows.rejected(&ticket, &error), Some(Balance::Exhausted(180)));
    windows.success(&ticket); // an older in-flight success cannot clear newer evidence
    assert!(windows.admit(&other, model).is_ok());
    assert!(windows.admit(&first, "other").is_ok());
    let mut replaced = first.clone();
    replaced.access_token = "replaced".into();
    assert!(windows.admit(&replaced, model).is_ok());
    replaced = first.clone();
    replaced.selected_team_id = Some(3);
    assert!(windows.admit(&replaced, model).is_ok());
    tokio::time::advance(std::time::Duration::from_millis(179_999)).await;
    assert!(matches!(windows.admit(&first, model), Err(Balance::Cached(1))));
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    let single = windows.admit(&first, model).unwrap();
    for _ in 0..64 {
        assert!(matches!(windows.admit(&first, model), Err(Balance::Checking)));
    }
    drop(single);
    let next = windows.admit(&first, model).unwrap();
    error.retry_after = Some("29".into());
    assert_eq!(windows.rejected(&next, &error), Some(Balance::Exhausted(29)));
    windows.success(&next);
    assert!(matches!(windows.admit(&first, model), Err(Balance::Cached(29))));
    tokio::time::advance(std::time::Duration::from_secs(29)).await;
    let recovered = windows.admit(&first, model).unwrap();
    windows.success(&recovered);
    let live = windows.admit(&first, model).unwrap();
    assert!(windows.admit(&first, model).is_ok());
    drop(live);
}

#[tokio::test]
async fn grok_balance_is_shared_by_responses_and_messages_before_account_admission() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let app = Router::new().route(
        "/v1/responses",
        post(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async {
                (
                    StatusCode::PAYMENT_REQUIRED,
                    [("retry-after", "120")],
                    Json(json!({"error":{"message":"Grok Build usage balance exhausted"}})),
                )
            }
        }),
    );
    let (provider, task) = serve(app).await;
    // Two authorized accounts remain independent. A veto never retries the
    // failed request. The next request is free to use the funded candidate.
    for i in 0..4 {
        let mut ctx = context();
        ctx.managed_context.as_mut().unwrap().route.key_id = format!("caller-{i}");
        let response = if i % 2 == 0 {
            provider
                .handle_responses(
                    json!({"input":[],"model":"grok-4.7"}),
                    "grok-4.7".into(),
                    ctx,
                    HeaderMap::new(),
                )
                .await
        } else {
            let body = serde_json::from_value(json!({"model":"grok-4.7","max_tokens":1024,"messages":[{"role":"user","content":"hello"}]})).unwrap();
            provider.handle_messages(body, ctx).await
        };
        assert_eq!(response.status(), StatusCode::PAYMENT_REQUIRED);
        assert_eq!(response.headers()["x-should-retry"], "false");
        assert_eq!(
            response.headers()["x-llm-access-grok-balance"],
            if i < 2 { "exhausted" } else { "cached" }
        );
        assert_eq!(calls.load(Ordering::SeqCst), (i + 1).min(2));
    }
    task.abort();
}

#[tokio::test]
async fn rejected_oauth_replay_requires_a_second_admission_before_the_wire() {
    use llm_access_managed_protocol::provider::NativeManagedAccountPool;
    for limit in [1, 2] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        let app = Router::new().route(
            "/v1/responses",
            post(move |headers: HeaderMap| {
                let call = observed.fetch_add(1, Ordering::SeqCst);
                async move {
                    if call == 0 {
                        assert_eq!(headers["authorization"], "Bearer fixture-token");
                        (StatusCode::UNAUTHORIZED, Json(json!({"error":{"message":"expired"}})))
                    } else {
                        assert_eq!(headers["authorization"], "Bearer rotated-fixture");
                        (StatusCode::OK, Json(json!({"id":"ok"})))
                    }
                }
            }),
        );
        let (provider, task) = serve(app).await;
        let meter = Arc::new(Meter {
            calls: AtomicUsize::new(0),
            limit,
        });
        let pool = Pool(Some(meter.clone()));
        let candidate = pool.candidates(ManagedAccountProvider::Grok).remove(0);
        let ctx = context_with_pool(pool);
        let selected = ctx
            .managed_context
            .as_ref()
            .unwrap()
            .select_initial(candidate)
            .unwrap();
        let result = provider
            .post_selected(selected, b"{}", &[], &ctx, false)
            .await;
        if limit == 1 {
            assert_eq!(result.err().unwrap().status, StatusCode::TOO_MANY_REQUESTS);
        } else {
            assert!(result.is_ok());
        }
        assert_eq!(meter.calls.load(Ordering::SeqCst), 2);
        assert_eq!(attempts.load(Ordering::SeqCst), limit);
        task.abort();
    }
}

#[tokio::test]
async fn retry_veto_prevents_account_rotation_and_preserves_retry_headers() {
    for status in
        [StatusCode::UNAUTHORIZED, StatusCode::TOO_MANY_REQUESTS, StatusCode::SERVICE_UNAVAILABLE]
    {
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        let app = Router::new().route(
            "/v1/responses",
            post(move || {
                observed.fetch_add(1, Ordering::SeqCst);
                async move {
                    (
                        status,
                        [("x-should-retry", "FALSE"), ("retry-after", "17")],
                        Json(json!({"error":{"message":"request rejected"}})),
                    )
                }
            }),
        );
        let (provider, task) = serve(app).await;
        let response = provider
            .handle_responses(
                json!({"input":[],"model":"grok-4.7"}),
                "grok-4.7".into(),
                context(),
                HeaderMap::new(),
            )
            .await;
        assert!(!response.status().is_success());
        assert_eq!(response.headers()["x-should-retry"], "false");
        assert_eq!(response.headers()["retry-after"], "17");
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        task.abort();
    }
}

#[test]
fn native_reasoning_survives_messages_streaming_and_tool_round_trip() {
    use super::translate::{
        accumulate::accumulate_response, reasoning, request::translate_request,
        stream::LiveStreamTranslator,
    };
    let native = json!({"type":"reasoning","id":"rs-1","status":"completed","summary":[],"content":[{"type":"reasoning_text","text":"plan"}],"encrypted_content":"opaque-native"});
    let events = [
        json!({"type":"response.reasoning_text.delta","delta":"plan"}),
        json!({"type":"response.reasoning_text.done","text":"plan"}),
        json!({"type":"response.output_item.done","item":native}),
        json!({"type":"response.output_item.added","item":{"type":"function_call","id":"fc-1","call_id":"call-1","name":"view","arguments":""}}),
        json!({"type":"response.function_call_arguments.delta","item_id":"fc-1","delta":"{\"path\":"}),
        json!({"type":"response.output_item.done","item":{"type":"function_call","call_id":"call-1","arguments":"{\"path\":\"file\"}"}}),
        json!({"type":"response.completed","response":{"usage":{"input_tokens":10,"output_tokens":3}}}),
    ];
    let wire = format!(
        "\u{feff}{}data: [DONE]\n\n",
        events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>()
    );
    let response = accumulate_response(wire.as_bytes(), "msg", "grok-4.7").unwrap();
    assert_eq!(response["content"][0]["thinking"], "plan");
    assert_eq!(response["content"][1]["input"], json!({"path":"file"}));
    let signature = response["content"][0]["signature"].as_str().unwrap();
    assert_eq!(reasoning::decode(signature).unwrap().unwrap(), native);
    let request: MessagesRequest = serde_json::from_value(json!({"messages":[
        {"role":"assistant","content":response["content"]},
        {"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"done"}]}
    ]}))
    .unwrap();
    let mut replay =
        serde_json::to_value(translate_request(&request, "grok-4.7".into()).unwrap()).unwrap();
    protocol::normalize_responses(&mut replay).unwrap();
    let mut expected = native.clone();
    expected.as_object_mut().unwrap().remove("status");
    assert_eq!(replay["input"][0], expected);
    assert_eq!(replay["input"][1]["call_id"], "call-1");
    let mut responses_replay =
        json!({"input":[{"type":"reasoning","encrypted_content":signature,"summary":[]}]});
    protocol::normalize_responses(&mut responses_replay).unwrap();
    assert_eq!(responses_replay["input"][0], expected);
    let mut live = LiveStreamTranslator::new("msg".into(), "grok-4.7".into());
    let mut rendered = Vec::new();
    for byte in wire.bytes() {
        rendered.extend(live.push(&[byte]).unwrap());
    }
    live.finish().unwrap();
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(rendered.contains("signature_delta"));
    assert!(rendered.contains(signature));
    assert_eq!(rendered.matches("event: message_stop").count(), 1);
    assert!(reasoning::decode("grok_reasoning_v1:bad base64").is_err());
    assert!(reasoning::encode(&json!({"content":"x".repeat(512*1024)})).is_err());
}

#[test]
fn sse_flat_errors_and_done_without_completion_are_not_successes() {
    use super::translate::{accumulate::accumulate_response, reducer::upstream_error_details};
    let details = upstream_error_details(
        &json!({"type":"error","code":"rate_limit_exceeded","message":"slow down"}),
    );
    assert_eq!(details.code, "rate_limit_exceeded");
    assert_eq!(details.message, "slow down");
    assert!(accumulate_response(b"data: [DONE]\n\n", "msg", "grok-4.7").is_err());
}

#[tokio::test]
async fn native_sse_eof_requires_a_terminal_response() {
    for payload in [
        "data: [DONE]\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n",
    ] {
        let upstream = http::Response::builder()
            .header("content-type", "text/event-stream")
            .body(payload)
            .unwrap();
        let response =
            super::passthrough_response(upstream.into(), None, "request".into(), "grok-4.7".into());
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8_lossy(&bytes);
        assert_eq!(body.matches("response.failed").count(), 1);
        assert!(!body.contains("response.completed"));
    }
}

#[tokio::test]
async fn native_sse_completion_is_final_even_with_an_incomplete_trailer() {
    let completed = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"response\",\"\
                     status\":\"completed\"}}\n\n";
    for trailer in ["data: [DO", "data: invalid-json\n\n"] {
        for fragmented in [false, true] {
            let chunks = if fragmented {
                vec![completed.to_owned(), trailer.to_owned()]
            } else {
                vec![format!("{completed}{trailer}")]
            };
            let stream =
                futures_util::stream::iter(chunks.into_iter().map(Ok::<_, std::io::Error>));
            let upstream = http::Response::builder()
                .header("content-type", "text/event-stream")
                .body(reqwest::Body::wrap_stream(stream))
                .unwrap();
            let response = super::passthrough_response(
                upstream.into(),
                None,
                "request".into(),
                "grok-4.7".into(),
            );
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let output = String::from_utf8_lossy(&bytes);
            assert_eq!(output.matches("response.completed").count(), 1);
            assert!(!output.contains("response.failed"));
            assert!(!output.contains("invalid-json"));
        }
    }
}

#[test]
fn tool_final_arguments_are_bounded_and_must_extend_the_existing_prefix() {
    use super::translate::reducer::Reducer;
    for arguments in ["{\"different\":1}".to_owned(), "x".repeat(1024 * 1024 + 1)] {
        let mut reducer = Reducer::default();
        reducer.push(json!({"type":"response.output_item.added","item":{"type":"function_call","call_id":"call","id":"fc","name":"view","arguments":"{\"path\":"}})).unwrap();
        assert!(reducer.push(json!({"type":"response.function_call_arguments.done","item_id":"fc","arguments":arguments})).is_err());
    }
}

#[tokio::test]
async fn native_json_and_sse_tag_then_replay_original_grok_state() {
    use llm_access_managed_protocol::openai::compatibility::{
        OpaqueContextPolicy, ResponsesCompatibility,
    };
    let item = json!({"type":"reasoning","id":"rs_fixture","encrypted_content":"native-cipher","summary":[{"type":"summary_text","text":"plan"}]});
    for sse in [false, true] {
        let response = json!({"id":"resp_fixture","status":"completed","output":[item.clone()]});
        let payload = if sse {
            format!(
                "data: {}\n\ndata: {}\n\n",
                json!({"type":"response.output_item.done","item":item}),
                json!({"type":"response.completed","response":response})
            )
        } else {
            response.to_string()
        };
        let upstream = http::Response::builder()
            .header("content-type", if sse { "text/event-stream" } else { "application/json" })
            .body(payload)
            .unwrap();
        let response =
            super::passthrough_response(upstream.into(), None, "r".into(), "grok-4.7".into());
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let tagged = if sse {
            let events = llm_access_support::sse::SseDecoder::new(1024 * 1024)
                .push(&bytes)
                .unwrap();
            let first: Value = serde_json::from_str(&events[0].data).unwrap();
            let last: Value = serde_json::from_str(&events[1].data).unwrap();
            assert_eq!(first["item"], last["response"]["output"][0]);
            first["item"].clone()
        } else {
            serde_json::from_slice::<Value>(&bytes).unwrap()["output"][0].clone()
        };
        assert!(
            tagged["encrypted_content"]
                .as_str()
                .unwrap()
                .starts_with("grok_reasoning_v1:")
        );
        let mut request = json!({"model":"grok-4.7","input":[tagged]});
        ResponsesCompatibility::prepare_with_native_reasoning(
            &mut request,
            OpaqueContextPolicy::PlaintextOnly,
            &["grok_reasoning_v1:"],
        )
        .unwrap();
        protocol::normalize_responses(&mut request).unwrap();
        assert_eq!(request["input"][0], item);
    }
    let mut request = json!({"store":false,"include":["reasoning.encrypted_content"],"reasoning":{"summary":"concise"},"input":[{"type":"compaction","encrypted_content":"llm_access_compaction_v1:\"summary\""}]});
    assert!(protocol::normalize_responses(&mut request).unwrap());
    assert_eq!(request["input"][0]["role"], "user");
}

#[tokio::test]
async fn unsupported_generation_controls_fail_before_any_account_or_upstream_call() {
    let provider = GrokProvider::with_endpoint("http://127.0.0.1:1/v1".into(), "1.0.45".into());
    let messages = serde_json::from_value(json!({"model":"grok-4.7","messages":[{"role":"user","content":"hello"}],"max_tokens":1024,"thinking":{"type":"disabled"}})).unwrap();
    let response = provider.handle_messages(messages, context()).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(response.headers()["x-should-retry"], "false");
}
