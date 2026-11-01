use serde_json::Value;

use super::*;

#[tokio::test]
async fn stable_protocol_gate_dispatches_native_or_responses_for_both_client_modes() {
    use sha2::{Digest, Sha256};
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    for (use_responses, toggleable) in [(false, false), (false, true), (true, false), (true, true)]
    {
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
                        key("system_field_injection"):true,
                        key("create_response_api"):if use_responses { "create_response" } else { "disabled" }
                    }})).into_response();
                }
                if path == "/List-Available-Models" {
                    let mut properties = json!({"output_config":{"properties":{"effort":{
                        "enum":["low","medium","high"],"default":"high"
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
                        json!({"type":"response.completed","response":{"usage":{"input_tokens":20,"output_tokens":3,"kiro:credits":{"value":0.1}}}}));
                    ([(header::CONTENT_TYPE,"text/event-stream")],text).into_response()
                } else if path == "/generateAssistantResponse" {
                    let mut bytes = Vec::new();
                    for (kind,payload) in [("assistantResponseEvent",json!({"content":"stable answer"})),("metadataEvent",json!({"stopReason":"END_TURN","tokenUsage":{"uncachedInputTokens":20,"outputTokens":3}})),("meteringEvent",json!({"usage":0.1}))] {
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
                let mut state = super::super::ProviderState::new(
                    Arc::new(RecordingControlStore {
                        reasoning_mode: llm_access_core::store::KeyReasoningMode::Cap,
                        ..Default::default()
                    }),
                    static_kiro_route_store(),
                );
                state.set_kiro_model_registry(registry.clone());
                let response = super::super::provider_entry(state,Request::builder().method("POST")
                .uri("/api/kiro-gateway/v1/messages").header("x-api-key","valid-secret")
                .header(header::CONTENT_TYPE,"application/json")
                .body(Body::from(json!({"model":"claude-opus-5.5","max_tokens":128,"system":"Answer concisely.","thinking":{"type":"adaptive","display":display},"output_config":{"effort":"high"},"metadata":{"agent_task_type":"spectask"},"messages":[{"role":"user","content":"Hello"}],"stream":stream}).to_string())).expect("client request")).await;
                let status = response.status();
                let body = to_bytes(response.into_body(), 2 * 1024 * 1024)
                    .await
                    .expect("response bytes");
                let body = String::from_utf8(body.to_vec()).expect("UTF-8 response");
                outcomes.push((stream, status, body));
            }
        }
        std::env::remove_var("KIRO_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL");
        std::env::remove_var("KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL");
        server.abort();
        for (stream, status, body) in outcomes {
            assert_eq!(
                status,
                StatusCode::OK,
                "responses={use_responses} toggleable={toggleable}: {body}"
            );
            assert!(body.contains("stable answer"), "{body}");
            if stream {
                assert!(body.contains("message_stop"), "{body}");
            }
        }
        let calls = captured.lock().expect("calls");
        assert_eq!(calls.len(), 6);
        for ((path, headers, body), display) in calls
            .iter()
            .zip(["omitted", "summarized", "updates"].into_iter().cycle())
        {
            if use_responses {
                assert_eq!(path, "/v1/responses");
                assert_eq!(body["instructions"], "Answer concisely.");
                assert_eq!(body["model"], "claude-opus-5.5");
                assert_eq!(
                    body["reasoning"],
                    if toggleable {
                        json!({"type":"adaptive","effort":"medium","summary":display})
                    } else {
                        json!({"effort":"medium"})
                    }
                );
                assert_eq!(body["metadata"]["kiro:agent_task_type"], "spectask");
                assert_eq!(headers["x-amzn-kiro-origin"], "AI_EDITOR");
                assert_eq!(headers["x-amzn-kiro-profile"], "arn:aws:kiro:test");
            } else {
                assert_eq!(path, "/generateAssistantResponse");
                assert_eq!(body["systemPrompt"], "Answer concisely.");
                assert_eq!(
                    body["additionalModelRequestFields"],
                    if toggleable {
                        json!({"thinking":{"type":"adaptive"},"output_config":{"effort":"medium"}})
                    } else {
                        json!({"output_config":{"effort":"medium"}})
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
