use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::HeaderMap,
    response::IntoResponse,
    routing::post,
};
use llm_access_core::store::ManagedAccountProvider;
use serde_json::{Value, json};

use super::*;
use crate::{provider::*, providers::cursor::connect::encode_connect_frame};
mod completion;
mod protocol_alignment;
fn token(kind: &str) -> String {
    use base64::Engine;
    format!(
        "fixture.{}.signature",
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(json!({"sub":"fixture-bot", "type":kind}).to_string())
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
            grok_bot_inference_renewal_credential: None,
            selected_team_id: Some(42),
            expires_at_ms: None,
            issuer: None,
            client_id: None,
            proxy: None,
        }]
    }
    fn model_catalog(&self, _: &str) -> Option<Arc<[String]>> {
        Some(
            super::models::SUPPORTED_MODELS
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .into(),
        )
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
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    output: String,
    failure: Option<&'static str>,
    truncate: bool,
}
async fn rpc(
    State(state): State<Fixture>,
    Path(method): Path<String>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    assert_eq!(headers["authorization"], format!("Bearer {}", token("oauth")));
    assert_eq!(headers["x-cursor-client-version"], "0.70.2");
    assert_eq!(headers["x-cursor-team-id"], "42");
    let body: Value = serde_json::from_slice(if method == "WatchGrokBotTranscripts" {
        &bytes[5..]
    } else {
        &bytes
    })
    .unwrap();
    state
        .calls
        .lock()
        .unwrap()
        .push((method.clone(), body.clone()));
    let agent = state
        .calls
        .lock()
        .unwrap()
        .iter()
        .find(|(method, _)| method == "CreateGrokBotTemporalAgent")
        .unwrap()
        .1["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    match method.as_str() {
        "CreateGrokBotTemporalAgent" => {
            Json(json!({"agent":{"agentId":agent,"id":"fixture-created","harness":"temporal"}}))
                .into_response()
        },
        "BeginGrokBotAttachmentUpload" => {
            Json(json!({"mode":"GROK_BOT_ATTACHMENT_UPLOAD_MODE_USE_BOX"})).into_response()
        },
        "UploadGrokBotAgentAttachmentChunk" => {
            use base64::Engine;
            use sha2::{Digest, Sha256};
            let data = base64::engine::general_purpose::STANDARD
                .decode(body["data"].as_str().unwrap())
                .unwrap();
            assert_eq!(body["offset"], "0");
            assert_eq!(body["totalSize"], data.len().to_string());
            assert_eq!(body["sha256Hex"], format!("{:x}", Sha256::digest(&data)));
            Json(json!({"receivedBytes": data.len().to_string(), "path":format!("/home/box/sand-data/agents/{agent}/attachments/request.txt")})).into_response()
        },
        "SendGrokBotUserMessage" => {
            assert_eq!(body["initiator"], "GROK_BOT_USER_MESSAGE_INITIATOR_USER");
            assert_eq!(body["sendSource"], "GROK_BOT_SEND_SOURCE_CHAT");
            Json(json!({"dispatched":true,"delivery":"GROK_BOT_USER_MESSAGE_DELIVERY_ACCEPTED_TEMPORAL"})).into_response()
        },
        "WatchGrokBotTranscripts" => {
            use base64::Engine;
            let entry =
                json!({"kind":"send-message","message":{"type":"text","content":state.output}});
            let encoded = base64::engine::general_purpose::STANDARD.encode(entry.to_string());
            let mut frames = vec![
                json!({"agentState":{"live":[{"agentId":agent,"isRunning":true}]}}),
                json!({"rows":{"agentId":"unrelated","entries":[{"entryKind":"send-message","body":"invalid"}]}}),
                json!({"rows":{"agentId":agent,"entries":[{"seq":"2","entryKind":"send-message","body":encoded}]}}),
            ];
            if state
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|(method, _)| method == "UploadGrokBotAgentAttachmentChunk")
            {
                let progress=base64::engine::general_purpose::STANDARD.encode(json!({"kind":"send-message","message":{"type":"text","content":"Reading the request attachment."}}).to_string());
                frames.push(json!({"rows":{"agentId":agent,"entries":[{"seq":"1","entryKind":"send-message","body":progress}]}}));
            }
            if let Some(code) = state.failure {
                frames.push(json!({"turnFailed":{"agentId":agent,"code":code}}));
            } else if !state.truncate {
                frames.push(json!({"agentState":{"live":[{"agentId":agent}]}}));
            }
            let mut payload = Vec::new();
            for frame in frames {
                payload.extend_from_slice(&encode_connect_frame(frame.to_string(), 0));
            }
            ([("content-type", "application/connect+json")], payload).into_response()
        },
        "InterruptGrokBotAgentRun" => Json(json!({})).into_response(),
        "DeleteGrokBotAgent" => {
            assert_eq!(body["id"], "fixture-created");
            Json(json!({})).into_response()
        },
        _ => panic!("unexpected RPC {method}"),
    }
}
async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (format!("http://{address}"), task)
}
async fn exercise(
    path: &str,
    body: Value,
    output: &str,
    failure: Option<&'static str>,
    truncate: bool,
) -> (u16, String, Fixture, crate::monitor::CompletedRequest) {
    let fixture = Fixture {
        calls: Default::default(),
        output: format!("~~~~llm-access\n{output}\n~~~~"),
        failure,
        truncate,
    };
    let (base, upstream) = serve(
        Router::new()
            .route("/aiserver.v1.GrokBotService/{method}", post(rpc))
            .with_state(fixture.clone()),
    )
    .await;
    let mut registry = crate::Registry::new();
    registry.register_test_provider(Arc::new(GrokBotProvider {
        base,
    }));
    let (monitor, mut completions) = crate::monitor::MonitorHandle::with_completion_channel();
    let (base, app) = serve(
        crate::server::app_with_monitor(Arc::new(registry), Some(monitor))
            .layer(axum::extract::Extension(managed())),
    )
    .await;
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{base}{path}"))
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    let text = response.text().await.unwrap();
    let completed = tokio::time::timeout(std::time::Duration::from_secs(5), completions.recv())
        .await
        .unwrap()
        .unwrap();
    upstream.abort();
    app.abort();
    (status, text, fixture, completed)
}
fn tool_request() -> Value {
    json!({"messages":[{"role":"user","content":"weather"}],"tools":[{"name":"weather","input_schema":{"type":"object","properties":{"city":{"type":"string"}}}}]})
}

#[test]
fn inline_limit_counts_complete_prompt_in_utf16_including_envelope() {
    let body = |text: String| {
        serde_json::from_value(json!({"messages":[{"role":"user","content":text}]})).unwrap()
    };
    let overhead = request::prepare(&body(String::new()), "default", false)
        .unwrap()
        .prompt
        .encode_utf16()
        .count();
    for (units, delivery) in [(200_000, "inline"), (200_001, "attachment")] {
        let prepared =
            request::prepare(&body("x".repeat(units - overhead)), "default", false).unwrap();
        assert_eq!(prepared.diagnostics["prompt_utf16_units"], units);
        assert_eq!(prepared.diagnostics["prompt_delivery"], delivery);
    }
    let cjk = request::prepare(&body("字".repeat(100_001)), "default", false).unwrap();
    assert!(cjk.prompt.len() > 200_000);
    assert_eq!(cjk.diagnostics["prompt_delivery"], "inline");
    let emoji = request::prepare(&body("😀".repeat(100_001)), "default", false).unwrap();
    assert_eq!(emoji.diagnostics["prompt_delivery"], "attachment");
}

#[tokio::test]
async fn large_tool_requests_upload_complete_prompt_for_both_protocols() {
    use base64::Engine;
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            let text = format!("BEGIN_CONTEXT{}END_CONTEXT", "x".repeat(210_000));
            let body = if path.ends_with("messages") {
                json!({"model":"grok-bot:default","stream":streaming,"system":"SYSTEM_CONTEXT","messages":[{"role":"user","content":text}],"tools":tool_request()["tools"]})
            } else {
                json!({"model":"grok-bot:default","stream":streaming,"instructions":"SYSTEM_CONTEXT","input":text,"tools":[{"type":"function","name":"weather","parameters":{"type":"object"}}]})
            };
            let name =
                if path.ends_with("messages") { "weather" } else { "mcp__responses__weather" };
            let (status, response, fixture, completed) = exercise(
                path,
                body,
                &json!({"text":"","tool_calls":[{"name":name,"arguments":{"city":"Singapore"}}]})
                    .to_string(),
                None,
                false,
            )
            .await;
            assert_eq!(status, 200, "{response}");
            assert!(response.contains("Singapore"));
            assert!(response.contains("Reading the request attachment."));
            let calls = fixture.calls.lock().unwrap();
            let upload = &calls
                .iter()
                .find(|(method, _)| method == "UploadGrokBotAgentAttachmentChunk")
                .unwrap()
                .1;
            let prompt = String::from_utf8(
                base64::engine::general_purpose::STANDARD
                    .decode(upload["data"].as_str().unwrap())
                    .unwrap(),
            )
            .unwrap();
            assert!(
                prompt.contains(&text)
                    && prompt.contains("SYSTEM_CONTEXT")
                    && prompt.contains("input_schema")
            );
            let sent = &calls
                .iter()
                .find(|(method, _)| method == "SendGrokBotUserMessage")
                .unwrap()
                .1;
            assert_eq!(sent["attachmentNames"], json!([request::ATTACHMENT_NAME]));
            assert_eq!(sent["attachmentPaths"].as_array().unwrap().len(), 1);
            assert_eq!(sent["text"], request::ATTACHMENT_INSTRUCTIONS);
            assert_eq!(calls.last().unwrap().0, "DeleteGrokBotAgent");
            assert_eq!(
                completed.responses_adaptation.unwrap()["grok_bot"]["prompt_delivery"],
                "attachment"
            );
        }
    }
}

#[test]
fn tool_envelope_uses_final_message_boundary_not_json_extraction() {
    use base64::Engine;
    let prepared =
        request::prepare(&serde_json::from_value(tool_request()).unwrap(), "default", false)
            .unwrap();
    let valid = r#"~~~~llm-access
{"text":"","tool_calls":[{"name":"weather","arguments":{"city":"Singapore"}}]}
~~~~"#;
    for final_text in ["The result is invalid", "prefix {\"text\":\"\",\"tool_calls\":[]}"] {
        let mut transcript = stream::Transcript::default();
        let entries=[(1,valid),(2,final_text)].into_iter().map(|(seq,text)|json!({"seq":seq.to_string(),"entryKind":"send-message","body":base64::engine::general_purpose::STANDARD.encode(json!({"kind":"send-message","message":{"type":"text","content":text}}).to_string())})).collect::<Vec<_>>();
        transcript
            .apply(&json!({"rows":{"agentId":"fixture","entries":entries}}), "fixture")
            .unwrap();
        assert!(transcript.answer(&prepared).is_err());
    }
}

#[tokio::test]
async fn unsupported_request_size_fails_before_any_account_or_upstream_call() {
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            let text = "x".repeat(request::MAX_TEXT + 1);
            let body = if path.ends_with("messages") {
                json!({"model":crate::registry::GROK_POOL_AUTO,"stream":streaming,"messages":[{"role":"user","content":text}]})
            } else {
                json!({"model":crate::registry::GROK_POOL_AUTO,"stream":streaming,"input":text})
            };
            let (status, response, fixture, completed) =
                exercise(path, body, "unused", None, false).await;
            assert_eq!(status, 400, "{response}");
            assert!(response.contains("1 MiB"), "{response}");
            assert!(fixture.calls.lock().unwrap().is_empty());
            assert!(completed.account_name.is_none());
        }
    }
}

#[tokio::test]
async fn attachment_failure_preserves_connect_detail_and_deletes_agent() {
    async fn reject_upload(
        State(fixture): State<Fixture>,
        Path(method): Path<String>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        if method == "UploadGrokBotAgentAttachmentChunk" {
            fixture.calls.lock().unwrap().push((method, json!({})));
            return (StatusCode::BAD_REQUEST,Json(json!({"code":"invalid_argument","message":"Error","details":[{"type":"aiserver.v1.ErrorDetails","debug":{"error":"ERROR_BAD_REQUEST","details":{"title":"Bad Request","detail":"Attachment rejected by provider"}}}]}))).into_response();
        }
        rpc(State(fixture), Path(method), headers, bytes).await
    }
    let fixture = Fixture {
        calls: Default::default(),
        output: String::new(),
        failure: None,
        truncate: false,
    };
    let (base, server) = serve(
        Router::new()
            .route("/aiserver.v1.GrokBotService/{method}", post(reject_upload))
            .with_state(fixture.clone()),
    )
    .await;
    let provider = GrokBotProvider {
        base,
    };
    let body = serde_json::from_value(
        json!({"model":"default","messages":[{"role":"user","content":"x".repeat(210_000)}]}),
    )
    .unwrap();
    let ctx = RequestContext {
        req_id: "upload-error".into(),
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
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = response
        .extensions()
        .get::<llm_access_managed_protocol::anthropic::error::UpstreamErrorDetails>()
        .unwrap();
    assert!(error.message.contains("Attachment rejected by provider"));
    let calls = fixture.calls.lock().unwrap();
    assert!(
        !calls
            .iter()
            .any(|(method, _)| method == "SendGrokBotUserMessage")
    );
    assert_eq!(calls.last().unwrap().0, "DeleteGrokBotAgent");
    server.abort();
}

#[tokio::test]
async fn attachment_upload_requires_complete_acknowledgement_and_owned_path() {
    async fn upload(State(reply): State<Value>) -> Json<Value> {
        Json(reply)
    }
    for reply in [
        json!({"receivedBytes":"2","path":"/home/box/sand-data/agents/owned/attachments/request.txt"}),
        json!({"receivedBytes":"3"}),
        json!({"receivedBytes":"3","path":"/home/box/sand-data/agents/unrelated/attachments/request.txt"}),
        json!({"receivedBytes":"3","path":"/home/box/sand-data/agents/owned/attachments/../secret"}),
    ] {
        let (base, server) = serve(
            Router::new()
                .route(
                    "/aiserver.v1.GrokBotService/BeginGrokBotAttachmentUpload",
                    post(|| async { Json(json!({"mode":1})) }),
                )
                .route(
                    "/aiserver.v1.GrokBotService/UploadGrokBotAgentAttachmentChunk",
                    post(upload),
                )
                .with_state(reply),
        )
        .await;
        let client =
            client::Client::new(&base, Pool.candidates(ManagedAccountProvider::GrokBot).remove(0))
                .unwrap();
        let ctx = RequestContext {
            req_id: "upload-validation".into(),
            client_request_id: None,
            stainless_helper: None,
            session_id: None,
            provider: "grok_bot".into(),
            monitor: None,
            managed_context: Some(managed()),
            claude_code: Default::default(),
            hold_http_until_live_open: false,
        };
        assert!(client.upload_request("owned", "abc", &ctx).await.is_err());
        server.abort();
    }
}
#[tokio::test]
async fn text_and_tools_work_for_both_protocols_and_stream_modes() {
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            for with_tools in [false, true] {
                let mut body = if path.ends_with("messages") {
                    json!({"messages":[{"role":"user","content":"hello"}]})
                } else {
                    json!({"input":"hello"})
                };
                body["model"] = json!("grok-bot:default");
                body["stream"] = json!(streaming);
                if with_tools {
                    body["tools"] = if path.ends_with("messages") {
                        tool_request()["tools"].clone()
                    } else {
                        json!([{"type":"function","name":"weather","parameters":{"type":"object"}}])
                    };
                }
                let output = if !with_tools {
                    "BOT_OK"
                } else if path.ends_with("messages") {
                    r#"{"text":"","tool_calls":[{"name":"weather","arguments":{"city":"Singapore"}}]}"#
                } else {
                    r#"{"text":"","tool_calls":[{"name":"mcp__responses__weather","arguments":{"city":"Singapore"}}]}"#
                };
                let (status, text, fixture, completed) =
                    exercise(path, body, output, None, false).await;
                assert_eq!(status, 200, "{text}");
                assert!(text.contains(if with_tools { "Singapore" } else { "BOT_OK" }), "{text}");
                if with_tools {
                    assert!(
                        text.contains(if path.ends_with("messages") {
                            "tool_use"
                        } else {
                            "function_call"
                        }),
                        "{text}"
                    );
                    assert!(!text.contains("mcp__responses__"));
                }
                let calls = fixture.calls.lock().unwrap();
                assert_eq!(calls.last().unwrap().0, "DeleteGrokBotAgent");
                assert!(
                    completed
                        .usage_provenance
                        .as_ref()
                        .is_some_and(|u| u.input_tokens.is_none() && u.output_tokens.is_none()),
                    "No authoritative usage should be invented"
                );
            }
        }
    }
}
#[tokio::test]
async fn incomplete_failed_and_invalid_tool_turns_clean_up_without_success() {
    for (output, failure, truncate) in [
        ("partial", None, true),
        ("partial", Some("GROK_BOT_TURN_FAILURE_CODE_USAGE_LIMIT"), false),
        ("bad json", None, false),
    ] {
        let mut body = tool_request();
        body["model"] = json!("grok-bot:default");
        let (status, text, fixture, _) =
            exercise("/v1/messages", body, output, failure, truncate).await;
        assert!(status >= 400, "{text}");
        assert!(!text.contains("\"stop_reason\":\"end_turn\""));
        assert_eq!(fixture.calls.lock().unwrap().last().unwrap().0, "DeleteGrokBotAgent");
    }
}

#[tokio::test]
async fn automatic_pool_keeps_bot_eligible_with_reasoning_and_client_tools() {
    for path in ["/v1/messages", "/v1/responses"] {
        for streaming in [false, true] {
            let messages = path.ends_with("messages");
            let mut body = if messages {
                tool_request()
            } else {
                json!({"input":"weather","tools":[{"type":"function","name":"weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}]})
            };
            body["model"] = json!(crate::registry::GROK_POOL_AUTO);
            body["stream"] = json!(streaming);
            if messages {
                body["thinking"] = json!({"type":"adaptive"});
                body["output_config"] = json!({"effort":"high"});
            } else {
                body["reasoning"] = json!({"effort":"xhigh","summary":"detailed"});
            }
            let output = if messages {
                r#"{"text":"","tool_calls":[{"name":"weather","arguments":{"city":"Singapore"}}]}"#
            } else {
                r#"{"text":"","tool_calls":[{"name":"mcp__responses__weather","arguments":{"city":"Singapore"}}]}"#
            };
            let (status, text, fixture, completed) =
                exercise(path, body, output, None, false).await;
            assert_eq!(status, 200, "{text}");
            assert!(text.contains("Singapore"), "{text}");
            assert_eq!(completed.provider.as_deref(), Some("grok_bot"));
            let diagnostics = completed
                .responses_adaptation
                .expect("adaptation diagnostics");
            assert!(
                diagnostics
                    .to_string()
                    .contains("grok_bot_has_no_reasoning_control")
            );
            assert_eq!(fixture.calls.lock().unwrap().last().unwrap().0, "DeleteGrokBotAgent");
        }
    }
}

#[test]
fn automatic_pool_reasoning_does_not_relax_output_format_or_named_model_controls() {
    let body = json!({"input":"hello","reasoning":{"effort":"high"}});
    assert!(request::from_responses(&body, "default", false).is_err());
    let messages = request::from_responses(&body, "default", true).unwrap();
    let prepared = request::prepare(&messages, "default", true).unwrap();
    assert_eq!(
        prepared.diagnostics["reasoning_policy"]["requested"]["reasoning"],
        body["reasoning"]
    );
    assert_eq!(prepared.diagnostics["reasoning_policy"]["applied"], false);
    for extra in [
        json!({"thinking":{"type":"adaptive"},"output_config":{"effort":"high","format":{"type":"json_schema"}}}),
        json!({"temperature":0.1,"reasoning":{"effort":"high"}}),
    ] {
        let mut body = json!({"messages":[{"role":"user","content":"hello"}]});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let messages = serde_json::from_value(body).unwrap();
        assert!(request::prepare(&messages, "default", true).is_err());
    }
}

#[tokio::test]
async fn automatic_pool_accepts_portable_codex_history_and_tool_declarations() {
    let body = json!({
        "model":crate::registry::GROK_POOL_AUTO, "reasoning":{"effort":"xhigh"},
        "input":[
            {"type":"reasoning","summary":[{"type":"summary_text","text":"Earlier context"}]},
            {"role":"user","content":"Reply BOT_OK"}
        ],
        "tools":[
            {"type":"namespace","name":"functions","tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]},
            {"type":"custom","name":"exec","format":{"type":"grammar","syntax":"lark","definition":"start: /.+/"}},
            {"type":"tool_search","execution":"client","parameters":{"type":"object"}}
        ]
    });
    let (status, text, fixture, _) =
        exercise("/v1/responses", body, r#"{"text":"BOT_OK","tool_calls":[]}"#, None, false).await;
    assert_eq!(status, 200, "{text}");
    assert!(text.contains("BOT_OK"), "{text}");
    let calls = fixture.calls.lock().unwrap();
    let sent = calls
        .iter()
        .find(|(method, _)| method == "SendGrokBotUserMessage")
        .unwrap();
    assert!(sent.1.to_string().contains("Earlier context"));
    assert!(sent.1.to_string().contains("functions.lookup"));
    assert!(
        request::from_responses(
            &json!({"input":[{"type":"reasoning","encrypted_content":"unreadable"}]}),
            "default",
            true,
        )
        .is_err()
    );
}
#[test]
fn transcript_filters_other_accounts_and_waits_for_running_to_idle() {
    let mut transcript = stream::Transcript::default();
    assert!(
        !transcript
            .apply(&json!({"agentState":{"live":[{"agentId":"mine"}]}}), "mine")
            .unwrap()
    );
    assert!(
        !transcript
            .apply(&json!({"turnFailed":{"agentId":"other"}}), "mine")
            .unwrap()
    );
    assert!(
        !transcript
            .apply(&json!({"agentState":{"live":[{"agentId":"mine","isRunning":true}]}}), "mine")
            .unwrap()
    );
    assert!(
        transcript
            .apply(&json!({"agentState":{"live":[{"agentId":"mine"}]}}), "mine")
            .unwrap()
    );
}

#[tokio::test]
async fn custom_namespaced_tools_keep_identity_through_shared_responses_conversion() {
    for streaming in [false, true] {
        for raw in [false, true] {
            let code = "const patch = \"a\\n\\\"b\\\"\";\n// 中文 😀\n";
            let body = json!({"model":"grok-bot:default","stream":streaming,"input":"Capture code","tools":[{"type":"namespace","name":"functions","tools":[{"type":"custom","name":"capture","format":{"type":"text"}}]}]});
            let mut lowered = body.clone();
            crate::openai::compatibility::ResponsesCompatibility::prepare(
                &mut lowered,
                crate::openai::compatibility::OpaqueContextPolicy::Reject,
            )
            .unwrap();
            let tool_name =
                format!("mcp__responses__{}", lowered["tools"][0]["name"].as_str().unwrap());
            let output = if raw {
                format!("{}\n{code}", json!({"tool_call":{"name":tool_name,"argument":"input"}}))
            } else {
                json!({"text":"","tool_calls":[{"name":tool_name,"arguments":{"input":code}}]})
                    .to_string()
            };
            let (status, text, _, _) = exercise("/v1/responses", body, &output, None, false).await;
            assert_eq!(status, 200, "{text}");
            let response: Value = if streaming {
                text.lines()
                    .filter_map(|line| line.strip_prefix("data: "))
                    .filter_map(|data| serde_json::from_str::<Value>(data).ok())
                    .find(|event| event["type"] == "response.completed")
                    .unwrap()["response"]
                    .clone()
            } else {
                serde_json::from_str(&text).unwrap()
            };
            let calls = response["output"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|item| item["type"] == "custom_tool_call")
                .collect::<Vec<_>>();
            assert_eq!(calls.len(), 1, "{text}");
            assert_eq!(calls[0]["name"], "capture");
            assert_eq!(calls[0]["namespace"], "functions");
            assert_eq!(calls[0]["input"], code);
            assert!(!text.contains("mcp__responses__"));
        }
    }
}

#[tokio::test]
async fn disconnected_client_still_deletes_its_agent() {
    // Pause the watch after its initial running state. Dropping the downstream
    // receiver must interrupt and delete even though no answer can be sent.
    async fn watch() -> Response {
        let stream = futures_util::stream::pending::<Result<Bytes, std::io::Error>>();
        ([("content-type", "application/connect+json")], Body::from_stream(stream)).into_response()
    }
    let fixture = Fixture {
        calls: Default::default(),
        output: String::new(),
        failure: None,
        truncate: false,
    };
    let router = Router::new()
        .route("/aiserver.v1.GrokBotService/{method}", post(rpc))
        .route("/aiserver.v1.GrokBotService/WatchGrokBotTranscripts", post(watch))
        .with_state(fixture.clone());
    let (base, server) = serve(router).await;
    let ctx = RequestContext {
        req_id: "cancel-test".into(),
        client_request_id: None,
        stainless_helper: None,
        session_id: None,
        provider: "grok_bot".into(),
        monitor: None,
        managed_context: Some(managed()),
        claude_code: Default::default(),
        hold_http_until_live_open: false,
    };
    let client = client::open(&base, &ctx).await.unwrap();
    let prepared = request::prepare(
        &serde_json::from_value(json!({"messages":[{"role":"user","content":"hello"}]})).unwrap(),
        "default",
        false,
    )
    .unwrap();
    let encoder = crate::providers::cursor::sse::CursorSseEncoder::new("test", "default");
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let (ready, accepted) = tokio::sync::oneshot::channel();
    let run = tokio::spawn(stream::run(client, prepared, encoder, ctx, tx, ready));
    accepted.await.unwrap();
    drop(rx);
    tokio::time::timeout(std::time::Duration::from_secs(5), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(fixture.calls.lock().unwrap().last().unwrap().0, "DeleteGrokBotAgent");
    server.abort();
}

#[tokio::test]
async fn rpc_rejection_preserves_retry_after_before_stream_headers() {
    async fn reject(Path(method): Path<String>) -> Response {
        if method == "ListGrokBotAgents" {
            return Json(json!({"agents":[]})).into_response();
        }
        assert_eq!(method, "CreateGrokBotTemporalAgent");
        (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", "17")],
            Json(json!({"message":"creation rate limit"})),
        )
            .into_response()
    }
    let (base, server) =
        serve(Router::new().route("/aiserver.v1.GrokBotService/{method}", post(reject))).await;
    let ctx = RequestContext {
        req_id: "rate-test".into(),
        client_request_id: None,
        stainless_helper: None,
        session_id: None,
        provider: "grok_bot".into(),
        monitor: None,
        managed_context: Some(managed()),
        claude_code: Default::default(),
        hold_http_until_live_open: false,
    };
    let provider = GrokBotProvider {
        base,
    };
    let body = serde_json::from_value(
        json!({"model":"default","stream":true,"messages":[{"role":"user","content":"hi"}]}),
    )
    .unwrap();
    let response = provider.handle_messages(body, ctx).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()["retry-after"], "17");
    server.abort();
}

#[test]
fn responses_instructions_and_controls_are_preserved_or_explicitly_rejected() {
    let body = json!({"input":[{"role":"developer","content":[{"type":"input_text","text":"Be brief"}]},{"role":"user","content":"hi"}],"parallel_tool_calls":false});
    let messages = request::from_responses(&body, "default", false).unwrap();
    let prepared = request::prepare(&messages, "default", false).unwrap();
    assert!(prepared.prompt.contains("Be brief"));
    for kind in ["x_search", "web_search", "web_fetch", "file_search"] {
        for best_effort in [false, true] {
            assert!(
                request::from_responses(
                    &json!({"input":"hi","tools":[{"type":kind}]}),
                    "default",
                    best_effort
                )
                .is_err()
            );
        }
    }
    for body in [
        json!({"input":[{"role":"system","content":[{"type":"input_image","image_url":"https://example.test/image"}]}]}),
        json!({"input":"hi","max_output_tokens":-1}),
        json!({"input":"hi","tool_choice":"invalid"}),
    ] {
        assert!(request::from_responses(&body, "default", false).is_err());
    }
    let messages=serde_json::from_value(json!({"messages":[{"role":"user","content":"hi"}],"thinking":{"type":"enabled","budget_tokens":1024}})).unwrap();
    assert!(request::prepare(&messages, "default", false).is_err());
    assert!(
        request::prepare(
            &serde_json::from_value(json!({"messages":[{"role":"user","content":"hi"}]})).unwrap(),
            "grok-4.6",
            false,
        )
        .is_err()
    );
}

#[tokio::test]
async fn unexpected_creation_response_never_deletes_an_unrelated_agent() {
    async fn unexpected(
        State(state): State<Fixture>,
        Path(method): Path<String>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        if method == "ListGrokBotAgents" {
            let calls = state.calls.lock().unwrap();
            let agent = &calls[0].1["agentId"];
            return Json(json!({"agents":[{"agentId":"unrelated","id":"never-delete"},{"agentId":agent,"id":"fixture-created"}]})).into_response();
        }
        let create = method == "CreateGrokBotTemporalAgent";
        let response = rpc(State(state), Path(method), headers, bytes).await;
        if create {
            Json(json!({"agent":{"agentId":"unrelated","id":"never-delete"}})).into_response()
        } else {
            response
        }
    }
    let fixture = Fixture {
        calls: Default::default(),
        output: String::new(),
        failure: None,
        truncate: false,
    };
    let (base, server) = serve(
        Router::new()
            .route("/aiserver.v1.GrokBotService/{method}", post(unexpected))
            .with_state(fixture.clone()),
    )
    .await;
    let ctx = RequestContext {
        req_id: "ownership-test".into(),
        client_request_id: None,
        stainless_helper: None,
        session_id: None,
        provider: "grok_bot".into(),
        monitor: None,
        managed_context: Some(managed()),
        claude_code: Default::default(),
        hold_http_until_live_open: false,
    };
    let body = serde_json::from_value(
        json!({"model":"default","messages":[{"role":"user","content":"hi"}]}),
    )
    .unwrap();
    let response = GrokBotProvider {
        base,
    }
    .handle_messages(body, ctx)
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let calls = fixture.calls.lock().unwrap();
    assert_eq!(calls.last().unwrap().0, "DeleteGrokBotAgent");
    assert_eq!(calls.last().unwrap().1["id"], "fixture-created");
    assert!(
        !calls
            .iter()
            .any(|(method, _)| method == "SendGrokBotUserMessage")
    );
    server.abort();
}
