use super::*;

fn context() -> RequestContext {
    RequestContext {
        req_id: "protocol-alignment".into(),
        client_request_id: None,
        stainless_helper: None,
        session_id: None,
        provider: "grok_bot".into(),
        monitor: None,
        managed_context: Some(managed()),
        claude_code: Default::default(),
        hold_http_until_live_open: false,
    }
}

#[tokio::test]
async fn store_attachment_upload_preserves_bytes_and_does_not_forward_account_headers() {
    use axum::routing::put;
    use sha2::{Digest, Sha256};
    for fail_put in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let signed_url = format!("{base}/attachment?signature=private");
        let seen = calls.clone();
        let rpc = move |Path(method): Path<String>, headers: HeaderMap, Json(body): Json<Value>| {
            let seen = seen.clone();
            let url = signed_url.clone();
            async move {
                assert!(headers.contains_key("authorization"));
                seen.lock().unwrap().push(method.clone());
                match method.as_str() {
                    "BeginGrokBotAttachmentUpload" => {
                        assert_eq!(body["agentId"], "owned");
                        assert_eq!(body["sizeBytes"], "6");
                        assert_eq!(body["sha256Hex"], format!("{:x}", Sha256::digest("请求")));
                        assert_eq!(body["supportsMultipart"], false);
                        Json(
                            json!({"mode":"GROK_BOT_ATTACHMENT_UPLOAD_MODE_SINGLE_PUT", "uploadToken":"owned-upload", "put":{"url":url,"headers":{"content-length":"6","content-type":"text/plain"}}}),
                        )
                    },
                    "CompleteGrokBotAttachmentUpload" => {
                        assert_eq!(body["uploadToken"], "owned-upload");
                        Json(json!({"alias":"request.txt"}))
                    },
                    "AbortGrokBotAttachmentUpload" => {
                        assert_eq!(body["uploadToken"], "owned-upload");
                        Json(json!({}))
                    },
                    _ => panic!("unexpected RPC {method}"),
                }
            }
        };
        let upload = move |headers: HeaderMap, bytes: Bytes| async move {
            assert!(!headers.contains_key("authorization"));
            assert!(!headers.contains_key("x-cursor-checksum"));
            assert!(!headers.contains_key("x-cursor-team-id"));
            assert_eq!(headers["content-length"], "6");
            assert_eq!(bytes, "请求".as_bytes());
            if fail_put { StatusCode::FORBIDDEN } else { StatusCode::OK }
        };
        let router = Router::new()
            .route("/aiserver.v1.GrokBotService/{method}", post(rpc))
            .route("/attachment", put(upload));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let client =
            client::Client::new(&base, Pool.candidates(ManagedAccountProvider::GrokBot).remove(0))
                .unwrap();
        let result = client.upload_request("owned", "请求", &context()).await;
        if fail_put {
            assert!(!result.unwrap_err().to_string().contains("private"));
        } else {
            assert_eq!(result.unwrap(), "request.txt");
        }
        assert_eq!(*calls.lock().unwrap(), vec![
            "BeginGrokBotAttachmentUpload",
            if fail_put {
                "AbortGrokBotAttachmentUpload"
            } else {
                "CompleteGrokBotAttachmentUpload"
            }
        ]);
        server.abort();
    }
}

#[test]
fn delivery_is_authoritative_and_refusals_preserve_the_failure() {
    for delivery in [
        json!(1),
        json!(2),
        json!(3),
        json!("GROK_BOT_USER_MESSAGE_DELIVERY_ACCEPTED_BOX"),
        json!("GROK_BOT_USER_MESSAGE_DELIVERY_ACCEPTED_TEMPORAL"),
        json!("GROK_BOT_USER_MESSAGE_DELIVERY_DUPLICATE"),
    ] {
        assert!(errors::accepted(&json!({"delivery":delivery,"dispatched":false})).is_ok());
    }
    for (code, status) in [
        ("usage_limit", 402),
        ("rate_limit", 429),
        ("unpaid_invoice", 429),
        ("timeout", 504),
        ("team_policy_unavailable", 503),
        ("unknown", 502),
    ] {
        let error = errors::accepted(&json!({"delivery":"GROK_BOT_USER_MESSAGE_DELIVERY_REFUSED",
            "refusal":{"failureCode":code,"message":"provider explanation"}}))
        .unwrap_err();
        let error = error.downcast_ref::<client::UpstreamStatus>().unwrap();
        assert_eq!(error.status, status);
        assert!(error.message.contains(code));
        assert!(error.message.contains("provider explanation"));
    }
    assert!(errors::accepted(&json!({"dispatched":true})).is_err());
}

#[test]
fn turn_failures_preserve_new_billing_and_account_attribution() {
    for code in [json!(6), json!("GROK_BOT_TURN_FAILURE_CODE_UNPAID_INVOICE")] {
        let mut transcript = stream::Transcript::default();
        let error = transcript
            .apply(
                &json!({"turnFailed":{"agentId":"mine","code":code,
            "summary":"Billing needs attention","account":"GROK_BOT_TURN_FAILURE_ACCOUNT_OWNER"}}),
                "mine",
            )
            .unwrap_err();
        let error = error.downcast_ref::<client::UpstreamStatus>().unwrap();
        assert_eq!(error.status, 429);
        assert!(error.message.contains("OWNER"));
        assert!(error.message.contains("Billing needs attention"));
    }
}

#[tokio::test]
async fn retrieves_omitted_reply_bodies_without_reading_another_entry() {
    async fn list(State(reply): State<Value>, Json(body): Json<Value>) -> Json<Value> {
        assert_eq!(
            body,
            json!({"agentId":"mine","sessionId":"","generation":7,"beforeSeq":"3","limit":1})
        );
        Json(reply)
    }
    use base64::Engine;
    let text = br#"{"kind":"send-message","message":{"type":"text","content":"complete reply"}}"#;
    let body = base64::engine::general_purpose::STANDARD.encode(text);
    let entry = json!({"seq":"2","updatedSeq":"9","entryKind":"send-message","bodyOmitted":true});
    for (reply, ok) in [
        (
            json!({"generation":7,"entries":[{"seq":"2","updatedSeq":"9","entryKind":"send-message","body":body}]}),
            true,
        ),
        (
            json!({"generation":8,"entries":[{"seq":"2","updatedSeq":"9","entryKind":"send-message","body":body}]}),
            false,
        ),
        (
            json!({"generation":7,"entries":[{"seq":"3","updatedSeq":"9","entryKind":"send-message","body":body}]}),
            false,
        ),
        (
            json!({"generation":7,"entries":[{"seq":"2","updatedSeq":"10","entryKind":"send-message","body":body}]}),
            true,
        ),
    ] {
        let (base, server) = serve(
            Router::new()
                .route("/aiserver.v1.GrokBotService/ListGrokBotTranscriptEntries", post(list))
                .with_state(reply),
        )
        .await;
        let client =
            client::Client::new(&base, Pool.candidates(ManagedAccountProvider::GrokBot).remove(0))
                .unwrap();
        let result = client.transcript_body("mine", 7, &entry, &context()).await;
        if ok {
            assert_eq!(result.unwrap(), text)
        } else {
            assert!(result.is_err())
        }
        server.abort();
    }
}

#[tokio::test]
async fn refused_message_fails_before_stream_acceptance_and_still_cleans_up() {
    async fn refused(
        State(state): State<Fixture>,
        Path(method): Path<String>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        if method == "SendGrokBotUserMessage" {
            return Json(json!({"delivery":"GROK_BOT_USER_MESSAGE_DELIVERY_REFUSED",
                "refusal":{"failureCode":"unpaid_invoice","message":"Billing needs attention"}}))
            .into_response();
        }
        rpc(State(state), Path(method), headers, bytes).await
    }
    let fixture = Fixture {
        calls: Default::default(),
        output: String::new(),
        failure: None,
        truncate: false,
    };
    let (base, server) = serve(
        Router::new()
            .route("/aiserver.v1.GrokBotService/{method}", post(refused))
            .with_state(fixture.clone()),
    )
    .await;
    let body = serde_json::from_value(
        json!({"model":"default","stream":true,"messages":[{"role":"user","content":"hi"}]}),
    )
    .unwrap();
    let response = GrokBotProvider {
        base,
    }
    .handle_messages(body, context())
    .await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(fixture.calls.lock().unwrap().last().unwrap().0, "DeleteGrokBotAgent");
    server.abort();
}

#[tokio::test]
async fn truncated_agent_listing_cannot_prove_cleanup() {
    async fn list(State(truncated): State<bool>) -> Json<Value> {
        Json(json!({"agents":[{"agentId":"unrelated","id":"never-delete"}],"truncated":truncated}))
    }
    for truncated in [false, true] {
        let (base, server) = serve(
            Router::new()
                .route("/aiserver.v1.GrokBotService/ListGrokBotAgents", post(list))
                .with_state(truncated),
        )
        .await;
        let client =
            client::Client::new(&base, Pool.candidates(ManagedAccountProvider::GrokBot).remove(0))
                .unwrap();
        let result = stream::cleanup(&client, "mine", None, &context()).await;
        assert_eq!(result.is_err(), truncated);
        server.abort();
    }
}

#[tokio::test]
async fn blob_presign_must_match_the_exact_transcript_hash() {
    async fn presign(Json(body): Json<Value>) -> Json<Value> {
        assert_eq!(body["relPaths"], json!([format!("blobs/{}", "a".repeat(64))]));
        Json(
            json!({"instructions":[{"relPath":"blobs/unrelated","url":"https://example.com/unrelated"}]}),
        )
    }
    let (base, server) = serve(
        Router::new().route("/aiserver.v1.GrokBotService/PresignSandBoxStoreReads", post(presign)),
    )
    .await;
    let client =
        client::Client::new(&base, Pool.candidates(ManagedAccountProvider::GrokBot).remove(0))
            .unwrap();
    let result = client
        .transcript_body("mine", 1, &json!({"blobHash":"a".repeat(64)}), &context())
        .await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("requested transcript blob")
    );
    assert!(
        client
            .transcript_body("mine", 1, &json!({"blobHash":"../secret"}), &context())
            .await
            .unwrap_err()
            .to_string()
            .contains("Invalid")
    );
    server.abort();
}

#[test]
fn idle_status_is_independent_of_reply_delivery_and_rejects_running_or_approval_state() {
    use base64::Engine;
    let mut transcript = stream::Transcript::default();
    let idle = json!({"statuses":[{"agentId":"mine"}]});
    assert!(transcript.status_idle(&idle, "mine").unwrap());
    let body = base64::engine::general_purpose::STANDARD.encode(
        json!({"kind":"send-message","message":{"type":"text","content":"reply"}}).to_string(),
    );
    transcript.apply(&json!({"rows":{"agentId":"mine","entries":[{"seq":"2","entryKind":"send-message","body":body}]}}),"mine").unwrap();
    assert!(transcript.status_idle(&idle, "mine").unwrap());
    assert!(
        transcript
            .status_idle(&json!({"statuses":[{"agentId":"other"}]}), "mine")
            .is_err()
    );
    assert!(
        !transcript
            .status_idle(&json!({"statuses":[{"agentId":"mine","isRunning":true}]}), "mine")
            .unwrap()
    );
    for flag in ["isRunning", "isComposingMessage", "isRetrying", "hasRunningSubagents"] {
        assert!(
            !transcript
                .status_idle(
                    &json!({"statuses":[{"agentId":"mine","live":{"agentId":"mine",flag:true}}]}),
                    "mine"
                )
                .unwrap()
        );
    }
    for live in [
        json!({"agentId":"other"}),
        json!({"agentId":"mine","awaiting":{}}),
        json!({"agentId":"mine","boxHandoffRequestId":"approval"}),
    ] {
        assert!(
            transcript
                .status_idle(&json!({"statuses":[{"agentId":"mine","live":live}]}), "mine")
                .is_err()
        );
    }
}

#[tokio::test]
async fn idle_before_first_watch_reply_reads_durable_output_instead_of_failing() {
    async fn delayed_rows(
        State(state): State<Fixture>,
        Path(method): Path<String>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        let agent = state
            .calls
            .lock()
            .unwrap()
            .first()
            .map(|(_, body)| body["agentId"].clone());
        match method.as_str() {
            "WatchGrokBotTranscripts" => {
                let mut frames = Vec::new();
                for live in [
                    json!({"agentId":agent,"isRunning":true}),
                    json!({"agentId":agent,"awaiting":null}),
                ] {
                    frames.extend(encode_connect_frame(
                        json!({"agentState":{"live":[live]}}).to_string(),
                        0,
                    ));
                }
                ([("content-type", "application/connect+json")], frames).into_response()
            },
            "ListGrokBotAgentStatuses" => {
                Json(json!({"statuses":[{"agentId":agent}]})).into_response()
            },
            "ListGrokBotTranscriptEntries" => {
                use base64::Engine;
                let body = base64::engine::general_purpose::STANDARD.encode(
                    json!({"kind":"send-message","message":{"type":"text","content":state.output}})
                        .to_string(),
                );
                Json(json!({"entries":[{"seq":"3","entryKind":"send-message","body":body}]}))
                    .into_response()
            },
            _ => rpc(State(state), Path(method), headers, bytes).await,
        }
    }
    for streaming in [false, true] {
        let fixture = Fixture {
            calls: Default::default(),
            output: "~~~~llm-access\ncomplete\n~~~~".into(),
            failure: None,
            truncate: false,
        };
        let (base, server) = serve(
            Router::new()
                .route("/aiserver.v1.GrokBotService/{method}", post(delayed_rows))
                .with_state(fixture.clone()),
        )
        .await;
        let body = serde_json::from_value(json!({"model":"default","stream":streaming,"messages":[{"role":"user","content":"hi"}]})).unwrap();
        let response = GrokBotProvider {
            base,
        }
        .handle_messages(body, context())
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let value = if streaming {
            crate::anthropic::accumulate::message_from_sse(&bytes).unwrap()
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        assert_eq!(value["content"][0]["text"], "complete");
        assert_eq!(
            fixture
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(method, _)| method == "DeleteGrokBotAgent")
                .count(),
            1
        );
        server.abort();
    }
}

#[tokio::test]
async fn reply_completes_from_durable_tail_when_watch_lags_or_omits_live_transitions() {
    async fn rpc_without_live(
        State((state, interim_idle, tail_reads)): State<(
            Fixture,
            bool,
            Arc<std::sync::atomic::AtomicUsize>,
        )>,
        Path(method): Path<String>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        let agent = state
            .calls
            .lock()
            .unwrap()
            .first()
            .map(|(_, body)| body["agentId"].clone());
        if method == "WatchGrokBotTranscripts" {
            use base64::Engine;
            let body: Value = serde_json::from_slice(&bytes[5..]).unwrap();
            assert_eq!(body["includeUnlistedAgents"], true);
            let entry = base64::engine::general_purpose::STANDARD.encode(
                json!({"kind":"send-message","message":{"type":"text","content":
                    if state.truncate { "Reading the request." } else { &state.output }}})
                .to_string(),
            );
            let frame = json!({"rows":{"agentId":agent,"entries":[{"seq":"2","entryKind":"send-message","body":entry}]}});
            let first = encode_connect_frame(frame.to_string(), 0);
            let body = if interim_idle {
                use futures_util::{StreamExt, stream};
                let frames = stream::once(async move { Ok::<_, std::io::Error>(first) }).chain(
                    stream::once(async {
                        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
                        Ok::<_, std::io::Error>(encode_connect_frame("{}", 0))
                    }),
                );
                axum::body::Body::from_stream(frames)
            } else {
                axum::body::Body::from(first)
            };
            return ([("content-type", "application/connect+json")], body).into_response();
        }
        if method == "ListGrokBotAgentStatuses" {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["agentIds"], json!([agent]));
            return Json(json!({"statuses":[{"agentId":agent}]})).into_response();
        }
        if method == "ListGrokBotTranscriptEntries" {
            use base64::Engine;
            let read = tail_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let mut expected = json!({"agentId":agent,"sessionId":"","generation":0,"limit":64});
            if state.truncate && body.get("beforeSeq").is_some() {
                expected["beforeSeq"] = json!("7");
                assert_eq!(body, expected);
                return Json(json!({"entries":[{"seq":"2","entryKind":"message"}]}))
                    .into_response();
            }
            assert_eq!(body, expected);
            if interim_idle && read == 0 {
                let progress = base64::engine::general_purpose::STANDARD.encode(
                    json!({"kind":"send-message","message":{"type":"text","content":"Reading the request."}}).to_string());
                return Json(
                    json!({"entries":[{"seq":"2","entryKind":"send-message","body":progress}]}),
                )
                .into_response();
            }
            let entry = base64::engine::general_purpose::STANDARD.encode(
                json!({"kind":"send-message","message":{"type":"text","content":state.output}})
                    .to_string(),
            );
            let mut entries = vec![
                json!({"seq":if state.truncate {"70"} else {"2"},"entryKind":"send-message","body":entry}),
            ];
            if state.truncate {
                entries.extend(
                    (7..70)
                        .rev()
                        .map(|seq| json!({"seq":seq.to_string(),"entryKind":"message"})),
                );
            }
            return Json(json!({"entries":entries})).into_response();
        }
        rpc(State(state), Path(method), headers, bytes).await
    }
    for (lagged, interim_idle) in [(false, false), (true, false), (true, true)] {
        let tail_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fixture = Fixture {
            calls: Default::default(),
            output: "~~~~llm-access\nSTATUS_OK\n~~~~".into(),
            failure: None,
            truncate: lagged,
        };
        let (base, server) = serve(
            Router::new()
                .route("/aiserver.v1.GrokBotService/{method}", post(rpc_without_live))
                .with_state((fixture.clone(), interim_idle, tail_reads.clone())),
        )
        .await;
        let body = serde_json::from_value(
            json!({"model":"default","messages":[{"role":"user","content":"hi"}]}),
        )
        .unwrap();
        let response = GrokBotProvider {
            base,
        }
        .handle_messages(body, context())
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("STATUS_OK"));
        if interim_idle {
            assert_eq!(tail_reads.load(std::sync::atomic::Ordering::Relaxed), 3);
        }
        assert_eq!(fixture.calls.lock().unwrap().last().unwrap().0, "DeleteGrokBotAgent");
        server.abort();
    }
}

#[test]
fn transcript_generation_cannot_change_without_a_reset_error() {
    let mut transcript = stream::Transcript::default();
    transcript
        .apply(&json!({"rows":{"agentId":"mine","generation":1}}), "mine")
        .unwrap();
    assert!(
        transcript
            .apply(&json!({"rows":{"agentId":"mine","generation":2}}), "mine")
            .is_err()
    );
}
