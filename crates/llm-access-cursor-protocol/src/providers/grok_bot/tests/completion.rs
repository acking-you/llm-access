use base64::Engine;

use super::*;
use crate::providers::cursor::connect::FLAG_END;

type Chunks = Arc<dyn Fn(&str) -> Vec<Vec<u8>> + Send + Sync>;

fn frame(value: Value) -> Vec<u8> {
    encode_connect_frame(value.to_string(), 0).to_vec()
}

fn reply(agent: &str, text: &str) -> Value {
    json!({"rows":{"agentId":agent,"entries":[{
        "seq":if text == "FINAL_OK" {"3"} else {"2"}, "entryKind":"send-message",
        "body":base64::engine::general_purpose::STANDARD.encode(
            json!({"kind":"send-message","message":{"type":"text",
                "content":format!("~~~~llm-access\n{text}\n~~~~")}}).to_string())
    }]}})
}

fn live(agent: &str, running: bool) -> Value {
    json!({"agentState":{"live":[{"agentId":agent,"isRunning":running}]}})
}

fn finished(agent: &str) -> Vec<u8> {
    [frame(live(agent, true)), frame(reply(agent, "FINAL_OK")), frame(live(agent, false))].concat()
}

async fn exercise_completion(
    chunks: impl Fn(&str) -> Vec<Vec<u8>> + Send + Sync + 'static,
    status_running: bool,
) -> (u16, String) {
    async fn upstream(
        State((fixture, chunks, running)): State<(Fixture, Chunks, bool)>,
        Path(method): Path<String>,
        headers: HeaderMap,
        bytes: Bytes,
    ) -> Response {
        let agent = fixture
            .calls
            .lock()
            .unwrap()
            .first()
            .map(|(_, body)| body["agentId"].as_str().unwrap().to_owned());
        if method == "WatchGrokBotTranscripts" {
            use futures_util::{StreamExt, stream};
            let chunks = chunks(agent.as_deref().unwrap());
            let stream =
                stream::iter(chunks.into_iter().enumerate()).then(|(index, chunk)| async move {
                    if index > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    Ok::<_, std::io::Error>(chunk)
                });
            return (
                [("content-type", "application/connect+json")],
                axum::body::Body::from_stream(stream),
            )
                .into_response();
        }
        if method == "ListGrokBotAgentStatuses" {
            return Json(json!({"statuses":[{"agentId":agent,"isRunning":running}]}))
                .into_response();
        }
        if method == "ListGrokBotTranscriptEntries" {
            return Json(
                json!({"entries":reply(agent.as_deref().unwrap(), "FINAL_OK")["rows"]["entries"]}),
            )
            .into_response();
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
            .route("/aiserver.v1.GrokBotService/{method}", post(upstream))
            .with_state((fixture.clone(), Arc::new(chunks) as Chunks, status_running)),
    )
    .await;
    let response = GrokBotProvider {
        base,
    }
    .handle_messages(
        serde_json::from_value(
            json!({"model":"default","messages":[{"role":"user","content":"hi"}]}),
        )
        .unwrap(),
        RequestContext {
            req_id: "completion-regression".into(),
            client_request_id: None,
            stainless_helper: None,
            session_id: None,
            provider: "grok_bot".into(),
            monitor: None,
            managed_context: Some(managed()),
            claude_code: Default::default(),
            hold_http_until_live_open: false,
        },
    )
    .await;
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    let calls = fixture.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(method, _)| method == "DeleteGrokBotAgent")
            .count(),
        1
    );
    assert_eq!(calls.last().unwrap().0, "DeleteGrokBotAgent");
    server.abort();
    (status, text)
}

#[tokio::test]
async fn split_failure_cannot_be_ignored_by_watch_or_status_completion() {
    for watch_complete in [false, true] {
        for split in [3, 12] {
            let (status, _) = exercise_completion(move |agent| {
                let mut first = if watch_complete {finished(agent)} else {frame(reply(agent,"FINAL_OK"))};
                let failure = frame(json!({"turnFailed":{"agentId":agent,
                    "code":"GROK_BOT_TURN_FAILURE_CODE_UNPAID_INVOICE","summary":"Billing needs attention"}}));
                first.extend_from_slice(&failure[..split]);
                vec![first, failure[split..].to_vec()]
            }, false).await;
            assert_eq!(status, 429, "watch_complete={watch_complete}, split={split}");
        }
    }
}

#[tokio::test]
async fn clean_end_preserves_completed_reply_with_or_without_watch_state() {
    for watch_complete in [false, true] {
        for empty in [false, true] {
            let (status, text) = exercise_completion(
                move |agent| {
                    let mut bytes = if watch_complete {
                        finished(agent)
                    } else {
                        frame(reply(agent, "FINAL_OK"))
                    };
                    bytes.extend(encode_connect_frame(if empty { "" } else { "{}" }, FLAG_END));
                    vec![bytes]
                },
                false,
            )
            .await;
            assert_eq!(status, 200, "{text}");
            assert!(text.contains("FINAL_OK"));
        }
    }
}

#[tokio::test]
async fn error_end_wins_over_completed_reply_even_when_split() {
    for split in [0, 3, 12] {
        let (status, _) = exercise_completion(
            move |agent| {
                let mut first = finished(agent);
                let end = encode_connect_frame(
                    r#"{"error":{"code":"resource_exhausted","message":"quota exhausted"}}"#,
                    FLAG_END,
                );
                if split == 0 {
                    first.extend(end);
                    vec![first]
                } else {
                    first.extend_from_slice(&end[..split]);
                    vec![first, end[split..].to_vec()]
                }
            },
            false,
        )
        .await;
        assert_eq!(status, 429, "split={split}");
    }
}

#[tokio::test]
async fn later_busy_state_waits_for_the_actual_final_reply() {
    for same_frame in [false, true] {
        let (status, text) = exercise_completion(
            move |agent| {
                let mut first =
                    [frame(live(agent, true)), frame(reply(agent, "PROVISIONAL"))].concat();
                let busy = json!({"agentId":agent,"hasRunningSubagents":true});
                if same_frame {
                    first.extend(frame(json!({"agentState":{"live":[{"agentId":agent},busy]}})));
                } else {
                    first.extend(frame(live(agent, false)));
                    first.extend(frame(json!({"agentState":{"live":[busy]}})));
                }
                vec![first, [frame(reply(agent, "FINAL_OK")), frame(live(agent, false))].concat()]
            },
            true,
        )
        .await;
        assert_eq!(status, 200, "{text}");
        assert!(text.contains("FINAL_OK"), "Agent was interrupted while busy: {text}");
    }
}

#[tokio::test]
async fn split_heartbeat_preserves_prior_completion() {
    let (status, text) = exercise_completion(
        |agent| {
            let mut first = finished(agent);
            let heartbeat = frame(json!({"heartbeat":{"serverTimeMs":"1"}}));
            first.extend_from_slice(&heartbeat[..3]);
            vec![first, heartbeat[3..].to_vec()]
        },
        true,
    )
    .await;
    assert_eq!(status, 200, "{text}");
    assert!(text.contains("FINAL_OK"));
}

#[tokio::test]
async fn an_idle_state_for_an_earlier_reply_cannot_complete_a_newer_reply() {
    let (status, _) = exercise_completion(
        |agent| {
            let first = [
                frame(live(agent, true)),
                frame(reply(agent, "PROVISIONAL")),
                frame(live(agent, false)),
                frame(reply(agent, "FINAL_OK")),
            ]
            .concat();
            let failure = frame(json!({"turnFailed":{"agentId":agent,
            "code":"GROK_BOT_TURN_FAILURE_CODE_UNPAID_INVOICE"}}));
            vec![first, failure]
        },
        true,
    )
    .await;
    assert_eq!(status, 429);
}

#[tokio::test]
async fn incomplete_frame_after_completion_is_not_success() {
    let (status, _) = exercise_completion(
        |agent| {
            let mut bytes = finished(agent);
            bytes.extend_from_slice(&frame(json!({"turnFailed":{"agentId":agent}}))[..3]);
            vec![bytes]
        },
        false,
    )
    .await;
    assert_eq!(status, 502);
}

#[tokio::test]
async fn clean_end_does_not_complete_a_busy_turn() {
    let (status, _) = exercise_completion(
        |agent| {
            let mut bytes = [frame(live(agent, true)), frame(reply(agent, "FINAL_OK"))].concat();
            bytes.extend(encode_connect_frame("{}", FLAG_END));
            vec![bytes]
        },
        true,
    )
    .await;
    assert_eq!(status, 502);
}

#[tokio::test]
async fn malformed_end_or_data_after_end_is_rejected() {
    for payload in ["not-json", "[]", r#"{"error":{}}"#] {
        let (status, _) = exercise_completion(
            move |agent| {
                let mut bytes = finished(agent);
                bytes.extend(encode_connect_frame(payload, FLAG_END));
                vec![bytes]
            },
            false,
        )
        .await;
        assert_eq!(status, 502, "{payload}");
    }
    for partial in [false, true] {
        let (status, _) = exercise_completion(
            move |agent| {
                let mut bytes = finished(agent);
                bytes.extend(encode_connect_frame("{}", FLAG_END));
                let trailing = frame(json!({}));
                bytes.extend_from_slice(if partial { &trailing[..3] } else { &trailing });
                vec![bytes]
            },
            false,
        )
        .await;
        assert_eq!(status, 502);
    }
}
