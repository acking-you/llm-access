//! Exercise the full request gate, fallback, reply observer and next tool turn.
use super::*;
use crate::provider::{liftgate, provider_entry};

async fn send(setup: &Setup, messages: &[Value], stream: bool) -> Value {
    let mut request = kiro_source_request(stream);
    *request.body_mut() = Body::from(
        json!({
            "model":"claude-opus-4-8","max_tokens":128,"stream":stream,
            "tools":[{"name":"lookup","input_schema":{"type":"object"}}], "messages":messages,
        })
        .to_string(),
    );
    let response = provider_entry(setup.state.clone(), request).await;
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("fixture response");
    assert_eq!(status, StatusCode::OK);
    if stream {
        let frames = std::str::from_utf8(&body).expect("SSE");
        assert!(frames.contains("message_stop"));
        let content = frames
            .lines()
            .filter_map(|line| {
                serde_json::from_str::<Value>(line.strip_prefix("data:")?.trim()).ok()
            })
            .filter(|v| v["type"] == "content_block_start")
            .map(|v| v["content_block"].clone())
            .collect::<Vec<_>>();
        return json!({"content":content});
    }
    serde_json::from_slice(&body).expect("fixture JSON")
}

fn tool_turn(n: usize, headers: axum::http::HeaderMap, body: Value) -> Response {
    let stream = body["stream"] == true;
    let mut receipt: Value =
        serde_json::from_slice(headers[llm_access_handoff::HANDOFF].as_bytes())
            .expect("private link");
    let meta = json!({"instance":"claude-code","protocol":"anthropic_messages",
        "model":body["model"],"stage":if n==0{"P2"}else{"P0"},"status":if stream{"running"}else{"waiting"},
        "session_ref":"228e9f1fa9b42a61fb626b50","files":"reclaimed"});
    receipt
        .as_object_mut()
        .expect("link")
        .extend(meta.as_object().expect("meta").clone());
    let mut reply = json!({"id":format!("msg_{n}"),"type":"message","role":"assistant","model":body["model"],
        "content":[{"type":"text","text":"Checking."},
            {"type":"tool_use","id":format!("toolu_batch_{n}"),"name":"lookup",
                "input":{"q":if n==4 && !stream {"new evidence"}else{"check"}}}],
        "stop_reason":"tool_use","usage":{"input_tokens":12,"output_tokens":6}});
    let mut response = if stream {
        let content = reply["content"].take();
        reply["content"] = json!([]);
        reply["stop_reason"] = Value::Null;
        let events = [
            json!({"type":"message_start","message":reply}),
            json!({"type":"content_block_start","index":0,"content_block":content[0]}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"content_block_start","index":1,"content_block":content[1]}),
            json!({"type":"content_block_stop","index":1}),
            json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":6}}),
            json!({"type":"message_stop"}),
        ];
        let frames = events
            .iter()
            .map(|v| format!("event: {}\ndata: {v}\n\n", v["type"].as_str().expect("event")))
            .collect::<String>();
        ([(header::CONTENT_TYPE, "text/event-stream")], frames).into_response()
    } else {
        Json(reply).into_response()
    };
    response
        .headers_mut()
        .insert(llm_access_handoff::RECEIPT, receipt.to_string().parse().expect("receipt"));
    response
}


async fn attempts(setup: &Setup, count: usize) -> Vec<Value> {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let reports: Vec<Value> = setup
                .store
                .usage_events
                .lock()
                .expect("fixture")
                .iter()
                .filter(|e| e.key_id != "review-key")
                .filter_map(|e| {
                    serde_json::from_str::<Value>(e.routing_diagnostics_json.as_ref()?).ok()
                })
                .filter(|d| d["request_chain"]["record_kind"] == "request")
                .filter_map(|d| {
                    d["request_chain"]["attempts"]
                        .as_array()?
                        .last()?
                        .get("routing_diagnostics_json")
                        .cloned()
                })
                .collect();
            if reports.len() >= count {
                return reports;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("settled usage")
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn liftgate_tool_history_reuses_only_the_verified_batch_and_scans_new_evidence() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    exercise(false).await;
    exercise(true).await;
    implicit().await;
}

// The ordinary path is Kiro first. Only an independently confirmed pending
// batch may preempt it. A 429 on that path restores the original order once,
// then closes the local window even for a different conversation.
async fn implicit() {
    let peers = Peers::start(true, false, Verdict::Allow).await;
    let mut setup = peers.configure_with_rpm(20).await;
    setup
        .store
        .kiro_thinking_guard_enabled
        .store(false, Ordering::SeqCst);
    terms(&setup);
    let gate = crate::moderation::ModerationGate::new(setup.store.clone());
    gate.reload().await.expect("moderation snapshot");
    setup.state.set_moderation_gate(gate);
    {
        let mut policy = setup.store.fallback.lock().expect("policy");
        policy.graph = None;
        policy.targets =
            serde_json::from_value(json!([{"provider_type":"cursor","model":"grok-4.7"}]))
                .expect("grok route");
        policy.enabled = false;
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let handler = move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
        let n = counter.fetch_add(1, Ordering::SeqCst);
        async move {
            if n == 2 {
                return (StatusCode::TOO_MANY_REQUESTS,[("retry-after","30"),("x-lg-quota-window","five_hour")],
                    Json(json!({"error":{"type":"rate_limit_error","message":"subscription exhausted"}}))).into_response();
            }
            tool_turn(n, headers, body)
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("local peer");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let app = Router::new().route("/p/claude-code/v1/messages", axum::routing::post(handler));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("peer") });
    let run = async {
        let mut messages = vec![json!({"role":"user","content":"Find the first item."})];
        for n in 0..4 {
            let reply = send(&setup, &messages, false).await;
            let rows = attempts(&setup, n + 1).await;
            let data = rows.last().expect("diagnostics");
            let chain: Vec<_> = setup
                .store
                .usage_events
                .lock()
                .expect("usage")
                .iter()
                .filter(|e| e.key_id != "review-key")
                .filter_map(|e| {
                    serde_json::from_str::<Value>(e.routing_diagnostics_json.as_ref()?).ok()
                })
                .filter(|v| v["request_chain"]["record_kind"] == "request")
                .filter_map(|v| v["request_chain"]["attempts"].as_array().cloned())
                .nth(n)
                .expect("request attempts");
            match n {
                0 => {
                    assert!(chain.len() >= 2, "{chain:?}");
                    assert!(data["liftgate_affinity"].is_null());
                },
                1 => {
                    assert_eq!(chain.len(), 1, "{chain:?}");
                    assert_eq!(data["liftgate_affinity"]["priority"], true, "{data}");
                    assert_eq!(data["liftgate_recovery"]["ownership"], "verified");
                    assert_eq!(data["liftgate_recovery"]["stage"], "P0");
                },
                2 => {
                    assert_eq!(chain[0]["status_code"], 429, "{chain:?}");
                    assert_eq!(
                        chain[0]["routing_diagnostics_json"]["liftgate_affinity"]["priority"],
                        true
                    );
                    assert!(chain.len() >= 3, "{chain:?}");
                    assert!(data["liftgate_recovery"].is_null());
                    assert_eq!(data["moderation_fallback"]["target_model"], "grok-4.7");
                    messages = vec![json!({"role":"user","content":"Find a different item."})];
                },
                _ => {
                    assert_eq!(data["liftgate"]["reason"], "liftgate_quota_window", "{data}");
                    assert_eq!(data["liftgate"]["sent"], false);
                    assert_eq!(data["moderation_fallback"]["target_model"], "grok-4.7");
                },
            }
            if n < 2 {
                assert_eq!(data["liftgate_admission"]["allowed"], true, "turn {n}");
                messages.push(json!({"role":"assistant","content":reply["content"]}));
                messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":reply["content"][1]["id"],"content":"ok"}]}));
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    };
    liftgate::with_fixture(&base, run).await;
    server.abort();
}

fn terms(setup: &Setup) {
    setup
        .store
        .moderation_categories
        .lock()
        .expect("categories")
        .push(ModerationCategory {
            code: "test".into(),
            label: "test".into(),
            description: "fixture definition".into(),
            severity: "high".into(),
            created_at_ms: 1,
        });
    for (id, word) in [(1, "old evidence"), (2, "new evidence")] {
        setup
            .store
            .moderation_snapshot
            .lock()
            .expect("terms")
            .keywords
            .push(ModerationKeyword {
                id,
                keyword: word.into(),
                categories: vec!["test".into()],
                note: None,
                source: "txt".into(),
                created_at_ms: 1,
            });
    }
}

async fn exercise(stream: bool) {
    let peers = Peers::start(true, false, Verdict::Allow).await;
    let mut setup = peers.configure_with_rpm(20).await;
    setup
        .store
        .kiro_thinking_guard_enabled
        .store(false, Ordering::SeqCst);
    terms(&setup);
    let gate = crate::moderation::ModerationGate::new(setup.store.clone());
    gate.reload().await.expect("moderation snapshot");
    setup.state.set_moderation_gate(gate);
    {
        let mut policy = setup.store.fallback.lock().expect("policy");
        policy.targets.clear();
        policy.graph = Some(
            serde_json::from_value(json!({"entry":"only","start_from_graph":true,"stages":[{
                "id":"only","name":"Only","nodes":[{"id":"grok","provider_type":"cursor","models":[
                    {"model":"*","upstream_model":"grok-4.7"}
                ]}]
            }]}))
            .expect("graph"),
        );
    }
    let next = Arc::new(AtomicUsize::new(0));
    let handler = move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
        let n = next.fetch_add(1, Ordering::SeqCst);
        async move { tool_turn(n, headers, body) }
    };
    let app = Router::new().route("/p/claude-code/v1/messages", axum::routing::post(handler));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("local peer");
    let base = format!("http://{}", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.expect("peer") });
    let run = async {
        if stream {
            streamed_chain(&setup, &peers).await;
            return;
        }
        buffered_chain(&setup, &peers).await;
    };
    liftgate::with_fixture(&base, run).await;
    server.abort();
}

async fn buffered_chain(setup: &Setup, peers: &Peers) {
    let mut messages = vec![
        json!({"role":"user","content":"Find the first item."}),
        json!({"role":"assistant","content":[{"type":"tool_use","name":"lookup","id":"c_1","input":{"q":"old evidence"}}]}),
        json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"c_1","content":"ok","cache_control":{"type":"ephemeral"}}]}),
    ];
    let mut original = Value::Null;
    for (n, expected) in [1, 1, 1, 2, 3, 4, 5].into_iter().enumerate() {
        if n == 3 {
            messages[0]["content"] = json!("Different request.");
        }
        if n == 4 {
            setup
                .store
                .moderation_categories
                .lock()
                .expect("categories")[0]
                .description = "updated fixture definition".into();
        }
        if n == 6 {
            messages.last_mut().expect("result")["content"][0]["content"] = json!("new evidence");
        }
        let reply = send(setup, &messages, false).await;
        let rows = attempts(setup, n + 1).await;
        let data = rows.last().expect("diagnostics");
        let review = &data["liftgate"]["review"];
        assert_eq!(data["liftgate_admission"]["allowed"], true, "{data}");
        assert_eq!(data["liftgate_affinity"]["priority"]==true, n>0 && n!=3, "turn {n}: {data}");
        if n > 0 && n != 3 {
            assert_eq!(data["liftgate_affinity"]["source_usage_id"], rows[n-1]["liftgate_recovery"]["usage_id"]);
            assert_eq!(data["liftgate_affinity"]["session_ref"], data["liftgate_recovery"]["session_ref"]);
            assert_eq!(data["fallback_graph"]["stage_id"],"tool-continuation");
        }
        assert_eq!(data["liftgate_recovery"]["receipt_verified"], true);
        if n > 0 {
            assert_eq!(data["liftgate_recovery"]["ownership"], "verified", "{data}");
            assert_eq!(data["liftgate_recovery"]["source"], "liftgate");
        }
        assert_eq!(
            peers.review_inputs.lock().expect("AI calls").len(),
            expected,
            "turn {n} {review}"
        );
        if n == 6 {
            assert_eq!(data["liftgate"]["reason"], "entry_approved");
        }
        if n == 0 {
            original = review["review_usage_event_id"].clone();
            assert!(original.is_string());
        }
        if n == 1 || n == 2 {
            assert_eq!(data["liftgate"]["reason"], "handoff_reused");
            assert_eq!(review["review_reused"], true);
            assert_eq!(review["review_usage_event_id"], original);
            assert_eq!(review["review_attempted"], false);
            assert_eq!(review["review_completed"], true);
            assert_eq!(review["new_tool_calls"], 1);
        } else {
            assert_eq!(review["review_attempted"], true);
            if n == 5 {
                assert_eq!(review["matched_keyword"], "new evidence");
            }
        }
        let last = messages.last_mut().expect("tool result");
        last["content"][0]
            .as_object_mut()
            .expect("block")
            .remove("cache_control");
        messages.push(json!({"role":"assistant","content":reply["content"]}));
        messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":reply["content"][1]["id"],"content":"ok","cache_control":{"type":"ephemeral"}}]}));
    }
}

// Simulate a client replaying a large prefix with two occurrences of the
// same old signal. A moved cache marker is harmless. A new instruction
// must always force a new content review even during a verified handoff.
async fn streamed_chain(setup: &Setup, peers: &Peers) {
    let mut messages = vec![json!({"role":"user","content":"Find matching items."})];
    for i in 0..122 {
        let id = format!("old_{i}");
        let query = if matches!(i, 73 | 89) { "old evidence" } else { "query" };
        messages.push(json!({"role":"assistant","content":[{"type":"tool_use","id":id,"name":"lookup","input":{"q":query}}]}));
        messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":"result ".repeat(550)}]}));
    }
    let mut reviews = 0;
    for n in 0..19 {
        let changed = matches!(n, 5 | 11 | 16);
        if n == 0 || changed {
            reviews += 1;
        }
        let reply = send(setup, &messages, true).await;
        let rows = attempts(setup, n + 1).await;
        let data = rows.last().expect("diagnostics");
        let review = &data["liftgate"]["review"];
        assert_eq!(data["liftgate_recovery"]["status"], "waiting");
        assert_eq!(data["liftgate_affinity"]["priority"]==true, n>0 && !changed, "turn {n}: {data}");
        assert_eq!(review["review_attempted"], n == 0 || changed, "turn {n} {review}");
        assert_eq!(peers.review_inputs.lock().expect("reviews").len(), reviews);
        if n > 0 && !changed {
            assert_eq!(review["review_reused"], true);
            assert_eq!(review["prior_tool_calls"], 121 + n);
        }
        messages.last_mut().expect("result")["content"][0]
            .as_object_mut()
            .expect("block")
            .remove("cache_control");
        if matches!(n, 4 | 10 | 15) {
            messages.push(json!({"role":"system","content":"Updated project scope."}));
        }
        messages.push(json!({"role":"assistant","content":reply["content"]}));
        messages.push(json!({"role":"user","content":[{"type":"tool_result","tool_use_id":reply["content"][1]["id"],
            "content":"ok","is_error":false,"cache_control":{"type":"ephemeral"}}]}));
    }
    assert_eq!(reviews, 4);
}
