//! No live services. Verify the order at both peers and in one final journal.
use super::*;

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn ordinary_liftgate_priority_never_visits_the_protected_node_twice() {
    use crate::provider::liftgate;
    let _serial = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(true, false, Verdict::Allow).await;
    let setup = business(&peers, Entry::Legacy, false).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let handler = move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
        let n = count.fetch_add(1, Ordering::SeqCst);
        async move {
            if n >= 2 {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"error":{"type":"overloaded_error","message":"unavailable"}})),
                )
                    .into_response();
            }
            let mut receipt: Value =
                serde_json::from_slice(headers[llm_access_handoff::HANDOFF].as_bytes())
                    .expect("handoff");
            receipt.as_object_mut().expect("link").extend(
                json!({
                    "instance":"claude-code","protocol":"anthropic_messages","model":body["model"],
                    "stage":if n==0 {"fresh"}else{"P1"},"status":"completed",
                    "session_ref":"228e9f1fa9b42a61fb626b50","files":"reclaimed"
                })
                .as_object()
                .expect("fixture metadata")
                .clone(),
            );
            let mut response=Json(json!({"id":format!("msg_fixture_{n}"),"type":"message","role":"assistant",
                "model":body["model"],"content":[{"type":"text","text":"Known."}],"stop_reason":"end_turn",
                "usage":{"input_tokens":12,"output_tokens":4}})).into_response();
            response
                .headers_mut()
                .insert(llm_access_handoff::RECEIPT, receipt.to_string().parse().expect("receipt"));
            response
        }
    };
    let peer = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("local fixture");
    let base = format!("http://{}", peer.local_addr().expect("address"));
    let app = Router::new().route("/p/claude-code/v1/messages", axum::routing::post(handler));
    let server = tokio::spawn(async move { axum::serve(peer, app).await.expect("serve fixture") });
    liftgate::with_fixture(&base,async {
        let mut history=Vec::new();
        for turn in 0..4 {
            history.push(json!({"role":"user","content":format!("Count green cards on shelf {turn}")}));
            let mut request=kiro_source_request(false);
            *request.body_mut()=Body::from(json!({"model":"claude-opus-4-8","stream":false,"max_tokens":128,"messages":history}).to_string());
            let (status,body)=execute_request(&setup,request).await;
            assert_eq!(status,StatusCode::OK,"{body}");
            let root=root_usage(&setup).await;
            setup.store.usage_events.lock().expect("fixture journal").clear();
            let rows=request_attempts(&root);
            let diag:Value=serde_json::from_str(root.routing_diagnostics_json.as_deref().expect("diagnostics")).expect("json");
            let plan=&diag["session_priority"];
            let actual:Vec<_>=rows.iter().map(|r|{
                let d=&r["routing_diagnostics_json"];
                if d["moderation_fallback"]["target_provider"]==liftgate::PROVIDER {"liftgate"}
                else if d["moderation_fallback"]["target_model"]=="grok-4.7" {"grok"}
                else if d["sol_pool_fallback"]["sent"]==true {"sol"} else {"kiro"}
            }).collect();
            match turn {
                0=>assert_eq!(actual,["kiro","liftgate"],"{plan}"),
                1=>assert_eq!(actual,["liftgate"],"{plan}"),
                2=>{
                    assert_eq!(actual,["liftgate","kiro","grok"],"{plan}");
                    assert_eq!(plan["excluded"],true);
                    assert_eq!(plan["completed_node"],"grok");
                }
                _=>assert_eq!(actual,["grok"],"{plan}"),
            }
            let snapshot=setup.state.recent_usage.read(&root.event_id).expect("live receipt");
            let row:Value=serde_json::from_slice(&snapshot).expect("live JSON");
            assert_eq!(row["live_state"],"completed");
            assert_eq!(row["status_code"],root.status_code);
            let live:Value=serde_json::from_str(row["routing_diagnostics_json"].as_str().expect("live routing")).expect("routing");
            assert_eq!(live["session_priority"],*plan);
            assert_eq!(live["request_chain"]["attempts"].as_array().expect("attempts").len(),actual.len());
            history.push(json!({"role":"assistant","content": if turn < 2 {"Known."} else {"reviewed hop"}}));
        }
    }).await;
    server.abort();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn last_success_precedes_kiro_then_remaining_targets_without_repeat() {
    let _serial = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(true, false, Verdict::GrokOnce).await;
    let setup = business(&peers, Entry::Legacy, false).await;
    let mut history = Vec::new();
    for turn in 0..4 {
        let mut request = kiro_source_request(turn == 2);
        if turn == 3 {
            request
                .headers_mut()
                .insert("x-project-id", "different".parse().expect("fixture"));
        }
        history
            .push(json!({"role":"user","content":format!("Count the green cards in box {turn}")}));
        *request.body_mut() = Body::from(
            json!({
                "model":"claude-opus-4-8","max_tokens":128,"messages":history,"stream":turn==2
            })
            .to_string(),
        );
        let (status, body) = execute_request(&setup, request).await;
        assert_eq!(status, StatusCode::OK, "turn {turn} {body}");
        let event = root_usage(&setup).await;
        setup.store.usage_events.lock().expect("rows").clear();
        let rows = request_attempts(&event);
        let detail: Value =
            serde_json::from_str(event.routing_diagnostics_json.as_deref().expect("chain"))
                .expect("json");
        let plan = &detail["session_priority"];
        let actual: Vec<_> = rows
            .iter()
            .map(|r| {
                let d = &r["routing_diagnostics_json"];
                if d["sol_pool_fallback"]["sent"] == true {
                    "sol"
                } else if d["moderation_fallback"]["target_model"] == "grok-4.7" {
                    "grok"
                } else {
                    "kiro"
                }
            })
            .collect();
        match turn {
            0 => assert_eq!(actual, ["kiro", "grok"], "{detail}"),
            1 => {
                assert_eq!(actual, ["grok", "kiro", "sol"], "{detail}");
                assert_eq!(plan["priority"], true);
                assert_eq!(plan["excluded"], true);
                assert_eq!(plan["completed_node"], "sol");
            },
            2 => {
                assert_eq!(actual, ["sol"], "{detail}");
                assert_eq!(plan["node"], "sol");
                assert_eq!(plan["priority"], true);
            },
            _ => {
                assert_eq!(actual, ["kiro", "grok", "sol"], "{detail}");
                assert_eq!(plan["priority"], false);
            },
        }
        history.push(json!({"role":"assistant","content":if turn==0 {"reviewed hop"} else {"Sol fixture answer"}}));
    }
    assert_eq!(*peers.calls.lock().expect("peer calls"), [
        "grok-4.7",
        "grok-4.7",
        "gpt-5.6-sol",
        "gpt-5.6-sol",
        "grok-4.7",
        "gpt-5.6-sol"
    ]);
}
