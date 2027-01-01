//! A large parallel-tool history using synthetic PNG data and a local peer.
use super::*;

fn result_image(index: usize) -> String {
    // Match the existing padded PNG fixtures. Retained images have equal
    // encoded length, so reducing half the combined bytes removes five.
    let mut bytes = SAMPLE_PNG_BYTES.to_vec();
    bytes.push(index as u8);
    bytes.resize(if index < 46 { 409_800 } else { 469_431 }, 0);
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn history() -> Bytes {
    let mut messages = vec![json!({"role":"user","content":"Compare the example cards"})];
    let mut images = 0;
    let mut calls = 0;
    for round in 0..45 {
        let mut uses = Vec::new();
        let mut outputs = Vec::new();
        let count = match round {
            0..=16 => 1,
            17..=27 => 2,
            28..=41 => 3,
            _ => 4,
        };
        for _ in 0..count {
            let id = format!("call_{calls}");
            uses.push(json!({"type":"tool_use","name":"get_number","id":id,"input":{"card":id}}));
            let mut content =
                vec![json!({"type":"text","text":format!("result-{id} {}", "card ".repeat(190))})];
            if round >= 27 {
                content.push(json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":result_image(images)}}));
                images += 1;
            }
            outputs.push(json!({"type":"tool_result","tool_use_id":id,"content":content}));
            calls += 1;
        }
        messages.push(json!({"role":"assistant","content":uses}));
        messages.push(json!({"role":"user","content":outputs}));
    }
    messages.push(json!({"role":"system","content":"Keep the card numbers."}));
    assert_eq!((messages.len(), calls, images), (92, 93, 56));
    let body = json!({
        "model":"claude-opus-5-6","max_tokens":128,"stream":false,
        "messages":messages,
        "tools":[{"name":"get_number","description":"fixture","input_schema":{"type":"object","properties":{"card":{"type":"string"}}}}]
    });
    Bytes::from(serde_json::to_vec(&body).expect("request"))
}

#[tokio::test]
#[allow(clippy::await_holding_lock, reason = "serialize native fixture environment")]
async fn sol_large_tool_history_is_trimmed_once_without_losing_current_parallel_results() {
    let _lock = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let peers = Peers::start(true, false, Verdict::SizeOnce).await;
    let setup = business(&peers, Entry::KiroOnly, false).await;
    setup
        .store
        .kiro_context_compaction_enabled
        .store(true, Ordering::SeqCst);
    setup
        .store
        .kiro_image_pruning_enabled
        .store(true, Ordering::SeqCst);
    let mut request = kiro_source_request(false);
    let original = history();
    let size = original.len();
    assert!((31_000_000..32_000_000).contains(&size));
    *request.body_mut() = Body::from(original);
    let (status, body) = execute_request(&setup, request).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let root = root_usage(&setup).await;
    assert_eq!(root.request_body_bytes, Some(size as i64));
    let attempts = request_attempts(&root);
    let diagnostics = &attempts.last().expect("sol")["routing_diagnostics_json"];
    let report = &diagnostics["kiro_size_recovery"];
    assert_eq!(report["history_images"], 6);
    assert_eq!(report["current_images"], 4);
    assert_eq!(report["removed_images"], 5);
    let inputs = peers.review_inputs.lock().expect("inputs");
    assert_eq!(inputs.len(), 2);
    assert_eq!(report["before_bytes"], inputs[0].len());
    assert_eq!(report["after_bytes"], inputs[1].len());
    assert!(inputs[0].len() - inputs[1].len() > 3_000_000);
    for (index, wire) in inputs.iter().enumerate() {
        let value: Value = serde_json::from_str(wire).expect("wire");
        let items = value["input"].as_array().expect("items");
        for kind in ["function_call", "function_call_output"] {
            let ids: Vec<_> = items
                .iter()
                .filter(|v| v["type"] == kind)
                .map(|v| v["call_id"].as_str().expect("id"))
                .collect();
            assert_eq!(ids.len(), 93);
            for i in 0..93 {
                assert!(ids.contains(&format!("call_{i}").as_str()));
            }
        }
        for i in 46..56 {
            assert_eq!(wire.contains(&result_image(i)), index == 0 || i >= 51, "image {i}");
        }
        assert!(wire.contains("result-call_92"));
    }
}
