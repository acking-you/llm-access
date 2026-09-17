use axum::{
    body::{Body, to_bytes},
    response::Response,
};
use llm_access_support::sse::{SseDecoder, encode_sse};
use serde_json::{Value, json};

use super::super::{OpaqueContextPolicy, ResponsesCompatibility};

fn request() -> Value {
    json!({"model":"grok-4.6", "stream":true, "instructions":"Preserve the workspace /tmp/project.",
        "tools":[{"type":"function", "name":"read", "parameters":{"type":"object"}}],
        "tool_choice":"required", "text":{"format":{"type":"json_object"}},
        "input":[{"role":"user", "content":"Remember checkpoint 7319."},
            {"type":"function_call", "name":"read", "call_id":"call_1", "arguments":"{}"},
            {"type":"function_call_output", "call_id":"call_1", "output":"work complete"},
            {"type":"compaction_trigger"}]})
}
fn completed() -> Value {
    json!({"id":"resp_summary", "object":"response", "status":"completed", "model":"grok-4.6",
        "output":[{"type":"message", "id":"msg_summary", "role":"assistant", "status":"completed", "content":[{"type":"output_text", "text":"Checkpoint 7319. Work complete. 下一步：验证。"}]}],
        "usage":{"input_tokens":100,"output_tokens":12,"total_tokens":112}})
}

#[test]
fn trigger_runs_summary_without_tools_and_retains_history() {
    let mut body = request();
    let original = body["input"].clone();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    assert_eq!(adapter.diagnostics()["compaction_requested"], true);
    assert!(!adapter.has_custom_tools());
    assert_eq!(body["tools"], json!([]));
    assert_eq!(body["tool_choice"], "none");
    assert!(body.pointer("/text/format").is_none());
    assert!(
        body["input"][0]["content"]
            .as_str()
            .unwrap()
            .contains("/tmp/project")
    );
    assert_eq!(body["input"][1], original[0]);
    assert_eq!(body["input"][2]["call_id"], original[1]["call_id"]);
    assert_eq!(body["input"][3], original[2]);
    crate::openai::responses_to_messages(&body).unwrap();
}

#[test]
fn misplaced_or_duplicate_triggers_fail_without_becoming_ordinary_turns() {
    for input in [
        json!([{"type":"compaction_trigger"},{"role":"user","content":"hello"}]),
        json!([{"type":"compaction_trigger"},{"type":"compaction_trigger"}]),
    ] {
        assert!(
            ResponsesCompatibility::prepare(
                &mut json!({"input":input}),
                OpaqueContextPolicy::Reject
            )
            .is_err()
        );
    }
}

#[tokio::test]
async fn json_checkpoint_replays_across_providers_and_policies_with_usage() {
    let mut body = request();
    body["stream"] = json!(false);
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let response = adapter
        .restore_response(
            Response::builder()
                .header("content-type", "application/json")
                .body(Body::from(completed().to_string()))
                .unwrap(),
            None,
            "req".into(),
        )
        .await;
    assert_eq!(response.status(), 200);
    let result: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(result["usage"], completed()["usage"]);
    assert_eq!(result["output"].as_array().unwrap().len(), 1);
    let item = &result["output"][0];
    assert_eq!(item["type"], "compaction");
    assert!(
        item["encrypted_content"]
            .as_str()
            .unwrap()
            .starts_with(super::PREFIX)
    );
    for policy in [OpaqueContextPolicy::Reject, OpaqueContextPolicy::PlaintextOnly] {
        for model in ["grok-4.6", "gemini-3.8-flash-tiered", "claude-sonnet-4-6"] {
            let mut replay =
                json!({"model":model,"input":[item,{"role":"user","content":"continue"}]});
            let adapter = ResponsesCompatibility::prepare(&mut replay, policy).unwrap();
            assert_eq!(adapter.diagnostics()["context_incomplete"], false);
            assert_eq!(replay["input"][0]["role"], "user");
            assert!(
                replay["input"][0]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("7319")
            );
            crate::openai::responses_to_messages(&replay).unwrap();
        }
    }
}

async fn stream_result(terminal: Value) -> Vec<Value> {
    let mut body = request();
    let adapter = ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::Reject).unwrap();
    let upstream = [
        json!({"type":"response.created","response":{"id":"resp_summary","status":"in_progress","output":[]}}),
        json!({"type":"response.output_text.delta","delta":"must not escape before completion"}),
        terminal,
    ].into_iter().flat_map(|event|encode_sse(event["type"].as_str(), &event.to_string())).collect::<Vec<_>>();
    // Exercise byte fragmentation through the real HTTP response adapter.
    let chunks = upstream
        .chunks(13)
        .map(|bytes| Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(bytes)))
        .collect::<Vec<_>>();
    let response = adapter
        .restore_response(
            Response::builder()
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(futures_util::stream::iter(chunks)))
                .unwrap(),
            None,
            "req".into(),
        )
        .await;
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let mut decoder = SseDecoder::default();
    let frames = decoder.push(&bytes).unwrap();
    decoder.finish().unwrap();
    frames
        .into_iter()
        .map(|frame| serde_json::from_str(&frame.data).unwrap())
        .collect()
}

#[tokio::test]
async fn sse_emits_one_final_checkpoint_with_contiguous_output_and_sequence_indices() {
    let events = stream_result(json!({"type":"response.completed","response":completed()})).await;
    assert_eq!(
        events
            .iter()
            .map(|e| e["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "response.created",
            "response.output_item.added",
            "response.output_item.done",
            "response.completed"
        ]
    );
    for (i, event) in events.iter().enumerate() {
        assert_eq!(event["sequence_number"], i);
    }
    assert_eq!(events[1]["output_index"], 0);
    assert_eq!(events[2]["output_index"], 0);
    assert_eq!(events[1]["item"], events[2]["item"]);
    assert_eq!(events[2]["item"], events[3]["response"]["output"][0]);
    assert_eq!(events[3]["response"]["usage"], completed()["usage"]);
}

#[tokio::test]
async fn truncated_failed_or_invalid_output_never_produces_a_checkpoint() {
    for kind in ["response.incomplete", "response.failed"] {
        let events = stream_result(json!({"type":kind,"response":{"status":kind.strip_prefix("response.").unwrap(),"output":completed()["output"],"error":{"message":"upstream failure"}}})).await;
        assert_eq!(events.last().unwrap()["type"], kind);
        assert_eq!(events.last().unwrap()["response"]["output"], json!([]));
        assert!(
            !events
                .iter()
                .any(|e| e["type"] == "response.output_item.done")
        );
    }
    for output in [
        json!([]),
        json!([{"type":"function_call","name":"exec"}]),
        json!([{"type":"message","content":[{"type":"refusal","refusal":"no"}]}]),
    ] {
        let mut response = completed();
        response["output"] = output;
        let events = stream_result(json!({"type":"response.completed","response":response})).await;
        let failed = events.last().unwrap();
        assert_eq!(failed["type"], "response.failed");
        assert_eq!(failed["response"]["error"]["code"], "compaction_failed");
        assert!(
            !events
                .iter()
                .any(|e| e["type"] == "response.output_item.done")
        );
    }
}

#[test]
fn malformed_gateway_checkpoint_is_rejected_not_silently_omitted() {
    for payload in ["broken", "\"\"", "{\"role\":\"system\"}"] {
        let mut body = json!({"input":[{"type":"compaction","encrypted_content":format!("{}{payload}",super::PREFIX)}]});
        assert!(
            ResponsesCompatibility::prepare(&mut body, OpaqueContextPolicy::PlaintextOnly).is_err()
        );
    }
}
