//! Key policy must agree across every Responses transport and preserve tool
//! data.
use axum::http::{HeaderMap, Method};
use bytes::Bytes;
use llm_access_codex::request::{
    prepare_gateway_request_from_bytes_with_policy, prepare_responses_websocket_request_for_role,
    strip_encrypted_history, CodexGuardianRole, CodexRequestPolicy,
};
use serde_json::{json, Value};

fn history() -> Value {
    json!({"model":"gpt-5.5","stream":true,"input":[
        {"type":"reasoning","id":"rs_valid","encrypted_content":"undecryptable","summary":[{"type":"summary_text","text":"Readable reasoning"}]},
        {"type":"reasoning","id":"rs_empty","encrypted_content":"opaque","summary":[]},
        {"type":"compaction","id":"cmp_valid","encrypted_content":"opaque"},
        {"type":"context_compaction","encrypted_content":"opaque"},
        {"type":"function_call","id":"fc_valid","call_id":"call_pair","name":"lookup","arguments":"{\"encrypted_content\":\"application-data\"}"},
        {"type":"function_call_output","id":"fco_valid","call_id":"call_pair","output":"application encrypted_content"},
        {"type":"function_call","call_id":"call_mixed","name":"lookup","arguments":"{}"},
        {"type":"function_call_output","call_id":"call_mixed","output":[{"type":"input_text","text":"Readable result"},{"type":"encrypted_content","encrypted_content":"opaque-result"},{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aTuoAAAAASUVORK5CYII="}]},
        {"type":"custom_tool_call","call_id":"call_opaque","name":"lookup","input":"application encrypted_content"},
        {"type":"custom_tool_call_output","call_id":"call_opaque","output":[{"type":"encrypted_content","encrypted_content":"opaque-only-result"}]},
        {"type":"agent_message","id":"amsg_mixed","author":"/root","recipient":"/root/worker","content":[{"type":"input_text","text":"Readable agent message"},{"type":"encrypted_content","encrypted_content":"opaque-agent-message"}]},
        {"type":"agent_message","id":"amsg_opaque","author":"/root","recipient":"/root/worker","content":[{"type":"encrypted_content","encrypted_content":"opaque-only-agent-message"}]},
        {"type":"message","role":"user","content":"hello encrypted_content"}
    ]})
}
fn assert_clean(body: &Value) {
    let items = body["input"].as_array().expect("input");
    assert!(items
        .iter()
        .all(|item| item.get("encrypted_content").is_none()));
    assert!(!items
        .iter()
        .any(|item| matches!(item["type"].as_str(), Some("compaction" | "context_compaction"))));
    assert!(items
        .iter()
        .any(|item| item["content"][0]["text"] == "Readable reasoning"));
    let call = items
        .iter()
        .find(|item| item["type"] == "function_call")
        .expect("call");
    let output = items
        .iter()
        .find(|item| item["type"] == "function_call_output")
        .expect("output");
    assert_eq!(call["call_id"], output["call_id"]);
    assert_eq!(call["arguments"], "{\"encrypted_content\":\"application-data\"}");
    assert_eq!(output["output"], "application encrypted_content");
    let mixed = items
        .iter()
        .find(|item| item["call_id"] == "call_mixed" && item["type"] == "function_call_output")
        .expect("mixed output");
    assert_eq!(
        mixed["output"],
        json!([
            {"type":"input_text","text":"Readable result"},
            {"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aTuoAAAAASUVORK5CYII="}
        ])
    );
    let opaque = items
        .iter()
        .find(|item| item["call_id"] == "call_opaque" && item["type"] == "custom_tool_call_output")
        .expect("paired output remains");
    assert_eq!(opaque["output"], "");
    let agent = items
        .iter()
        .find(|item| item["id"] == "amsg_mixed")
        .expect("readable agent message");
    assert_eq!(agent["content"], json!([{"type":"input_text","text":"Readable agent message"}]));
    assert_eq!(agent["author"], "/root");
    assert_eq!(agent["recipient"], "/root/worker");
    assert!(!items.iter().any(|item| item["id"] == "amsg_opaque"));
}
#[test]
fn strips_encrypted_history_for_http_compact_and_guardian_only_when_enabled() {
    for model in ["gpt-5.5", "gpt-5.6-sol", "gpt-6-astra"] {
        for endpoint in ["/v1/responses", "/v1/responses/compact", "/v1/guardian"] {
            for enabled in [false, true] {
                let mut policy = CodexRequestPolicy::new("0.153.4");
                policy.strip_encrypted_content = enabled;
                let mut request = history();
                request["model"] = json!(model);
                if endpoint.ends_with("/compact") {
                    request.as_object_mut().expect("request").remove("stream");
                }
                let prepared = prepare_gateway_request_from_bytes_with_policy(
                    endpoint,
                    "",
                    Method::POST,
                    &HeaderMap::new(),
                    Bytes::from(request.to_string()),
                    1024 * 1024,
                    policy,
                )
                .expect("prepare");
                let body: Value = serde_json::from_slice(&prepared.request_body).expect("request");
                if enabled {
                    assert_clean(&body);
                } else {
                    for expected in
                        history()["input"]
                            .as_array()
                            .expect("input")
                            .iter()
                            .filter(|item| {
                                matches!(
                                    item["type"].as_str(),
                                    Some(
                                        "agent_message"
                                            | "function_call_output"
                                            | "custom_tool_call_output"
                                    )
                                )
                            })
                    {
                        assert!(body["input"].as_array().expect("input").contains(expected));
                    }
                    assert!(body["input"]
                        .as_array()
                        .expect("input")
                        .iter()
                        .any(|item| item["encrypted_content"] == "undecryptable"));
                }
                // Usage retains the actual caller body, independent of outbound policy.
                assert!(std::str::from_utf8(
                    prepared.client_request_body.as_ref().expect("client body")
                )
                .expect("utf8")
                .contains("undecryptable"));
            }
        }
    }
}
#[test]
fn strips_encrypted_history_for_websocket_and_is_idempotent() {
    for model in ["gpt-5.5", "gpt-5.6-sol", "gpt-6-astra"] {
        for role in [None, Some(CodexGuardianRole::Reviewer)] {
            let mut body = history();
            body["model"] = json!(model);
            body["type"] = json!("response.create");
            let mut policy = CodexRequestPolicy::new("0.153.4");
            policy.strip_encrypted_content = true;
            prepare_responses_websocket_request_for_role(&mut body, policy, role).expect("frame");
            assert_clean(&body);
            let original = body.clone();
            strip_encrypted_history(body.as_object_mut().expect("root"));
            assert_eq!(body, original);
        }
    }
}

#[test]
fn strips_only_protocol_blocks_and_keeps_application_fields() {
    let payload = json!({"type":"input_text","text":"{\"type\":\"encrypted_content\",\"encrypted_content\":\"application\"}","metadata":{"type":"encrypted_content","encrypted_content":"application"}});
    let mut body = json!({"input":[
        {"type":"function_call_output","call_id":"call_data","output":[payload.clone(),{"type":"encrypted_content","encrypted_content":"opaque"}]},
        {"type":"message","role":"user","content":[payload.clone(),{"type":"encrypted_content","encrypted_content":"opaque"}]},
        {"role":"user","content":[{"type":"encrypted_content","encrypted_content":"opaque"}]},
        {"type":"compaction_summary","encrypted_content":"opaque"},
        {"type":"future_item","content":[{"type":"encrypted_content","encrypted_content":"application"}]}
    ]});
    let future = body["input"][4].clone();
    strip_encrypted_history(body.as_object_mut().expect("root"));
    assert_eq!(body["input"].as_array().expect("input").len(), 3);
    assert_eq!(body["input"][0]["output"], json!([payload.clone()]));
    assert_eq!(body["input"][1]["content"], json!([payload]));
    assert_eq!(body["input"][2], future);
}
