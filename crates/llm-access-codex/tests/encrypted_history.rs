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
}
#[test]
fn strips_encrypted_history_for_http_compact_and_guardian_only_when_enabled() {
    for endpoint in ["/v1/responses", "/v1/responses/compact", "/v1/guardian"] {
        for enabled in [false, true] {
            let mut policy = CodexRequestPolicy::new("0.153.4");
            policy.strip_encrypted_content = enabled;
            let mut request = history();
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
#[test]
fn strips_encrypted_history_for_websocket_and_is_idempotent() {
    for role in [None, Some(CodexGuardianRole::Reviewer)] {
        let mut body = history();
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
