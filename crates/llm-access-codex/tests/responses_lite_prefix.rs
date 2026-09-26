//! Request-boundary regressions for relay-inserted instructions before Lite
//! tools.

use axum::http::{HeaderMap, Method, StatusCode};
use bytes::Bytes;
use llm_access_codex::{
    error::CodexGatewayResult,
    request::{
        prepare_gateway_request_from_bytes_with_policy,
        prepare_responses_websocket_request_for_role, CodexGuardianRole, CodexRequestPolicy,
    },
};
use serde_json::{json, Value};

fn policy(enabled: bool) -> CodexRequestPolicy<'static> {
    CodexRequestPolicy {
        strip_encrypted_content: false,
        reasoning_effort: None,
        reasoning_mode: Default::default(),
        client_version: "0.153.4",
        responses_lite_enabled: enabled,
    }
}

fn request(with_base: bool) -> Value {
    let mut input = vec![
        json!({"role": "system", "content": "reserved instructions\n"}),
        json!({"type": "message", "role": "developer", "content": "tenant policy"}),
        json!({
            "id": "at_inventory", "type": "additional_tools", "role": "developer",
            "tools": [{"type": "function", "name": "lookup",
                "parameters": {"type": "object", "properties": {}}}]
        }),
    ];
    if with_base {
        input.push(json!({"type": "message", "role": "developer",
            "content": [{"type": "input_text", "text": "reserved instructions"}]}));
    }
    input.push(json!({"role": "user", "content": "hello"}));
    json!({"model": "gpt-5.6-sol", "input": input, "stream": true})
}

fn http(body: &Value, endpoint: &str, enabled: bool) -> CodexGatewayResult<(bool, Value)> {
    let prepared = prepare_gateway_request_from_bytes_with_policy(
        endpoint,
        "",
        Method::POST,
        &HeaderMap::new(),
        Bytes::from(body.to_string()),
        1024 * 1024,
        policy(enabled),
    )?;
    Ok((
        prepared.use_responses_lite,
        serde_json::from_slice(&prepared.request_body).expect("prepared request JSON"),
    ))
}

#[test]
fn displaced_prefix_keeps_all_leading_instructions_and_original_tool_inventory() {
    for with_base in [false, true] {
        let body = request(with_base);
        let (lite, wire) = http(&body, "/v1/responses", true).expect("displaced Lite prefix");
        assert!(lite);
        assert_eq!(wire["input"][0]["type"], "additional_tools");
        assert_eq!(wire["input"][0]["id"], "at_inventory");
        assert_eq!(wire["input"][0]["tools"][0]["name"], "lookup");
        assert!(wire["input"][1]["content"][0]["text"]
            .as_str()
            .expect("model base instructions")
            .starts_with("You are Codex"));
        assert_eq!(wire["input"][2]["role"], "developer");
        assert_eq!(wire["input"][2]["content"], body["input"][0]["content"]);
        assert_eq!(wire["input"][3], body["input"][1]);
        assert_eq!(wire["input"][4], json!({"role": "user", "content": "hello"}));
        assert_eq!(wire["input"].as_array().expect("input array").len(), 5);
        assert_eq!(wire["parallel_tool_calls"], false);
        assert_eq!(wire["reasoning"]["context"], "all_turns");
        assert_eq!(
            http(&wire, "/v1/responses", true)
                .expect("idempotent normalization")
                .1,
            wire
        );
    }
}

#[test]
fn standard_conversion_removes_only_the_reserved_lite_prefix() {
    for (model, enabled) in [("gpt-5.6-sol", false), ("gpt-5.4", true)] {
        for with_base in [false, true] {
            let mut body = request(with_base);
            body["model"] = json!(model);
            let (lite, wire) = http(&body, "/v1/responses", enabled).expect("standard conversion");
            assert!(!lite);
            assert_eq!(wire["tools"][0]["name"], "lookup");
            assert_eq!(wire["input"].as_array().expect("input array").len(), 3);
            assert_eq!(wire["input"][0]["role"], "developer");
            assert_eq!(wire["input"][0]["content"], body["input"][0]["content"]);
            assert_eq!(wire["input"][1], body["input"][1]);
            assert_eq!(wire["input"][2]["role"], "user");
        }
    }
}

#[test]
fn guardian_and_reserve_keep_caller_instructions_when_reordering() {
    for (model, endpoint) in [
        ("gpt-5.6-sol", "/v1/guardian"),
        ("gpt-5.6-sol", "/v1/guardian-classifier"),
        ("gpt-reserve", "/v1/responses"),
    ] {
        let mut body = request(true);
        body["model"] = json!(model);
        let (_, wire) = http(&body, endpoint, true).expect("preserved client instructions");
        let input = wire["input"].as_array().expect("input array");
        assert_eq!(input[0]["type"], "additional_tools");
        assert_eq!(input[1], body["input"][3]);
        assert_eq!(input[2]["content"], body["input"][0]["content"]);
        assert_eq!(input[3], body["input"][1]);

        body["instructions"] = json!("current review instructions");
        let (_, wire) = http(&body, endpoint, true).expect("preserved top-level instructions");
        if model == "gpt-reserve" {
            assert_eq!(wire["instructions"], body["instructions"]);
        } else {
            assert_eq!(wire["input"][1]["content"][0]["text"], body["instructions"]);
            assert_eq!(wire["input"][2], body["input"][3]);
            assert_eq!(wire["input"][3]["content"], body["input"][0]["content"]);
            assert_eq!(wire["input"][4], body["input"][1]);
        }
    }
}

#[test]
fn websocket_uses_the_same_prefix_order_as_http() {
    for (endpoint, role) in [
        ("/v1/responses", None),
        ("/v1/guardian", Some(CodexGuardianRole::Reviewer)),
        ("/v1/guardian-classifier", Some(CodexGuardianRole::Classifier)),
    ] {
        for enabled in [false, true] {
            let body = request(true);
            let (expected_lite, expected) = http(&body, endpoint, enabled).expect("HTTP request");
            let mut frame = body;
            // WebSocket validates native roles before HTTP's system-role aliasing.
            frame["input"][0]["role"] = json!("developer");
            frame["type"] = json!("response.create");
            let lite =
                prepare_responses_websocket_request_for_role(&mut frame, policy(enabled), role)
                    .expect("WebSocket request");
            assert_eq!(lite, expected_lite);
            assert_eq!(frame["input"], expected["input"]);
            let normalized = frame.clone();
            prepare_responses_websocket_request_for_role(&mut frame, policy(enabled), role)
                .expect("idempotent WebSocket normalization");
            assert_eq!(frame, normalized);
        }
    }
}

#[test]
fn duplicate_or_mid_conversation_tools_remain_invalid() {
    for enabled in [false, true] {
        for preceding in [
            json!({"role": "user", "content": "hello"}),
            json!({"role": "assistant", "content": "hello"}),
            json!({"type": "function_call_output", "call_id": "call_1", "output": "ok"}),
            json!({"type": "additional_tools", "role": "developer", "tools": []}),
        ] {
            let mut body = request(true);
            body["input"][0] = preceding;
            let error = http(&body, "/v1/responses", enabled)
                .expect_err("ambiguous or mid-conversation tools must fail");
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert!(error.message.contains("exactly one additional_tools"));
        }
        for invalid_tools in [
            json!({"type": "additional_tools", "role": "user", "tools": []}),
            json!({"type": "additional_tools", "role": "developer", "tools": {}}),
        ] {
            let mut body = request(true);
            body["input"][2] = invalid_tools;
            assert_eq!(
                http(&body, "/v1/responses", enabled)
                    .expect_err("invalid tool inventory must fail")
                    .status,
                StatusCode::BAD_REQUEST
            );
        }
    }
}
