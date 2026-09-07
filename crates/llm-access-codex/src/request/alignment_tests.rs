use bytes::Bytes;
use http::{HeaderMap, Method};
use serde_json::{json, Value};

use super::*;

#[test]
fn lite_websocket_continuations_do_not_reintroduce_prefix_items() {
    for endpoint in ["/v1/responses", "/v1/guardian-classifier"] {
        for input in [
            json!([]),
            json!([{"type":"function_call_output", "call_id":"call-keep", "output":"done"}]),
        ] {
            let mut frame = json!({"type":"response.create", "model":"gpt-6-astra", "previous_response_id":"resp-kept", "input":input});
            assert!(prepare_responses_websocket_request_for_endpoint(
                &mut frame,
                CodexRequestPolicy::new("0.153.4"),
                endpoint,
            )
            .expect("valid Lite continuation"));
            assert_eq!(frame["input"], input);
            assert_eq!(frame["previous_response_id"], "resp-kept");
            assert!(frame.get("tools").is_none());
            assert!(frame.get("instructions").is_none());
        }
    }
}

#[test]
fn replay_item_ids_follow_codex_rules_on_http_compact_and_websocket() {
    let ids = ["msg_valid", "cmp_checkpoint", "custom_future", "legacy", "", "_suffix", "prefix_"];
    let input: Vec<Value> = ids
        .iter()
        .map(|id| {
            json!({
                "type":"message", "id":id, "role":"user", "content":"hello",
            })
        })
        .collect();
    let body = json!({"model":"gpt-5.5", "input":input});
    let mut variants = Vec::new();
    for path in ["/v1/responses", "/v1/responses/compact", "/v1/guardian-classifier"] {
        let prepared = prepare_gateway_request_from_bytes(
            path,
            "",
            Method::POST,
            &HeaderMap::new(),
            body.to_string().into(),
            1_000_000,
        )
        .expect("prepare native request");
        let prepared =
            align_responses_store_with_upstream(&prepared, "https://chatgpt.com/backend-api/codex")
                .expect("align replay IDs");
        variants.push(
            serde_json::from_slice::<Value>(&prepared.request_body).expect("prepared body JSON"),
        );
    }
    let mut ws = body;
    ws["type"] = json!("response.create");
    ws["previous_response_id"] = json!("resp-kept");
    prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
        .expect("prepare WebSocket replay");
    assert_eq!(ws["previous_response_id"], "resp-kept");
    variants.push(ws);
    for wire in variants {
        for (index, id) in ids.iter().enumerate() {
            if index < 3 {
                assert_eq!(wire["input"][index]["id"], *id);
            } else {
                assert!(wire["input"][index].get("id").is_none(), "{id}");
            }
        }
    }
}

#[test]
fn guardian_http_and_websocket_preserve_review_contract() {
    for endpoint in ["/v1/guardian", "/v1/guardian-classifier"] {
        for lite in [false, true] {
            for prefix in [false, true] {
                let mut input = vec![json!({"role":"user", "content":"classify this action"})];
                if prefix {
                    input.insert(
                        0,
                        json!({"type":"additional_tools", "role":"developer", "tools":[]}),
                    );
                    input.insert(1, json!({"type":"message", "role":"developer", "content":[{"type":"input_text", "text":"Guardian review policy"}]}));
                }
                let body = json!({"model":"gpt-6-astra", "input":input,
                    "instructions": if prefix { "" } else { "Guardian review policy" },
                    "tool_choice":"none", "service_tier":"priority",
                    "client_metadata":{"parent_response_id":"resp-parent"}});
                let mut policy = CodexRequestPolicy::new("0.153.4");
                policy.responses_lite_enabled = lite;
                let prepared = prepare_gateway_request_from_bytes_with_policy(
                    endpoint,
                    "?trace=1",
                    Method::POST,
                    &HeaderMap::new(),
                    Bytes::from(body.to_string()),
                    1_000_000,
                    policy,
                )
                .expect("Guardian HTTP request");
                assert_eq!(prepared.upstream_path, format!("{endpoint}?trace=1"));
                assert_eq!(prepared.use_responses_lite, lite);
                assert_eq!(prepared.billable_multiplier, 1);
                let http: Value =
                    serde_json::from_slice(&prepared.request_body).expect("valid protocol fixture");
                let mut ws = body;
                ws["type"] = json!("response.create");
                assert_eq!(
                    prepare_responses_websocket_request_for_endpoint(&mut ws, policy, endpoint)
                        .expect("valid protocol fixture"),
                    lite
                );
                for wire in [&http, &ws] {
                    assert!(wire.to_string().contains("Guardian review policy"));
                    assert_eq!(wire["tool_choice"], "none");
                    assert!(wire.get("service_tier").is_none());
                    assert_eq!(wire["client_metadata"]["parent_response_id"], "resp-parent");
                }
            }
        }
    }
}

#[test]
fn durable_disabled_effort_is_supported_on_both_transports() {
    for effort in ["disabled", "persistent"] {
        let control = json!({"type":"configuration_update", "reasoning":{"effort":"disabled"}});
        let body = json!({"model":"gpt-6-astra", "reasoning":{"effort":effort}, "input":[control.clone(), {"role":"user", "content":"hello"}]});
        let prepared = prepare_gateway_request_from_bytes(
            "/v1/responses",
            "",
            Method::POST,
            &HeaderMap::new(),
            Bytes::from(body.to_string()),
            1_000_000,
        )
        .expect("valid protocol fixture");
        let http: Value =
            serde_json::from_slice(&prepared.request_body).expect("valid protocol fixture");
        let mut ws = body;
        ws["type"] = json!("response.create");
        prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
            .expect("valid protocol fixture");
        for wire in [&http, &ws] {
            assert_eq!(wire["reasoning"]["effort"], "disabled");
            assert!(wire["input"]
                .as_array()
                .expect("valid protocol fixture")
                .contains(&control));
        }
    }
}

#[test]
fn reserve_keeps_client_model_and_instructions_without_inventing_a_profile() {
    for lite in [false, true] {
        let mut input = vec![json!({"role":"user", "content":"hello"})];
        if lite {
            input.insert(0, json!({"type":"additional_tools", "role":"developer", "tools":[]}));
        }
        let body = json!({"model":"gpt-reserve", "input":input, "instructions":"Account model policy", "reasoning":{"effort":"low"}});
        let prepared = prepare_gateway_request_from_bytes(
            "/v1/responses",
            "",
            Method::POST,
            &HeaderMap::new(),
            Bytes::from(body.to_string()),
            1_000_000,
        )
        .expect("valid protocol fixture");
        assert_eq!(prepared.model.as_deref(), Some("gpt-reserve"));
        assert_eq!(prepared.use_responses_lite, lite);
        let http: Value =
            serde_json::from_slice(&prepared.request_body).expect("valid protocol fixture");
        let mut ws = body;
        ws["type"] = json!("response.create");
        assert_eq!(
            prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
                .expect("valid protocol fixture"),
            lite
        );
        for wire in [&http, &ws] {
            assert_eq!(wire["model"], "gpt-reserve");
            assert_eq!(wire["instructions"], "Account model policy");
            assert_eq!(wire["reasoning"]["effort"], "low");
        }
    }
}

#[test]
fn request_metadata_overrides_handshake_but_never_uses_response_ids_as_parents() {
    let mut headers = HeaderMap::new();
    headers.insert("session-id", "old-session".parse().expect("valid protocol fixture"));
    headers.insert("thread-id", "old-thread".parse().expect("valid protocol fixture"));
    headers
        .insert("x-codex-parent-thread-id", "old-parent".parse().expect("valid protocol fixture"));
    let body = json!({"client_metadata":{
        "parent_response_id":"resp-not-a-thread", "x-codex-turn-metadata":
        json!({"session_id":"root", "thread_id":"child", "parent_thread_id":"parent"}).to_string()
    }});
    let identity =
        resolve_codex_request_identity(&headers, Some(&body)).expect("valid protocol fixture");
    assert_eq!(identity.session.expect("valid protocol fixture").id, "root");
    assert_eq!(identity.thread_id.as_deref(), Some("child"));
    assert_eq!(identity.parent_thread_id.as_deref(), Some("parent"));
    assert_eq!(headers["thread-id"], "old-thread");
    headers.insert(
        "x-codex-turn-metadata",
        "{\"parent_thread_id\":\"old-parent\"}"
            .parse()
            .expect("header"),
    );
    let direct = json!({"client_metadata":{"x-codex-parent-thread-id":"new-parent"}});
    assert_eq!(
        resolve_codex_request_identity(&headers, Some(&direct))
            .expect("body overrides handshake")
            .parent_thread_id
            .as_deref(),
        Some("new-parent")
    );
    let response_only = json!({"client_metadata":{"parent_response_id":"resp-not-a-thread"}});
    assert!(resolve_codex_request_identity(&HeaderMap::new(), Some(&response_only))
        .expect("valid protocol fixture")
        .parent_thread_id
        .is_none());
    let conflicting = json!({"client_metadata":{"x-codex-parent-thread-id":"other", "x-codex-turn-metadata":"{\"parent_thread_id\":\"parent\"}"}});
    assert!(resolve_codex_request_identity(&HeaderMap::new(), Some(&conflicting)).is_err());
}
