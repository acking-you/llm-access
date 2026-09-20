use bytes::Bytes;
use http::{HeaderMap, Method};
use serde_json::{json, Value};

use super::*;

#[test]
fn lite_websocket_continuations_do_not_reintroduce_prefix_items() {
    for role in [None, Some(CodexGuardianRole::Classifier)] {
        for input in [
            json!([]),
            json!([{"type":"function_call_output", "call_id":"call-keep", "output":"done"}]),
        ] {
            let mut frame = json!({"type":"response.create", "model":"gpt-6-astra", "previous_response_id":"resp-kept", "input":input});
            assert!(prepare_responses_websocket_request_for_role(
                &mut frame,
                CodexRequestPolicy::new("0.153.4"),
                role,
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
        .map(|id| match *id {
            "cmp_checkpoint" => json!({"type":"compaction", "id":id, "encrypted_content":"opaque"}),
            "custom_future" => json!({"type":"future_extension", "id":id}),
            _ => json!({"type":"message", "id":id, "role":"user", "content":"hello"}),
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
    for (endpoint, role) in [
        ("/v1/guardian", CodexGuardianRole::Reviewer),
        ("/v1/guardian-classifier", CodexGuardianRole::Classifier),
    ] {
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
                // Both roles share the `/responses` upstream route while the
                // client-facing path stays intact for usage attribution.
                assert_eq!(prepared.upstream_path, "/v1/responses?trace=1");
                assert_eq!(prepared.original_path, format!("{endpoint}?trace=1"));
                assert_eq!(prepared.guardian_role, Some(role));
                assert_eq!(prepared.use_responses_lite, lite);
                // Reviewer loses the requested tier and bills at 1x; classifier
                // keeps `priority` and therefore keeps the fast multiplier.
                assert_eq!(prepared.billable_multiplier, match role {
                    CodexGuardianRole::Reviewer => 1,
                    CodexGuardianRole::Classifier => 2,
                });
                let http: Value =
                    serde_json::from_slice(&prepared.request_body).expect("valid protocol fixture");
                let mut ws = body;
                ws["type"] = json!("response.create");
                assert_eq!(
                    prepare_responses_websocket_request_for_role(&mut ws, policy, Some(role))
                        .expect("valid protocol fixture"),
                    lite
                );
                for wire in [&http, &ws] {
                    assert!(wire.to_string().contains("Guardian review policy"));
                    assert_eq!(wire["tool_choice"], "none");
                    // Codex sends reviewer traffic without a service tier and
                    // leaves classifier traffic on the requested tier.
                    match role {
                        CodexGuardianRole::Reviewer => {
                            assert!(wire.get("service_tier").is_none())
                        },
                        CodexGuardianRole::Classifier => {
                            assert_eq!(wire["service_tier"], "priority")
                        },
                    }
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

#[test]
fn invalid_typed_replay_ids_are_omitted_without_losing_plaintext_or_tool_pairing() {
    let input = json!([
        {"type":"reasoning","id":"item_0f05dc7a54c0996f4537ddb9","summary":[{"type":"summary_text","text":"Add the two numbers."}],"content":null,"encrypted_content":null},
        {"type":"function_call","id":"item_call","call_id":"call_kept","name":"add","arguments":"{}"},
        {"type":"function_call_output","id":"item_output","call_id":"call_kept","output":"2"},
        {"type":"message","id":"item_message","role":"assistant","content":[{"type":"output_text","text":"2"}]},
        {"type":"reasoning","id":"rs_kept","summary":[],"encrypted_content":"valid-opaque-payload"},
        {"type":"compaction","id":"cmp_kept","encrypted_content":"valid-checkpoint"},
        {"type":"future_extension","id":"future_kept","payload":"unchanged"},
        {"type":"item_reference","id":"item_server_reference"},
        {"type":"reasoning","id":"item_encrypted","summary":[],"encrypted_content":"provider-specific-opaque-state"},
        {"type":"compaction","id":"item_checkpoint","encrypted_content":"provider-specific-checkpoint"},
        {"role":"user","content":"Continue."}
    ]);
    let mut expected = input.clone();
    for item in expected
        .as_array_mut()
        .expect("input array")
        .iter_mut()
        .take(4)
    {
        item.as_object_mut().expect("input item").remove("id");
    }
    expected
        .as_array_mut()
        .expect("input array")
        .retain(|item| !matches!(item["id"].as_str(), Some("item_encrypted" | "item_checkpoint")));
    for model in ["gpt-5.5", "gpt-6-astra"] {
        let body = json!({"model":model,"input":input});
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
            .expect("prepare history");
            let aligned = align_responses_store_with_upstream(
                &prepared,
                "https://chatgpt.com/backend-api/codex",
            )
            .expect("align typed item IDs");
            assert_eq!(
                aligned.request_body,
                align_responses_store_with_upstream(
                    &aligned,
                    "https://chatgpt.com/backend-api/codex"
                )
                .expect("repeat alignment")
                .request_body,
                "normalization is idempotent"
            );
            variants
                .push(serde_json::from_slice::<Value>(&aligned.request_body).expect("wire JSON"));
        }
        let mut ws = body;
        ws["type"] = json!("response.create");
        ws["previous_response_id"] = json!("resp_kept");
        prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
            .expect("prepare WebSocket history");
        assert_eq!(ws["previous_response_id"], "resp_kept");
        variants.push(ws);
        for wire in variants {
            let history: Vec<_> = wire["input"]
                .as_array()
                .expect("wire input")
                .iter()
                .filter(|item| item["type"] != "additional_tools" && item["role"] != "developer")
                .cloned()
                .collect();
            assert_eq!(Value::Array(history), expected, "{model}");
        }
    }
}

#[test]
fn fallback_reasoning_replay_cannot_send_content_or_cursor_sentinel_to_codex() {
    let native = json!({"type":"reasoning","id":"rs_native","summary":[{"type":"summary_text","text":"native summary"}],"encrypted_content":"native-opaque-payload"});
    let mut native_with_output = native.clone();
    native_with_output["content"] = json!([{"type":"reasoning_text","text":"output-only text"}]);
    let call = json!({"type":"function_call","id":"fc_kept","call_id":"call_kept","name":"lookup","arguments":"{}"});
    let output = json!({"type":"function_call_output","id":"fco_kept","call_id":"call_kept","output":"result"});
    let message = json!({"type":"message","role":"assistant","id":"msg_kept","content":[{"type":"output_text","text":"visible answer"}]});
    let mut input: Vec<_> = (0..257)
        .map(|_| json!({"role":"user","content":"history"}))
        .collect();
    input.extend([
        json!({"id":"rs_resp_fallback_0","type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"fallback reasoning"}],"encrypted_content":"cursor-proxy"}),
        native_with_output, call.clone(), output.clone(), message.clone(),
        json!({"role":"user","content":"continue"}),
    ]);
    let mut expected: Vec<_> = input[..257].to_vec();
    expected.extend([native, call, output, message, input.last().expect("last").clone()]);
    for model in ["gpt-5.5", "gpt-6-astra"] {
        let body = json!({"model":model,"input":input});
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
            .expect("prepare");
            let aligned = align_responses_store_with_upstream(
                &prepared,
                "https://chatgpt.com/backend-api/codex",
            )
            .expect("align");
            assert_eq!(
                aligned.request_body,
                align_responses_store_with_upstream(
                    &aligned,
                    "https://chatgpt.com/backend-api/codex"
                )
                .expect("repeat")
                .request_body
            );
            variants.push(serde_json::from_slice::<Value>(&aligned.request_body).expect("json"));
        }
        let mut ws = body;
        ws["type"] = json!("response.create");
        prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
            .expect("ws");
        variants.push(ws);
        for wire in variants {
            let history: Vec<_> = wire["input"]
                .as_array()
                .expect("input")
                .iter()
                .filter(|item| item["type"] != "additional_tools" && item["role"] != "developer")
                .cloned()
                .collect();
            assert_eq!(history, expected);
        }
    }
}
