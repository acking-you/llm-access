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
            assert!(wire.get("instructions").is_none());
            assert!(wire["input"]
                .as_array()
                .expect("valid protocol regression fixture")
                .iter()
                .any(|item| item["content"][0]["text"] == "Account model policy"));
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
fn fallback_reasoning_replay_drops_corrupted_state_and_preserves_plaintext_and_tools() {
    let native = json!({"type":"reasoning","id":"rs_native","summary":[{"type":"summary_text","text":"native summary"}],"encrypted_content":"native-opaque-payload"});
    let mut native_with_output = native.clone();
    native_with_output["content"] = json!([{"type":"reasoning_text","text":"output-only text"}]);
    let call = json!({"type":"function_call","id":"fc_kept-fallback-1","call_id":"call_kept-fallback-1","name":"lookup","arguments":"{}"});
    let output = json!({"type":"function_call_output","id":"fco_kept-fallback-1","call_id":"call_kept-fallback-1","output":"result"});
    let message = json!({"type":"message","role":"assistant","id":"msg_kept-fallback-1","content":[{"type":"output_text","text":"visible answer"}]});
    let mut input: Vec<_> = (0..257)
        .map(|_| json!({"role":"user","content":"history"}))
        .collect();
    input.extend([
        json!({"id":"rs_resp_fallback_0","type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"fallback reasoning"}],"encrypted_content":"cursor-proxy"}),
        json!({"id":"rs_resp_979cf205468843c2842c81e8e986586a_1","type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"foreign reasoning"}],"encrypted_content":"provider-native-signature"}),
        json!({"id":"rs_resp_979cf205468843c2842c81e8e986586a_2","type":"reasoning","summary":[],"encrypted_content":"opaque-only-foreign-signature"}),
        json!({"id":"rs_0d1b4c32bc813fdf016aaf962bd25887d1b114425913b72988-fallback-1","type":"reasoning","summary":[{"type":"summary_text","text":"discard this corrupted item"}],"encrypted_content":"ciphertext-bound-to-original-id"}),
        json!({"id":"rs_short-fallback-1-fallback-2","type":"reasoning","summary":[],"encrypted_content":"nested-relay-ciphertext"}),
        json!({"id":"cmp_old-fallback-3","type":"compaction","encrypted_content":"original-checkpoint"}),
        json!({"id":"cmp_old-fallback-4","type":"context_compaction","encrypted_content":"original-context-checkpoint"}),
        native_with_output.clone(), call.clone(), output.clone(), message.clone(),
        json!({"role":"user","content":"continue"}),
    ]);
    let mut expected: Vec<_> = input[..257].to_vec();
    expected.extend([
        json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"fallback reasoning"}]}),
        json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"foreign reasoning"}]}),
        native_with_output, call, output, message, input.last().expect("last").clone()]);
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

#[test]
fn encrypted_replay_filter_requires_a_numeric_relay_suffix_and_preserves_unsigned_items() {
    let reported_id = "rs_0d1b4c32bc813fdf016aaf962bd25887d1b114425913b72988-fallback-1";
    assert_eq!(reported_id.len(), 64, "length validation alone cannot catch the corrupted ID");
    let kept = json!([
        {"type":"reasoning","id":"rs_original","summary":[],"encrypted_content":"native"},
        {"type":"reasoning","id":"rs_original-fallback-note","summary":[],"encrypted_content":"native"},
        {"type":"reasoning","id":"rs_original-fallback-1","summary":[{"type":"summary_text","text":"plaintext"}]},
        {"type":"compaction","id":"cmp_original","encrypted_content":"native-checkpoint"}
    ]);
    let mut body = json!({"input":kept});
    assert!(!super::native_responses::normalize_input_replay_items(
        body.as_object_mut().expect("root")
    ));
    assert_eq!(body["input"], kept);
}

#[test]
fn overlong_call_ids_keep_pairing_across_codex_surfaces_and_partial_histories() {
    let first = format!("call_{}a", "x".repeat(128));
    let second = format!("call_{}b", "x".repeat(128));
    assert_eq!(first.len(), 134);
    let mut input: Vec<_> = (0..313)
        .map(|_| json!({"role":"user","content":"history"}))
        .collect();
    input.extend([
        json!({"type":"function_call","call_id":first,"name":"lookup","arguments":format!("{{\"original_id\":\"{first}\"}}")}),
        json!({"type":"function_call_output","call_id":first,"output":"first result"}),
        json!({"type":"function_call","call_id":second,"name":"lookup","arguments":"{}"}),
        json!({"type":"function_call_output","call_id":second,"output":"second result"}),
        json!({"role":"user","content":"continue"}),
    ]);
    let mut mapped = None;
    for model in ["gpt-5.5", "gpt-5.6-sol", "gpt-6-astra"] {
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
            let original = prepared.request_body.clone();
            let aligned = align_responses_store_with_upstream(
                &prepared,
                "https://chatgpt.com/backend-api/codex",
            )
            .expect("align");
            assert_eq!(prepared.request_body, original, "preserve original for fallback");
            assert_eq!(
                aligned.request_body,
                align_responses_store_with_upstream(
                    &aligned,
                    "https://chatgpt.com/backend-api/codex"
                )
                .expect("repeat")
                .request_body
            );
            variants.push(serde_json::from_slice::<Value>(&aligned.request_body).expect("JSON"));
        }
        for role in [None, Some(CodexGuardianRole::Classifier)] {
            let mut ws = body.clone();
            ws["type"] = json!("response.create");
            prepare_responses_websocket_request_for_role(
                &mut ws,
                CodexRequestPolicy::new("0.153.4"),
                role,
            )
            .expect("WS history");
            variants.push(ws);
        }
        for wire in variants {
            let calls: Vec<_> = wire["input"]
                .as_array()
                .expect("input")
                .iter()
                .filter(|item| item.get("call_id").is_some())
                .collect();
            assert_eq!(calls.len(), 4);
            assert_eq!(calls[0]["call_id"], calls[1]["call_id"]);
            assert_eq!(calls[2]["call_id"], calls[3]["call_id"]);
            assert_ne!(
                calls[0]["call_id"], calls[2]["call_id"],
                "same prefix must not merge calls"
            );
            assert!(calls
                .iter()
                .all(|item| item["call_id"].as_str().expect("ID").len() <= 64));
            assert_eq!(calls[0]["arguments"], input[313]["arguments"]);
            assert_eq!(calls[1]["output"], "first result");
            if let Some(expected) = &mapped {
                assert_eq!(&calls[0]["call_id"], expected);
            } else {
                mapped = Some(calls[0]["call_id"].clone());
            }
        }
    }
    let mut continuation = json!({"type":"response.create","model":"gpt-6-astra","previous_response_id":"resp_previous","input":[{"type":"function_call_output","call_id":first,"output":"first result"}]});
    prepare_responses_websocket_request(&mut continuation, CodexRequestPolicy::new("0.153.4"))
        .expect("partial continuation");
    assert_eq!(continuation["input"][0]["call_id"], mapped.expect("normalized ID"));
    assert_eq!(continuation["previous_response_id"], "resp_previous");
}

#[test]
fn call_id_length_normalization_preserves_valid_ids_payloads_and_unknown_items() {
    use super::native_responses::normalize_input_replay_items;
    for item_type in [
        "function_call",
        "function_call_output",
        "custom_tool_call",
        "custom_tool_call_output",
        "local_shell_call",
        "tool_search_call",
        "tool_search_output",
    ] {
        for id in ["a".repeat(63), "b".repeat(64), "c".repeat(65), "界".repeat(64), "界".repeat(65)]
        {
            let overlong = id.chars().count() > 64;
            let mut body =
                json!({"input":[{"type":item_type,"call_id":id,"payload":{"call_id":id}}]});
            assert_eq!(normalize_input_replay_items(body.as_object_mut().expect("root")), overlong);
            assert_eq!(body["input"][0]["payload"]["call_id"], id);
            if overlong {
                assert!(body["input"][0]["call_id"].as_str().expect("ID").len() <= 64);
            } else {
                assert_eq!(body["input"][0]["call_id"], id);
            }
            assert!(!normalize_input_replay_items(body.as_object_mut().expect("root")));
        }
    }
    let mut unknown = json!({"input":[{"type":"future_extension","call_id":"x".repeat(134)}]});
    let before = unknown.clone();
    assert!(!normalize_input_replay_items(unknown.as_object_mut().expect("root")));
    assert_eq!(unknown, before);
}

#[test]
fn chat_and_messages_tool_history_normalizes_ids_after_adapter_repairs() {
    // The second occurrence acquires a suffix during conversation repair,
    // so even an initially valid 64-character ID can exceed the limit.
    for id in ["x".repeat(134), "y".repeat(64)] {
        let chat = json!({"model":"gpt-5.6-sol","messages":[
            {"role":"user","content":"lookup twice"},
            {"role":"assistant","tool_calls":[{"id":id,"type":"function","function":{"name":"lookup","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":id,"content":"first"},
            {"role":"assistant","tool_calls":[{"id":id,"type":"function","function":{"name":"lookup","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":id,"content":"second"}
        ]});
        let messages = json!({"model":"gpt-5.6-sol","max_tokens":128,"messages":[
            {"role":"user","content":"lookup twice"},
            {"role":"assistant","content":[{"type":"tool_use","id":id,"name":"lookup","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":"first"}]},
            {"role":"assistant","content":[{"type":"tool_use","id":id,"name":"lookup","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":"second"}]}
        ]});
        for (path, body) in [("/v1/chat/completions", chat), ("/v1/messages", messages)] {
            let prepared = prepare_gateway_request_from_bytes(
                path,
                "",
                Method::POST,
                &HeaderMap::new(),
                body.to_string().into(),
                1_000_000,
            )
            .expect("prepare adapter");
            let aligned = align_responses_store_with_upstream(
                &prepared,
                "https://chatgpt.com/backend-api/codex",
            )
            .expect("align adapter");
            let wire: Value = serde_json::from_slice(&aligned.request_body).expect("JSON");
            let calls: Vec<_> = wire["input"]
                .as_array()
                .expect("input")
                .iter()
                .filter(|item| item.get("call_id").is_some())
                .collect();
            assert_eq!(calls.len(), 4, "{path}");
            assert_eq!(calls[0]["call_id"], calls[1]["call_id"]);
            assert_eq!(calls[2]["call_id"], calls[3]["call_id"]);
            assert_ne!(calls[0]["call_id"], calls[2]["call_id"]);
            assert!(calls
                .iter()
                .all(|item| item["call_id"].as_str().expect("ID").len() <= 64));
        }
    }
}

#[test]
fn overlong_replay_item_ids_preserve_plaintext_and_call_pairing_on_every_surface() {
    let long_id = format!("fc_{}", "x".repeat(134));
    assert_eq!(long_id.len(), 137);
    let valid_id = format!("msg_{}", "v".repeat(60));
    let mut input: Vec<_> = (0..41)
        .map(|_| json!({"role":"user","content":"history"}))
        .collect();
    input.extend([
        json!({"type":"function_call","id":long_id,"call_id":"call_valid","name":"lookup","arguments":"{}"}),
        json!({"type":"function_call_output","id":format!("fco_{}", "y".repeat(61)),"call_id":"call_valid","output":"result"}),
        json!({"type":"message","role":"user","id":valid_id,"content":"continue"}),
    ]);
    for model in ["gpt-5.5", "gpt-5.6-sol", "gpt-6-astra"] {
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
            let original = prepared.request_body.clone();
            let aligned = align_responses_store_with_upstream(
                &prepared,
                "https://chatgpt.com/backend-api/codex",
            )
            .expect("align");
            assert_eq!(prepared.request_body, original);
            variants.push(serde_json::from_slice::<Value>(&aligned.request_body).expect("JSON"));
        }
        let mut ws = body.clone();
        ws["type"] = json!("response.create");
        prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
            .expect("WS");
        variants.push(ws);
        for mut wire in variants {
            let items = wire["input"].as_array().expect("input");
            let calls: Vec<_> = items
                .iter()
                .filter(|i| i.get("call_id").is_some())
                .collect();
            assert_eq!(calls.len(), 2);
            assert!(calls.iter().all(|i| i.get("id").is_none()));
            assert_eq!(calls[0]["call_id"], calls[1]["call_id"]);
            assert_eq!(calls[1]["output"], "result");
            assert_eq!(items.last().expect("user")["id"], valid_id);
            assert!(!super::native_responses::normalize_input_replay_items(
                wire.as_object_mut().expect("root")
            ));
        }
    }
}

#[test]
fn invalid_encrypted_and_reference_ids_cannot_be_repaired_as_server_state() {
    let mut root = json!({"input":[
        {"type":"reasoning","id":format!("rs_{}", "r".repeat(62)),"encrypted_content":"opaque"},
        {"type":"compaction","id":format!("cmp_{}", "c".repeat(61)),"encrypted_content":"opaque"},
        {"type":"item_reference","id":format!("msg_{}", "m".repeat(61))},
        {"type":"message","id":format!("msg_{}", "界".repeat(60)),"role":"user","content":"keep"}
    ]});
    assert!(super::native_responses::normalize_input_replay_items(
        root.as_object_mut().expect("root")
    ));
    assert_eq!(root["input"].as_array().expect("input").len(), 1);
    assert_eq!(root["input"][0]["content"], "keep");
    assert_eq!(root["input"][0]["id"].as_str().expect("ID").chars().count(), 64);
}

#[test]
fn replay_item_id_limit_applies_to_every_position_and_item_variant() {
    for position in [0, 21, 41, 56, 313] {
        for (kind, prefix) in [
            ("message", "msg"),
            ("agent_message", "amsg"),
            ("function_call", "fc"),
            ("function_call_output", "fco"),
            ("custom_tool_call", "ctc"),
            ("custom_tool_call_output", "ctco"),
            ("local_shell_call", "lsh"),
            ("tool_search_call", "tsc"),
            ("tool_search_output", "tso"),
            ("web_search_call", "ws"),
            ("image_generation_call", "ig"),
            ("reasoning", "rs"),
        ] {
            for length in [63, 64, 65, 137] {
                let id = format!("{prefix}_{}", "x".repeat(length - prefix.len() - 1));
                let mut items = vec![json!({"role":"user","content":"history"}); position];
                items.push(json!({"type":kind,"id":id,"call_id":"call_kept","output":"result","summary":[]}));
                let mut root = json!({"input":items});
                let changed = super::native_responses::normalize_input_replay_items(
                    root.as_object_mut().expect("root"),
                );
                assert_eq!(changed, length > 64, "{kind} at {position}: {length}");
                let item = &root["input"][position];
                assert_eq!(item.get("id").is_some(), length <= 64);
                assert_eq!(item["call_id"], "call_kept");
                assert_eq!(item["output"], "result");
            }
        }
    }
}

#[test]
fn grok_replay_and_portable_compaction_are_normalized_before_native_validation() {
    use llm_access_support::provider_replay::{self, Source};
    let native = json!({"type":"reasoning","id":"rs_grok","encrypted_content":"cipher","summary":[{"type":"summary_text","text":"earlier plan"}]});
    let signature = provider_replay::encode(Source::Grok, &native).expect("valid replay fixture");
    let mut item = native;
    item["encrypted_content"] = json!(signature);
    let body = json!({"model":"gpt-5.5","input":[item,
        {"type":"compaction","id":"cmp_summary","encrypted_content":"llm_access_compaction_v1:\"pending task\""},
        {"type":"function_call","id":"fc_tool","call_id":"call_tool","name":"view","arguments":"{}"},
        {"type":"function_call_output","call_id":"call_tool","output":"ok"}
    ]});
    for websocket in [false, true] {
        let wire = if websocket {
            let mut ws = body.clone();
            ws["type"] = json!("response.create");
            prepare_responses_websocket_request(&mut ws, CodexRequestPolicy::new("0.153.4"))
                .expect("valid replay fixture");
            ws
        } else {
            let prepared = prepare_gateway_request_from_bytes(
                "/v1/responses",
                "",
                Method::POST,
                &HeaderMap::new(),
                body.to_string().into(),
                1_000_000,
            )
            .expect("valid replay fixture");
            // The fallback owner still needs the original Grok envelope.
            assert!(String::from_utf8_lossy(
                prepared
                    .client_request_body
                    .as_deref()
                    .expect("valid replay fixture")
            )
            .contains("grok_reasoning_v1:"));
            serde_json::from_slice(&prepared.request_body).expect("valid replay fixture")
        };
        let serialized = wire.to_string();
        assert!(!serialized.contains("grok_reasoning_v1:"));
        assert!(!serialized.contains("cipher"));
        assert!(serialized.contains("earlier plan"));
        assert!(serialized.contains("pending task"));
        let input = wire["input"].as_array().expect("valid replay fixture");
        assert!(input
            .iter()
            .any(|item| item["type"] == "function_call_output" && item["call_id"] == "call_tool"));
    }
}
