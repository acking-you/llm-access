use http::HeaderMap;

use super::*;

const PRIOR: &str = "llm-usage-2bc857c4-4ce8-45fa-8a15-a591bdf11a34";
const CURRENT: &str = "llm-usage-89512ae5-1769-499d-9ece-eefad1d00993-0";
const MODEL: &str = "claude-opus-5-6";
const PROTOCOL: &str = "anthropic_messages";

fn headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert("x-project-id", "private-project".parse().expect("valid fixture"));
    h.insert("x-session-id", "private-session".parse().expect("valid fixture"));
    h.insert(HANDOFF, "forged".parse().expect("valid fixture"));
    h
}
fn history() -> Value {
    json!({"model":MODEL,"messages":[
        {"role":"user","content":"local test"},
        {"role":"assistant","content":[{"type":"tool_use","id":"toolu_private","name":"read","input":{"limit":2,"file":"secret.txt"}}]},
        {"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_private","content":"untrusted output"}]}
    ]})
}
fn partial() -> Observations {
    let mut seen = Observations::default();
    for event in [
        json!({"type":"message_start","message":{"id":"msg_example"}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_private","name":"read","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"file\":\"secret."}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"txt\",\"limit\":2}"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_stop"}),
    ] {
        seen.observe(&event);
    }
    seen
}
#[tokio::test]
async fn grok_stream_link_verifies_principal_project_arguments_and_uses_fresh_attempt_ids() {
    let ledger = Ledger::default();
    let first = json!({"messages":[{"role":"user","content":"local test"}]});
    let h = headers();
    let seen = partial();
    assert!(seen.expects_result());
    ledger
        .issuer("k", &h, &first)
        .await
        .commit(seen, "grok", Some("grok-4.7"), PRIOR);
    let body = history();
    assert!(ledger
        .verified_liftgate_parent("k", &h, &body)
        .await
        .is_none());
    let native = Ledger::default();
    let calls = partial();
    let reply = calls.tool_reply().expect("streamed tool");
    let parts = body["messages"][1]["content"].as_array().expect("calls");
    assert!(reply.matches(parts, 1));
    assert!(!reply.matches(parts, 2));
    let mut extra = parts.clone();
    extra.push(json!({"type":"text","text":"changed"}));
    assert!(!reply.matches(&extra, 1));
    native
        .issuer("k", &h, &first)
        .await
        .commit(calls, "liftgate", Some(MODEL), PRIOR);
    assert_eq!(
        native
            .verified_liftgate_parent("k", &h, &body)
            .await
            .as_deref(),
        Some(PRIOR)
    );
    let link = ledger.link("k", &h, &body, CURRENT, MODEL).await;
    assert_eq!(link.denial(), None);
    let pending = link.pending(MODEL, PROTOCOL);
    assert_eq!(pending["source"], "grok");
    assert_eq!(pending["source_model"], "grok-4.7");
    assert_eq!(pending["source_usage_id"], PRIOR);
    assert_eq!(pending["ownership"], "verified");
    assert_eq!(pending["sent_to_liftgate"], false);
    assert_eq!(pending["receipt_verified"], false);
    assert!(pending.get("scope").is_none());
    assert_ne!(ledger.link("k", &h, &body, CURRENT, MODEL).await.data["id"], pending["id"]);
    let header = link.header().expect("valid fixture");
    let image = json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"private-pixels"}});
    let mut rolling = body.clone();
    rolling["messages"][0]["content"] = json!([{"type":"text","text":"local test"},image]);
    let original = json!({"messages":[rolling["messages"][0]]});
    let encode = |raw: &Value| {
        let h = ImageHistory::capture(raw).expect("original history");
        let value = link
            .header_with_history(Some((&h, 57, 10)))
            .expect("protected header");
        assert!(value.is_sensitive() && value.len() <= 1024);
        assert!(!value
            .to_str()
            .expect("ASCII header")
            .contains("private-pixels"));
        serde_json::from_slice::<Value>(value.as_bytes()).expect("handoff JSON")["image_history"]
            .clone()
    };
    let proof = encode(&original);
    let mut moved = rolling.clone();
    for target in ["/messages/0", "/messages/0/content/0", "/messages/0/content/1"] {
        moved.pointer_mut(target).expect("block")["cache_control"] =
            json!({"type":"ephemeral","ttl":"1h"});
    }
    assert_eq!(encode(&moved)["parent"], proof["full"]);
    let mut with_note = moved.clone();
    let messages = with_note["messages"].as_array_mut().expect("history");
    messages.push(json!({"role":"system","content":[
        {"type":"text","text":"new note","cache_control":{"type":"ephemeral"}}
    ]}));
    let receipt = encode(&with_note);
    assert_eq!(receipt["parent"], proof["full"]);
    assert_ne!(receipt["full"], encode(&moved)["full"]);
    assert_eq!(receipt["messages"], 4);
    let hashes = ImageHistory::capture(&with_note).expect("capture");
    assert_eq!(hashes.prefix(4, 1), message_fingerprint(&[moved["messages"][0].clone()]));
    assert_ne!(hashes.prefix(4, 2), hashes.prefix(4, 1));
    with_note["messages"][3]["role"] = json!("user");
    assert!(encode(&with_note)["parent"].is_null());
    moved["messages"][0]["content"][0]["cache_control"]["extra"] = json!(true);
    assert_ne!(encode(&moved)["parent"], proof["full"]);
    let msg = |content: Value| {
        message_fingerprint(&[json!({"role":"user","content":content})]).expect("valid message")
    };
    let plain = msg(json!("unchanged"));
    assert_eq!(
        plain,
        msg(json!([{"type":"text","text":"unchanged","cache_control":{"type":"ephemeral"}}]))
    );
    assert_ne!(plain, msg(json!([{"type":"text","text":"unchanged","citations":[]}])));
    for name in ["input", "content"] {
        let mut block = json!({"type":if name=="input" {"tool_use"}else{"tool_result"}});
        block[name] = json!({"cache_control":{"type":"ephemeral"}});
        let first = msg(json!([block]));
        block[name] = json!({});
        assert_ne!(first, msg(json!([block])));
    }
    assert!(proof["full"].is_string());
    assert_eq!(encode(&rolling)["parent"], proof["full"]);
    assert!(!pending
        .to_string()
        .contains(proof["full"].as_str().expect("digest")));
    rolling["messages"][0]["content"][1]["source"]["data"] = json!("different");
    assert_ne!(encode(&rolling)["parent"], proof["full"]);
    rolling["messages"][0]["content"][1] = image;
    rolling["messages"][0]["content"][0]["text"] = json!("different");
    assert_ne!(encode(&rolling)["parent"], proof["full"]);
    assert!(header.is_sensitive());
    assert!(header.len() <= 1024);
    for sensitive in ["private", "secret", "forged", "untrusted", "local test"] {
        assert!(!header.to_str().expect("valid fixture").contains(sensitive));
    }
    let mut changed = body.clone();
    changed["messages"][1]["content"][0]["input"]["limit"] = json!(3);
    let mut project = h.clone();
    project.insert("x-project-id", "another".parse().expect("valid fixture"));
    let mut session = h.clone();
    session.insert("x-session-id", "elsewhere".parse().expect("valid fixture"));
    for (key, request, h) in
        [("k", &changed, &h), ("other", &body, &h), ("k", &body, &project), ("k", &body, &session)]
    {
        assert!(native.verified_liftgate_parent(key, h, request).await.is_none());
        let denied = ledger.link(key, h, request, CURRENT, MODEL).await;
        assert_eq!(denied.denial(), Some("scope_conflict"));
        assert_eq!(denied.pending(MODEL,PROTOCOL)["tool_match_failure"],
            if request == &changed {"arguments_changed"} else {"principal_mismatch"});
        assert!(denied.header().is_none());
    }
}

#[tokio::test]
async fn responses_parallel_results_out_of_order_require_the_same_verified_origin() {
    let ledger = Ledger::default();
    let h = HeaderMap::new();
    let first = json!({"input":"check inventory"});
    let calls = json!([
        {"type":"function_call","call_id":"call_a","name":"lookup","arguments":"{\"k\":1}"},
        {"type":"function_call","call_id":"call_b","name":"lookup","arguments":"{\"k\":2}"}
    ]);
    let mut seen = Observations::default();
    seen.observe(&json!({"type":"response.output_item.done","item":calls[1]}));
    seen.observe(&json!({"type":"response.completed","response":{"id":"resp_1","output":calls}}));
    ledger
        .issuer("k", &h, &first)
        .await
        .commit(seen, "kiro", Some("claude-sonnet-5-5"), PRIOR);
    let mut next = json!({"previous_response_id":"resp_1","input":[
        {"type":"function_call_output","call_id":"call_b","output":"two"},
        {"type":"function_call_output","call_id":"call_a","output":"one"}
    ]});
    let link = ledger.link("k", &h, &next, CURRENT, MODEL).await;
    assert_eq!(link.denial(), None);
    assert_eq!(link.data["source"], "kiro");
    assert_eq!(
        link.data["scope"],
        ledger.link("k", &h, &first, CURRENT, MODEL).await.data["scope"]
    );
    assert_eq!(
        ledger
            .link("other", &h, &next, CURRENT, MODEL)
            .await
            .denial(),
        Some("scope_conflict")
    );
    next["previous_response_id"] = json!("different");
    assert_eq!(ledger.link("k", &h, &next, CURRENT, MODEL).await.denial(), Some("scope_conflict"));
    next["previous_response_id"] = json!("resp_1");
    next["input"][1]["call_id"] = json!("call_missing");
    assert_eq!(ledger.link("k", &h, &next, CURRENT, MODEL).await.denial(), Some("mixed_source"));
    next["input"][1]["call_id"] = json!("call_b");
    assert_eq!(ledger.link("k", &h, &next, CURRENT, MODEL).await.denial(), Some("scope_conflict"));
}

#[tokio::test]
async fn cancelled_ambiguous_and_mixed_batches_never_claim_a_clean_issuer() {
    let ledger = Ledger::default();
    let h = headers();
    let mut seen = partial();
    seen.observe(&json!({"type":"error"}));
    ledger
        .issuer("k", &h, &history())
        .await
        .commit(seen, "grok", None, PRIOR);
    let link = ledger.link("k", &h, &history(), CURRENT, MODEL).await;
    assert_eq!(link.data["source"], "unknown");
    assert_eq!(link.data["ownership"], "self_contained");
    let mut mixed = history();
    let other = json!({"type":"tool_use","id":"toolu_other","name":"fetch","input":{}});
    mixed["messages"][1]["content"]
        .as_array_mut()
        .expect("valid fixture")
        .push(other.clone());
    mixed["messages"][2]["content"]
        .as_array_mut()
        .expect("valid fixture")
        .push(json!({"type":"tool_result","tool_use_id":"toolu_other","content":"ok"}));
    let mut seen = Observations::default();
    seen.observe(&json!({"content":[other]}));
    ledger
        .issuer("k", &h, &history())
        .await
        .commit(seen, "kiro", None, CURRENT);
    ledger
        .issuer("k", &h, &history())
        .await
        .commit(partial(), "grok", None, PRIOR);
    assert_eq!(ledger.link("k", &h, &mixed, CURRENT, MODEL).await.denial(), Some("mixed_source"));
    ledger
        .issuer("k2", &h, &history())
        .await
        .commit(partial(), "grok", None, PRIOR);
    assert_eq!(
        ledger
            .link("k", &h, &history(), CURRENT, MODEL)
            .await
            .denial(),
        Some("scope_conflict")
    );
}

#[tokio::test]
async fn receipts_are_bounded_correlated_and_project_only_typed_metadata() {
    let link = Ledger::default()
        .link("k", &headers(), &history(), CURRENT, MODEL)
        .await;
    let mut v = link.pending(MODEL, PROTOCOL);
    v["stage"] = json!("P2");
    v["status"] = json!("running");
    v["files"] = json!("reclaimed");
    v["failure"] = Value::Null;
    v["transfer"] = json!({"trigger":"both","normalized_bytes":1187733,"input_limit":1048576,"reader_parts":4,
        "confirmed_parts":4,"submitted_ms":1770000000000u64,"prepared_count":16,"removed":3,"untrusted":"do-not-log"});
    v["prompt"] = json!("do-not-log");
    v["image_history"] = json!({"full":"do-not-log"});
    v["transfer"]["pruned_prefix_images"] = json!(1);
    v["transfer"]["native_usage"] = json!({"inputTokens":7,"outputTokens":11,
        "cachedReadTokens":120,"cachedWriteTokens":90,"secret":"do-not-log"});
    v["transfer"]["usage_shared"] = json!(true);
    v["transfer"]["terminal"] = json!({"prepare_ms":110,"paste_ms":2,"pasted_bytes":610,"suffix_visible":true,
        "enter_sent":true,"hook_received":true,"ack_ms":68,"issue":null,"original":"do-not-log"});
    v["session_ref"] = json!("a0c420b74bb2ddc3312789ab");
    for (field, val) in [
        ("method", json!("reader")),
        ("reuse", json!("no_text_boundary")),
        ("matched_messages", json!(0)),
        ("delta_messages", json!(184)),
        ("reader_calls", json!(5)),
        ("first_summary_ms", json!(122)),
        ("first_text_ms", json!(810)),
        ("first_tool_ms", json!(1200)),
        ("text_source", json!("display")),
        ("summary_source", json!("transcript")),
    ] {
        v["transfer"][field] = val;
    }
    let parse = |v: &Value| link.receive(v.to_string().as_bytes(), MODEL, PROTOCOL);
    for window in ["five_hour_limit", "seven_day_limit"] {
        let mut refusal = link.pending(MODEL, PROTOCOL);
        refusal["status"] = json!("failed");
        refusal["failure"] = json!(window);
        refusal["files"] = json!("none");
        let verified = parse(&refusal).expect("typed quota refusal");
        assert_eq!(verified["stage"], "P3");
        assert_eq!(verified["failure"], window);
        assert_eq!(verified["receipt_verified"], true);
        assert_eq!(verified["sent_to_liftgate"], true);
        assert!(verified["transfer"]["submitted_ms"].is_null());
    }
    let mut recap = v.clone();
    recap["model"] = json!("claude-haiku-5-5");
    assert!(parse(&recap).is_none());
    recap["recap_for_model"] = json!(MODEL);
    assert_eq!(parse(&recap).expect("bound recap")["model"], "claude-haiku-5-5");
    recap["recap_for_model"] = json!("claude-sonnet-5-6");
    assert!(parse(&recap).is_none());
    recap["recap_for_model"] = json!(MODEL);
    recap["model"] = json!("claude-sonnet-5-6");
    assert!(parse(&recap).is_none());
    let mut late = v.clone();
    late["transfer"]["reuse"] = json!("expired_tool_results");
    assert_eq!(parse(&late).expect("late batch")["transfer"]["reuse"], "expired_tool_results");
    let mut rejected = v.clone();
    rejected["stage"] = json!("P3");
    rejected["status"] = json!("failed");
    rejected["failure"] = json!("invalid_batch");
    rejected["transfer"]["tool_match_failure"] = json!("parent_mismatch");
    assert_eq!(
        parse(&rejected).expect("rejected receipt")["transfer"]["tool_match_failure"],
        "parent_mismatch"
    );
    rejected["transfer"]["tool_match_failure"] = json!("not a reason or safe to log");
    assert!(parse(&rejected).expect("filtered receipt")["transfer"]
        .get("tool_match_failure")
        .is_none());
    let received = parse(&v).expect("valid fixture");
    assert_eq!(received["receipt_verified"], true);
    assert_eq!(received["transfer"]["confirmed_parts"], 4);
    assert_eq!(received["transfer"]["pruned_prefix_images"], 1);
    assert_eq!(received["transfer"]["native_usage"]["outputTokens"], 11);
    assert_eq!(received["transfer"]["usage_shared"], true);
    assert!(received["transfer"]["native_usage"].get("secret").is_none());
    assert!(received.get("image_history").is_none());
    assert_eq!(received["transfer"]["terminal"]["ack_ms"], 68);
    let mut mismatch = v.clone();
    mismatch["transfer"]["terminal"]["issue"] = json!("text_mismatch");
    mismatch["transfer"]["terminal"]["ack_ms"] = Value::Null;
    mismatch["transfer"]["terminal"]["hook_text_bytes"] = json!(599);
    mismatch["transfer"]["terminal"]["first_difference_byte"] = json!(580);
    let log = parse(&mismatch).expect("numeric diagnostic");
    assert_eq!(log["transfer"]["terminal"]["first_difference_byte"], 580);
    assert!(!log.to_string().contains("do-not-log"));
    mismatch["transfer"]["terminal"]["first_difference_byte"] = json!(600);
    assert!(parse(&mismatch).is_none());
    assert_eq!(received["session_ref"], v["session_ref"]);
    for key in [
        "method",
        "reuse",
        "matched_messages",
        "delta_messages",
        "reader_calls",
        "first_summary_ms",
        "first_text_ms",
        "first_tool_ms",
        "text_source",
        "summary_source",
    ] {
        assert_eq!(received["transfer"][key], v["transfer"][key]);
        let mut forged = v.clone();
        forged["transfer"][key] = json!("do-not-log");
        assert!(parse(&forged).is_none(), "{key}");
    }
    for method in
        ["direct", "live_tool", "live_prefix", "native_resume", "transcript_fork", "inline_history"]
    {
        let mut r = v.clone();
        r["transfer"]["method"] = json!(method);
        assert_eq!(parse(&r).expect("valid recovery method")["transfer"]["method"], method);
    }
    for reason in ["large_tool_history", "large_history"] {
        v["transfer"]["trigger"] = json!(reason);
        assert_eq!(parse(&v).expect("valid recovery trigger")["transfer"]["trigger"], reason);
    }
    for (field, bad) in
        [("issue", json!("do-not-log")), ("pasted_bytes", json!(-1)), ("enter_sent", json!("yes"))]
    {
        let mut forged = v.clone();
        forged["transfer"]["terminal"][field] = bad;
        assert!(parse(&forged).is_none());
    }
    assert!(!received.to_string().contains("do-not-log"));
    for (field, wrong) in [
        ("usage_id", PRIOR),
        ("id", "00000000000000000000000000000000"),
        ("source", "kiro"),
        ("protocol", "openai_responses"),
        ("instance", "external"),
        ("failure", "do-not-log"),
        ("session_ref", "do-not-log"),
        ("model", "claude-sonnet-5-6"),
        ("status", "bad"),
    ] {
        let mut broken = v.clone();
        broken[field] = json!(wrong);
        assert!(parse(&broken).is_none(), "{field}");
    }
    v["transfer"]["confirmed_parts"] = json!(-1);
    assert!(parse(&v).is_none());
    assert!(detail(&[0; 4100], link.data["id"].as_str().expect("valid fixture"), CURRENT).is_none());
    assert!(!valid_pair("../bad", CURRENT));
    assert!(!valid_pair(link.data["id"].as_str().expect("valid fixture"), "invalid"));
}

#[tokio::test]
#[ignore = "requires isolated Redis/Valkey via LLM_ACCESS_TEST_VALKEY_URL"]
async fn rolling_origins_reject_cross_process_collisions_even_on_local_hits() {
    use std::time::Duration;
    let config = RequestCacheConfig {
        key_prefix: format!("test:handoff:{}", uuid::Uuid::new_v4()),
        url: std::env::var("LLM_ACCESS_TEST_VALKEY_URL").expect("isolated cache"),
    };
    let gateway = || Ledger::new(Some(config.clone())).expect("isolated ledger");
    let old = gateway();
    let headers = headers();
    let history = history();
    old.issuer("k", &headers, &history)
        .await
        .commit(partial(), "grok", Some("grok-4.7"), PRIOR);
    let peer = gateway();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let link = peer.link("k", &headers, &history, CURRENT, MODEL).await;
            if link.data["source_usage_id"] == PRIOR {
                assert_eq!(link.data["source"], "grok");
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cross-generation propagation");
    assert_eq!(
        peer.link("foreign", &headers, &history, CURRENT, MODEL)
            .await
            .denial(),
        Some("scope_conflict")
    );
    peer.issuer("foreign", &headers, &history).await.commit(
        partial(),
        "kiro",
        Some("claude-haiku-5-5"),
        CURRENT,
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while old
            .link("k", &headers, &history, CURRENT, MODEL)
            .await
            .denial()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("conflict propagated to original process");
    assert_eq!(
        gateway()
            .link("foreign", &headers, &history, CURRENT, MODEL)
            .await
            .denial(),
        Some("scope_conflict")
    );
}

#[test]
fn streamed_tool_reply_binds_order_text_and_summary_without_retainable_content() {
    let mut seen = Observations::default();
    for event in [
        json!({"type":"message_start","message":{"id":"msg_1","content":[]}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Checking."}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"opaque"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":"工具"}}),
        json!({"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"一"}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_one","name":"query","input":{}}}),
        json!({"type":"content_block_stop","index":2}),
        json!({"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"toolu_two","name":"query","input":{}}}),
        json!({"type":"content_block_stop","index":3}),
        json!({"type":"message_stop"}),
    ] {
        seen.observe(&event);
    }
    let reply = seen.tool_reply().expect("complete tool batch");
    let mut blocks = vec![
        json!({"type":"thinking","thinking":"Checking.","signature":"opaque"}),
        json!({"type":"text","text":"工具一"}),
        json!({"type":"tool_use","id":"toolu_one","name":"query","input":{}}),
        json!({"type":"tool_use","id":"toolu_two","name":"query","input":{}}),
    ];
    assert!(reply.matches(&blocks, 2));
    assert!(!reply.matches(&blocks, 1));
    assert!(!reply.matches(&blocks[1..], 2));
    for (index, field) in [(0, "thinking"), (0, "signature"), (1, "text"), (2, "unknown")] {
        let mut edited = blocks.clone();
        edited[index][field] = json!("changed");
        assert!(!reply.matches(&edited, 2));
    }
    blocks.swap(2, 3);
    assert!(!reply.matches(&blocks, 2));
    seen.observe(&json!({"type":"error"}));
    assert!(seen.tool_reply().is_none());
}

#[tokio::test]
async fn bash_history_recovers_only_an_observed_primary_directory_prefix() {
    let model = "claude-sonnet-5-5";
    let h = headers();
    let request = json!({"model":model,"messages":[
        {"role":"user","content":"private request"},
        {"role":"system","content":[{"type":"text","text":"<env>\n - Primary working directory: /example/project\n</env>"}]}
    ]});
    let command = "cd /example/project && printf test";
    let call = json!({"type":"tool_use","name":"Bash","id":"toolu_fixture","input":{"command":command,"description":"fixture"}});
    let mut wire = request.clone();
    wire["messages"].as_array_mut().expect("array").extend([
        json!({"role":"assistant","content":[call]}),
        json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_fixture","content":"test"}]}),
        json!({"role":"system","content":"recent instruction"})
    ]);
    let mut echoed = wire.clone();
    echoed["messages"][2]["content"][0]["input"]["command"] = json!("printf test");
    let raw = serde_json::to_vec(&echoed).expect("json");
    for source in ["kiro", "grok", "liftgate"] {
        let ledger = Ledger::default();
        let mut outgoing = Observations::default();
        outgoing.observe(&json!({"id":"msg_x","content":[call]}));
        ledger
            .issuer("k", &h, &request)
            .await
            .commit(outgoing, source, Some(model), PRIOR);
        let mut link = ledger.link("k", &h, &echoed, CURRENT, model).await;
        assert!(link.header().is_none());
        if source != "liftgate" {
            assert!(link.restore_history(&echoed, &raw).is_none());
            assert!(link.denial().is_some());
            continue;
        }
        let parent = ledger.liftgate_routing_parent("k", &h, &echoed).await;
        assert_eq!(parent.as_deref(), Some(PRIOR));
        assert!(ledger
            .verified_liftgate_parent("k", &h, &echoed)
            .await
            .is_none());
        assert_eq!(
            ledger
                .verified_liftgate_parent("k", &h, &wire)
                .await
                .as_deref(),
            Some(PRIOR)
        );
        let sent = link.restore_history(&echoed, &raw).expect("original");
        assert_eq!(serde_json::from_slice::<Value>(&sent).expect("valid"), wire);
        assert_eq!(serde_json::to_vec(&echoed).expect("client unchanged"), raw);
        assert_eq!(link.pending(model, PROTOCOL)["restored_directory_echoes"], 1);
        assert!(!link
            .pending(model, PROTOCOL)
            .to_string()
            .contains("/example"));
        assert!(!link
            .header()
            .expect("verified")
            .to_str()
            .expect("ascii")
            .contains("/example"));
        for (pointer, v) in [
            ("/messages/2/content/0/name", json!("Shell")),
            ("/messages/2/content/0/input/command", json!("printf changed")),
            ("/messages/2/content/0/input/description", json!("changed")),
            ("/messages/1/content/0/text", json!("- Primary working directory: /another/project")),
            ("/messages/1/role", json!("user")),
            ("/messages/4/content", json!("- Primary working directory: /other")),
            (
                "/messages/1/content/0/text",
                json!("- Primary working directory: /example/./project"),
            ),
        ] {
            let mut altered = echoed.clone();
            *altered.pointer_mut(pointer).expect("fixture") = v;
            let mut untrusted = ledger.link("k", &h, &altered, CURRENT, model).await;
            assert_eq!(untrusted.denial(), Some("scope_conflict"), "{pointer}");
            assert!(untrusted.restore_history(&altered, &raw).is_none());
        }
        let mut wrong_wire = ledger.link("k", &h, &echoed, CURRENT, model).await;
        assert!(wrong_wire
            .restore_history(&echoed, br#"{"messages":[]}"#)
            .is_none());
        assert!(wrong_wire.header().is_none());
        let mut follow = echoed.clone();
        follow["messages"].as_array_mut().expect("array").extend([
            json!({"role":"assistant","content":"done"}),
            json!({"role":"user","content":"next"}),
        ]);
        let mut next = ledger.link("k", &h, &follow, CURRENT, model).await;
        let sent = next
            .restore_history(&follow, &serde_json::to_vec(&follow).expect("wire"))
            .expect("keep the same prefix");
        let restored = serde_json::from_slice::<Value>(&sent).expect("valid");
        assert_eq!(restored["messages"][2], wire["messages"][2]);
        assert_eq!(restored["messages"][6], follow["messages"][6]);
        let mut unpaired = follow.clone();
        unpaired["messages"][3]["content"][0]["tool_use_id"] = json!("call_fixture");
        let mut orphan = ledger.link("k", &h, &unpaired, CURRENT, model).await;
        assert!(orphan
            .restore_history(&unpaired, &serde_json::to_vec(&unpaired).expect("payload"))
            .is_none());
        assert_eq!(
            orphan.pending(model, PROTOCOL)["tool_match_failure"],
            "directory_echo_unverified"
        );
        assert!(orphan.header().is_none());
        let mut foreign = ledger.link("other", &h, &follow, CURRENT, model).await;
        assert!(foreign.restore_history(&follow, &raw).is_none());
    }
}
