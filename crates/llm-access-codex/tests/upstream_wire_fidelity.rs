//! Wire regressions against openai/codex 2351d9e (2026-10-09).
use bytes::Bytes;
use http::{HeaderMap, Method};
use llm_access_codex::{request::*, types::PreparedGatewayRequest};
use llm_access_core::store::CodexFastMode;
use serde_json::{json, Value};

fn prepare(body: &Value, headers: &HeaderMap) -> PreparedGatewayRequest {
    prepare_gateway_request_from_bytes_with_policy(
        "/v1/responses",
        "",
        Method::POST,
        headers,
        Bytes::from(body.to_string()),
        20_000_000,
        CodexRequestPolicy::new("0.162.0"),
    )
    .expect("valid upstream wire request")
}

#[test]
fn native_history_and_delta_preserve_incremental_visibility_and_ids() {
    let history = json!([
        {"type":"additional_tools","role":"developer","id":"at_initial","tools":[]},
        {"type":"message","role":"developer","id":"msg_base","content":[{"type":"input_text","text":"Native base"}]},
        {"role":"user","content":"hello"},
        {"type":"additional_tools","role":"developer","id":"at_delta","tools":[{"type":"function","name":"lookup","parameters":{"type":"object","properties":{}}}]},
        {"type":"message","role":"developer","id":"msg_update","content":[{"type":"input_text","text":"Permission update, not base instructions"}]},
        {"type":"function_call","call_id":"call_lookup","namespace":"catalog","name":"lookup","arguments":"{}"},
        {"type":"function_call_output","call_id":"call_lookup","output":"ok"},
        {"type":"custom_tool_call","call_id":"call_patch","namespace":"editing","name":"patch","input":"patch"},
        {"type":"custom_tool_call_output","call_id":"call_patch","output":"ok"},
        {"type":"reasoning","id":"rs_native","summary":[],"encrypted_content":"opaque","content":[{"type":"reasoning_text","text":"Visible reasoning"}]}
    ]);
    let body = json!({"model":"gpt-6.1-sol","input":history});
    let mut prepared = prepare(&body, &HeaderMap::new());
    prepared.affinity_thread_id = Some("mapped-thread".into());
    assert!(!align_responses_lite_prefix_ids(&mut prepared), "durable IDs remain client owned");
    let wire: Value =
        serde_json::from_slice(&prepared.request_body).expect("valid upstream wire fixture");
    assert_eq!(wire["input"], history);
    assert!(wire.get("instructions").is_none());
    let mut delta = json!({"type":"response.create","model":"gpt-6.1-sol","previous_response_id":"resp_previous","input":history.as_array().expect("valid upstream wire fixture")[3..5]});
    let before = delta["input"].clone();
    prepare_responses_websocket_request(&mut delta, CodexRequestPolicy::new("0.162.0"))
        .expect("valid upstream wire fixture");
    assert_eq!(delta["input"], before);
    assert_eq!(delta["previous_response_id"], "resp_previous");
    assert!(delta.get("instructions").is_none());
}

#[test]
fn configuration_history_respects_model_and_lite_capabilities() {
    for (model, lite, expected) in
        [("gpt-6.1-sol", true, true), ("gpt-5.5", true, false), ("gpt-6.1-sol", false, false)]
    {
        let body = json!({"model":model,"input":[{"type":"configuration_update","reasoning":{"effort":"low"}},{"role":"user","content":"hi"}]});
        let prepared = prepare_gateway_request_from_bytes_with_policy(
            "/v1/responses",
            "",
            Method::POST,
            &HeaderMap::new(),
            body.to_string().into(),
            1_000_000,
            CodexRequestPolicy {
                responses_lite_enabled: lite,
                ..CodexRequestPolicy::new("0.162.0")
            },
        )
        .expect("valid upstream wire fixture");
        let wire: Value =
            serde_json::from_slice(&prepared.request_body).expect("valid upstream wire fixture");
        assert_eq!(
            wire["input"]
                .as_array()
                .expect("valid upstream wire fixture")
                .iter()
                .any(|v| v["type"] == "configuration_update"),
            expected,
            "{model} lite={lite}"
        );
    }
}

#[test]
fn schema_examples_are_opaque_to_media_processing() {
    for model in ["gpt-5.5", "gpt-6.1-sol"] {
        let example = json!({"type":"input_image","image_url":"file:///example-only.png","detail":"original"});
        let body = json!({"model":model,"input":[{"role":"user","content":"hi"}],"tools":[{"type":"function","name":"paint","parameters":{"type":"object","properties":{"example":{"type":"object","default":example}}}}]});
        let prepared = prepare(&body, &HeaderMap::new());
        let wire: Value =
            serde_json::from_slice(&prepared.request_body).expect("valid upstream wire fixture");
        let tools =
            if prepared.use_responses_lite { &wire["input"][0]["tools"] } else { &wire["tools"] };
        assert_eq!(tools[0]["parameters"]["properties"]["example"]["default"], example);
    }
    let invalid = json!({"model":"gpt-5.5","input":[{"role":"user","content":[{"type":"input_image","image_url":"file:///real-media.png"}]}]});
    assert!(prepare_gateway_request_from_bytes_with_policy(
        "/v1/responses",
        "",
        Method::POST,
        &HeaderMap::new(),
        invalid.to_string().into(),
        1_000_000,
        CodexRequestPolicy::new("0.162.0")
    )
    .is_err());
}

#[test]
fn fork_routing_shares_parent_cache_without_collapsing_identity() {
    let ids = CodexIdentityCache::default();
    let parent = ids
        .scope()
        .account_node("account-a", "key-a", "parent")
        .expect("valid upstream wire fixture");
    let turn = json!({"session_id":"fork","thread_id":"fork","forked_from_thread_id":"parent"})
        .to_string();
    let mut headers = HeaderMap::new();
    headers.insert("session-id", "parent".parse().expect("valid upstream wire fixture"));
    headers.insert("thread-id", "fork".parse().expect("valid upstream wire fixture"));
    headers.insert("x-codex-turn-metadata", turn.parse().expect("valid upstream wire fixture"));
    let body = json!({"model":"gpt-5.5","prompt_cache_key":"parent","input":[{"role":"user","content":"hi"}]});
    let mut prepared = prepare(&body, &headers);
    assert_eq!(prepared.resolved_session_id.as_deref(), Some("fork"));
    let assignment = CodexAccountSessionIdentity::allocate(
        &mut ids.scope(),
        "account-a",
        "key-a",
        "fork",
        "fork",
        None,
    )
    .expect("valid upstream wire fixture");
    apply_account_session_identity(
        &mut prepared,
        &headers,
        &assignment,
        "account-a",
        "key-a",
        &mut ids.scope(),
    )
    .expect("valid upstream wire fixture");
    let wire: Value =
        serde_json::from_slice(&prepared.request_body).expect("valid upstream wire fixture");
    assert_eq!(wire["prompt_cache_key"], parent);
    assert_eq!(
        prepared
            .upstream_identity_headers
            .as_ref()
            .expect("valid upstream wire fixture")["session-id"],
        parent
    );
    assert_eq!(wire["client_metadata"]["session_id"], assignment.session_id);
    assert_ne!(parent, assignment.session_id);
    assert_ne!(
        parent,
        ids.scope()
            .account_node("account-b", "key-a", "parent")
            .expect("valid upstream wire fixture")
    );
    assert_ne!(
        parent,
        ids.scope()
            .account_node("account-a", "key-b", "parent")
            .expect("valid upstream wire fixture")
    );
}

#[test]
fn ultrafast_obeys_paid_tier_policy_and_retains_its_multiplier() {
    let original = prepare(
        &json!({"model":"gpt-6.1-sol","service_tier":"ultrafast","input":[{"role":"user","content":"hi"}]}),
        &HeaderMap::new(),
    );
    for mode in [CodexFastMode::Passthrough, CodexFastMode::ForceOn] {
        let (adjusted, outcome) = apply_codex_fast_policy_with_outcome(&original, mode)
            .expect("valid upstream wire fixture");
        assert_eq!(outcome.effective.as_deref(), Some("ultrafast"));
        assert_eq!(adjusted.billable_multiplier, 6);
    }
    let (adjusted, outcome) =
        apply_codex_fast_policy_with_outcome(&original, CodexFastMode::ForceOff)
            .expect("valid upstream wire fixture");
    assert!(outcome.stripped);
    assert_eq!(outcome.effective, None);
    assert_eq!(adjusted.billable_multiplier, 1);
}

#[test]
fn telemetry_size_does_not_masquerade_as_context_tokens() {
    let body = json!({"model":"gpt-5.5","input":[{"role":"user","content":"hi"}],"client_metadata":{"opaque": "x".repeat(2_000_000)}});
    let prepared = prepare(&body, &HeaderMap::new());
    assert!(prepared.request_body.len() > 2_000_000);
    // HTTP ingress bounds raw bytes before this buffered API; its decoder must
    // also enforce the limit after expanding compressed telemetry.
    let mut compressed_headers = HeaderMap::new();
    compressed_headers.insert("content-encoding", "zstd".parse().expect("valid encoding"));
    let compressed = zstd::stream::encode_all(body.to_string().as_bytes(), 1)
        .expect("encode compressed request");
    assert!(
        prepare_gateway_request_from_bytes_with_policy(
            "/v1/responses",
            "",
            Method::POST,
            &compressed_headers,
            compressed.into(),
            1_000_000,
            CodexRequestPolicy::new("0.162.0")
        )
        .is_err(),
        "wire byte limit still applies"
    );
}
