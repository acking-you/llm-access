//! Validate the effective key policy, before adapting it to the model's wire
//! contract.
use axum::http::{HeaderMap, Method};
use bytes::Bytes;
use llm_access_codex::request::{
    prepare_gateway_request_from_bytes_with_policy, prepare_responses_websocket_request_for_role,
    CodexGuardianRole, CodexRequestPolicy,
};
use llm_access_core::store::{KeyReasoningEffort, DEFAULT_CODEX_CLIENT_VERSION};
use serde_json::{json, Value};

#[test]
fn key_effort_precedes_client_validation_and_model_mapping_on_http() {
    for (model, effort, expected) in [
        ("gpt-5.6-sol", KeyReasoningEffort::Medium, "medium"),
        ("gpt-5.6-sol", KeyReasoningEffort::Max, "max"),
        ("gpt-5.5", KeyReasoningEffort::Max, "xhigh"),
    ] {
        for path in ["/v1/responses", "/v1/chat/completions", "/v1/messages", "/v1/guardian"] {
            for client_effort in [json!("none"), json!("future"), json!(42)] {
                let mut body = json!({"model":model,"stream":true});
                match path {
                    "/v1/chat/completions" | "/v1/messages" => {
                        body["messages"] = json!([{"role":"user","content":"hello"}]);
                        body["reasoning_effort"] = client_effort.clone();
                        body["output_config"] = json!({"effort":client_effort});
                    },
                    _ => {
                        body["input"] = json!([{"role":"user","content":"hello"}]);
                        body["reasoning"] = json!({"effort":client_effort,"summary":"auto"});
                    },
                }
                let original = Bytes::from(body.to_string());
                let mut policy = CodexRequestPolicy::new(DEFAULT_CODEX_CLIENT_VERSION);
                policy.reasoning_effort = Some(effort);
                let prepared = prepare_gateway_request_from_bytes_with_policy(
                    path,
                    "",
                    Method::POST,
                    &HeaderMap::new(),
                    original.clone(),
                    1024 * 1024,
                    policy,
                )
                .unwrap_or_else(|err| panic!("model={model} path={path}: {}", err.message));
                let upstream: Value = serde_json::from_slice(&prepared.request_body).expect("body");
                assert_eq!(upstream["reasoning"]["effort"], expected, "model={model} path={path}");
                assert_eq!(prepared.client_request_body, Some(original));
                assert!(upstream.get("reasoning_effort").is_none());
            }
        }
    }
}

#[test]
fn key_effort_precedes_client_validation_and_model_mapping_on_websocket() {
    for (model, effort, expected) in [
        ("gpt-5.6-sol", KeyReasoningEffort::Medium, "medium"),
        ("gpt-5.5", KeyReasoningEffort::Max, "xhigh"),
    ] {
        for role in [None, Some(CodexGuardianRole::Reviewer), Some(CodexGuardianRole::Classifier)] {
            let mut body = json!({"type":"response.create","model":model,"input":[{"role":"user","content":"hello"}],"reasoning":{"effort":"none","summary":"auto"}});
            let mut policy = CodexRequestPolicy::new(DEFAULT_CODEX_CLIENT_VERSION);
            policy.reasoning_effort = Some(effort);
            prepare_responses_websocket_request_for_role(&mut body, policy, role).expect("prepare");
            assert_eq!(body["reasoning"]["effort"], expected);
        }
    }
}

#[test]
fn unconfigured_effort_and_compaction_still_validate_the_client_value() {
    for (path, effort) in
        [("/v1/responses", None), ("/v1/responses/compact", Some(KeyReasoningEffort::Medium))]
    {
        let body = json!({"model":"gpt-5.6-sol","input":[{"role":"user","content":"hello"}],"reasoning":{"effort":"none"}});
        let mut policy = CodexRequestPolicy::new(DEFAULT_CODEX_CLIENT_VERSION);
        policy.reasoning_effort = effort;
        let error = prepare_gateway_request_from_bytes_with_policy(
            path,
            "",
            Method::POST,
            &HeaderMap::new(),
            Bytes::from(body.to_string()),
            1024 * 1024,
            policy,
        )
        .expect_err("unsupported client effort");
        assert!(error
            .message
            .contains("does not support reasoning effort `none`"));
    }
}
