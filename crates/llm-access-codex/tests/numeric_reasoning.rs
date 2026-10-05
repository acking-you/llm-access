//! Numeric custom effort must survive both native transports and key policy.
use axum::http::{HeaderMap, Method};
use bytes::Bytes;
use llm_access_codex::request::{
    prepare_gateway_request_from_bytes_with_policy, prepare_responses_websocket_request,
    CodexRequestPolicy,
};
use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode};
use serde_json::{json, Value};

#[test]
fn custom_budgets_keep_their_wire_type_and_force_policy_still_wins() {
    for mode in [
        KeyReasoningMode::Default,
        KeyReasoningMode::Passthrough,
        KeyReasoningMode::Force,
        KeyReasoningMode::Cap,
    ] {
        for effort in [json!(0), json!(16384), json!(u64::MAX), json!(-1), json!(1.5), json!(true)]
        {
            for path in ["/v1/responses", "/v1/chat/completions", "websocket"] {
                let mut body = json!({"model":"gpt-6.1-sol", "input":[{"role":"user","content":"hi"}], "reasoning":{"effort":effort,"summary":"none"}});
                if path == "/v1/chat/completions" {
                    body.as_object_mut().expect("object").remove("input");
                    body["messages"] = json!([{"role":"user","content":"hi"}]);
                }
                let policy = CodexRequestPolicy {
                    reasoning_effort: Some(KeyReasoningEffort::Medium),
                    reasoning_mode: mode,
                    ..CodexRequestPolicy::new("0.159.1")
                };
                let wire = if path == "websocket" {
                    body["type"] = json!("response.create");
                    prepare_responses_websocket_request(&mut body, policy).map(|_| body)
                } else {
                    prepare_gateway_request_from_bytes_with_policy(
                        path,
                        "",
                        Method::POST,
                        &HeaderMap::new(),
                        Bytes::from(body.to_string()),
                        1024 * 1024,
                        policy,
                    )
                    .map(|prepared| {
                        serde_json::from_slice::<Value>(&prepared.request_body).expect("wire JSON")
                    })
                };
                if mode == KeyReasoningMode::Force {
                    assert_eq!(wire.expect("forced effort")["reasoning"]["effort"], "medium");
                } else if effort.as_u64().is_some() {
                    let expected = if mode == KeyReasoningMode::Cap {
                        json!(effort.as_u64().expect("valid test fixture").min(8192))
                    } else {
                        effort.clone()
                    };
                    assert_eq!(wire.expect("numeric effort")["reasoning"]["effort"], expected);
                } else {
                    assert!(wire.is_err(), "path={path}, effort={effort}");
                }
            }
        }
    }
}

#[test]
fn durable_effort_updates_preserve_budgets_and_obey_force_policy() {
    for mode in [
        KeyReasoningMode::Default,
        KeyReasoningMode::Passthrough,
        KeyReasoningMode::Force,
        KeyReasoningMode::Cap,
    ] {
        let mut body = json!({"type":"response.create","model":"gpt-6.1-sol","input":[{"type":"configuration_update","reasoning":{"effort":16000}},{"role":"user","content":"hello"}]});
        prepare_responses_websocket_request(&mut body, CodexRequestPolicy {
            reasoning_mode: mode,
            reasoning_effort: Some(KeyReasoningEffort::Medium),
            ..CodexRequestPolicy::new("0.159.1")
        })
        .expect("durable effort");
        let update = body["input"]
            .as_array()
            .expect("input")
            .iter()
            .find(|item| item["type"] == "configuration_update")
            .expect("configuration");
        assert_eq!(update["reasoning"]["effort"], match mode {
            KeyReasoningMode::Force => json!("medium"),
            KeyReasoningMode::Cap => json!(8192),
            _ => json!(16000),
        });
    }
}

#[test]
fn file_uploads_use_the_chatgpt_files_api_and_preserve_custom_provider_bases() {
    use llm_access_codex::request::compute_codex_upstream_url;
    for path in ["/v1/files", "/v1/files/file-owned/uploaded", "/v1/files?source=codex"] {
        assert_eq!(
            compute_codex_upstream_url("https://chatgpt.com/backend-api/codex", path),
            format!("https://chatgpt.com/backend-api{}", path.trim_start_matches("/v1"))
        );
        assert_eq!(
            compute_codex_upstream_url("https://provider.example/v1", path),
            format!("https://provider.example{path}")
        );
    }
    assert_eq!(
        compute_codex_upstream_url("https://chatgpt.com/backend-api/codex", "/v1/images/edits"),
        "https://chatgpt.com/backend-api/codex/images/edits"
    );
}

#[test]
fn file_ownership_covers_message_and_tool_media_without_reading_arguments() {
    let body = json!({"input":[
        {"role":"user","content":[{"type":"input_image","file_id":"image"},{"type":"input_file","file_id":"document"}]},
        {"type":"function_call_output","output":[{"type":"input_image","file_id":"tool-image"}]},
        {"type":"function_call","arguments":{"type":"input_image","file_id":"argument"}},
        {"type":"function_call_output","output":"{\"file_id\":\"string\"}"}
    ],"metadata":{"file_id":"metadata"}});
    assert_eq!(llm_access_codex::files::input_file_ids(&body), ["image", "document", "tool-image"]);
    assert_eq!(
        llm_access_codex::files::input_file_ids_from_bytes(
            &serde_json::to_vec(&body).expect("JSON")
        )
        .expect("references"),
        ["image", "document", "tool-image"]
    );
    assert_eq!(
        llm_access_codex::files::input_file_ids_from_bytes(
            br#"{"input":[{"content":[{"type":"input_image","file_\u0069d":"escaped"}]}]}"#
        )
        .expect("escaped JSON"),
        ["escaped"]
    );
}
