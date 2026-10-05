//! Key effort policy must precede protocol defaults on every Codex transport.

use axum::http::{HeaderMap, Method};
use bytes::Bytes;
use llm_access_codex::request::{
    prepare_gateway_request_from_bytes_with_policy, prepare_responses_websocket_request,
    CodexRequestPolicy,
};
use llm_access_core::store::{KeyReasoningEffort, KeyReasoningMode};
use serde_json::{json, Value};

#[test]
fn key_reasoning_modes_match_across_http_protocols_and_websocket() {
    for mode in [
        KeyReasoningMode::Default,
        KeyReasoningMode::Passthrough,
        KeyReasoningMode::Force,
        KeyReasoningMode::Cap,
    ] {
        for explicit in [false, true] {
            let expected = match (mode, explicit) {
                (KeyReasoningMode::Force, _)
                | (KeyReasoningMode::Default | KeyReasoningMode::Cap, false) => "medium",
                (_, true) => "low",
                (KeyReasoningMode::Passthrough, false) => "high",
            };
            for path in ["/v1/responses", "/v1/chat/completions", "/v1/messages", "websocket"] {
                let mut body = json!({"model":"gpt-5.6-sol"});
                if matches!(path, "/v1/responses" | "websocket") {
                    body["input"] = json!([{"role":"user","content":"hello"}]);
                    if explicit {
                        body["reasoning"] = json!({"effort":"low"});
                    }
                } else {
                    body["messages"] = json!([{"role":"user","content":"hello"}]);
                    if explicit {
                        if path == "/v1/messages" {
                            body["thinking"] = json!({"type":"adaptive"});
                            body["output_config"] = json!({"effort":"low"});
                        } else {
                            body["reasoning_effort"] = json!("low");
                        }
                    }
                }
                let policy = CodexRequestPolicy {
                    reasoning_effort: Some(KeyReasoningEffort::Medium),
                    reasoning_mode: mode,
                    ..CodexRequestPolicy::new("0.153.4")
                };
                let wire: Value = if path == "websocket" {
                    body["type"] = json!("response.create");
                    prepare_responses_websocket_request(&mut body, policy)
                        .expect("websocket policy");
                    body
                } else {
                    let prepared = prepare_gateway_request_from_bytes_with_policy(
                        path,
                        "",
                        Method::POST,
                        &HeaderMap::new(),
                        Bytes::from(body.to_string()),
                        1024 * 1024,
                        policy,
                    )
                    .expect("HTTP policy");
                    serde_json::from_slice(&prepared.request_body).expect("wire JSON")
                };
                assert_eq!(
                    wire["reasoning"]["effort"], expected,
                    "path={path}, mode={mode:?}, explicit={explicit}"
                );
            }
        }
    }
}


#[test]
fn default_policy_preserves_disabled_thinking_and_budget_through_messages_adapter() {
    use llm_access_codex::anthropic_messages::adapt_anthropic_messages_request;
    for (thinking, expected) in [
        (json!({"type":"disabled"}), "none"),
        (json!({"type":"enabled","budget_tokens":8192}), "xhigh"),
    ] {
        for mode in
            [KeyReasoningMode::Default, KeyReasoningMode::Passthrough, KeyReasoningMode::Force]
        {
            let mut body = json!({"model":"gpt-5.6-sol", "max_tokens":16384,
                "messages":[{"role":"user","content":"hello"}],"thinking":thinking});
            mode.apply(KeyReasoningEffort::Medium, &mut body, true);
            let (wire, _) = adapt_anthropic_messages_request(body.as_object().expect("object"))
                .expect("adapter");
            assert_eq!(
                wire["reasoning"]["effort"],
                if mode == KeyReasoningMode::Force { "medium" } else { expected }
            );
        }
    }
}
