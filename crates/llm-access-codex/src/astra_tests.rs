use axum::{
    body::Bytes,
    http::{HeaderMap, Method},
};
use eventsource_stream::Event;
use serde_json::{json, Value};

use crate::{models, request, response};

#[test]
fn astra_catalog_requires_0153_and_exposes_pinned_lite_capabilities() {
    let old = models::default_public_model_catalog_value_for_client_version("0.152.0")
        .expect("valid Astra protocol fixture");
    assert!(!old["models"]
        .as_array()
        .expect("valid Astra protocol fixture")
        .iter()
        .any(|model| model["slug"] == "gpt-6-astra"));
    let profile = models::codex_model_transport_profile("gpt-6-astra")
        .expect("valid Astra protocol fixture")
        .expect("valid Astra protocol fixture");
    assert!(profile.use_responses_lite);
    assert_eq!(profile.tool_mode.as_deref(), Some("code_mode_only"));
    assert_eq!(profile.context_window, Some(272_000));
    assert_eq!(profile.max_context_window, Some(872_000));
    assert_eq!(profile.multi_agent_reasoning_effort.as_deref(), Some("xhigh"));
    let current = models::default_public_model_catalog_value_for_client_version("0.153.4")
        .expect("valid protocol fixture");
    let astra = current["models"]
        .as_array()
        .expect("valid protocol fixture")
        .iter()
        .find(|model| model["slug"] == "gpt-6-astra")
        .expect("valid protocol fixture");
    assert_eq!(astra["supports_experimental_context"], false);
    let public: Value = serde_json::from_slice(
        &models::default_openai_models_response_json(1).expect("valid Astra protocol fixture"),
    )
    .expect("valid Astra protocol fixture");
    assert!(public["data"]
        .as_array()
        .expect("valid Astra protocol fixture")
        .iter()
        .any(|model| model["id"] == "gpt-6-astra"));
}

#[test]
fn astra_adapters_use_lite_and_upstream_ultra_effort() {
    for (path, body) in [
        (
            "/v1/chat/completions",
            json!({"model":"gpt-6-astra", "messages":[{"role":"user","content":"Hello"}], "reasoning_effort":"ultra"}),
        ),
        (
            "/v1/messages",
            json!({"model":"gpt-6-astra", "messages":[{"role":"user","content":"Hello"}], "max_tokens":100, "output_config":{"effort":"max"}}),
        ),
    ] {
        let prepared = request::prepare_gateway_request_from_bytes(
            path,
            "",
            Method::POST,
            &HeaderMap::new(),
            Bytes::from(body.to_string()),
            1_000_000,
        )
        .expect("valid Astra protocol fixture");
        let upstream: Value =
            serde_json::from_slice(&prepared.request_body).expect("valid Astra protocol fixture");
        assert!(prepared.use_responses_lite);
        assert!(upstream["input"]
            .as_array()
            .expect("valid protocol regression fixture")
            .iter()
            .all(|item| item["type"] != "additional_tools"));
        assert_eq!(upstream["reasoning"]["context"], "all_turns");
        if path == "/v1/chat/completions" {
            assert_eq!(upstream["reasoning"]["effort"], "xhigh");
        }
    }
}

#[test]
fn native_responses_preserve_durable_configuration_and_guardian_credits_metadata() {
    let control = json!({"type":"configuration_update", "reasoning":{"effort":"max"}});
    let body = json!({"model":"gpt-6-astra", "input":[control.clone(), {"role":"user","content":"Hello"}], "client_metadata":{"guardian_credits_requested":"true"}});
    let prepared = request::prepare_gateway_request_from_bytes(
        "/v1/responses",
        "",
        Method::POST,
        &HeaderMap::new(),
        Bytes::from(body.to_string()),
        1_000_000,
    )
    .expect("valid Astra protocol fixture");
    let upstream: Value =
        serde_json::from_slice(&prepared.request_body).expect("valid Astra protocol fixture");
    assert!(upstream["input"]
        .as_array()
        .expect("valid Astra protocol fixture")
        .contains(&control));
    assert_eq!(upstream["client_metadata"]["guardian_credits_requested"], "true");
}

#[test]
fn astra_websocket_applies_same_profile_and_preserves_configuration_history() {
    let control = json!({"type":"configuration_update", "reasoning":{"effort":"max"}});
    let mut frame = json!({"type":"response.create", "model":"gpt-6-astra", "reasoning":{"effort":"ultra"}, "input":[control.clone(), {"role":"user", "content":"Hello"}]});
    assert!(request::prepare_responses_websocket_request(
        &mut frame,
        request::CodexRequestPolicy::new("0.153.0")
    )
    .expect("valid Astra protocol fixture"));
    assert_eq!(frame["reasoning"]["effort"], "xhigh");
    assert_eq!(frame["reasoning"]["context"], "all_turns");
    assert_eq!(
        frame["client_metadata"]["ws_request_header_x_openai_internal_codex_responses_lite"],
        "true"
    );
    assert!(frame["input"]
        .as_array()
        .expect("valid Astra protocol fixture")
        .contains(&control));
}

#[test]
fn responses_json_and_sse_preserve_cache_write_usage_and_actual_tier() {
    let value = json!({"id":"resp-astra", "service_tier":"priority", "usage":{"input_tokens":250_000, "input_tokens_details":{"cached_tokens":50_000,"cache_write_tokens":100_000},"output_tokens":10_000,"total_tokens":260_000}});
    let usage = response::extract_usage_from_bytes(
        &serde_json::to_vec(&value).expect("valid Astra protocol fixture"),
    )
    .expect("valid Astra protocol fixture");
    assert_eq!(usage.input_uncached_tokens, 200_000);
    assert_eq!(usage.cache_write_input_tokens, 100_000);
    assert_eq!(usage.service_tier.as_deref(), Some("priority"));
    let event = Event {
        event: "response.completed".into(),
        data: json!({"type":"response.completed","response":value}).to_string(),
        id: String::new(),
        retry: None,
    };
    let mut collector = response::SseUsageCollector::default();
    collector.observe_event(&event);
    assert!(collector.completed_cleanly());
    let usage = collector.usage.expect("valid Astra protocol fixture");
    assert_eq!(usage.cache_write_input_tokens, 100_000);
    assert_eq!(usage.service_tier.as_deref(), Some("priority"));
    let encoded = response::encode_sse_event(&event);
    assert!(std::str::from_utf8(&encoded)
        .expect("valid Astra protocol fixture")
        .contains("\"cache_write_tokens\":100000"));
    let mut adjusted = value.clone();
    assert_eq!(response::subtract_openai_usage_in_value(&mut adjusted, 200_000), 200_000);
    assert_eq!(adjusted["usage"]["input_tokens_details"]["cached_tokens"], 50_000);
    assert_eq!(adjusted["usage"]["input_tokens_details"]["cache_write_tokens"], 0);
    assert_eq!(usage.input_uncached_tokens, 200_000);
}
