//! Codex/OpenAI-compatible request normalization.
//! ## Module map
//!
//! `request.rs` is the facade for OpenAI/Codex-compatible request handling: it
//! keeps the shared consts, two generic value helpers, and the unit tests,
//! and delegates each concern to a focused submodule:
//!
//! ```text
//!  bytes -> [prepare] read/decode/normalize
//!     +-- [policy] spark/fast/billing   +-- [chat_completions] chat->responses
//!     +-- [native_responses] repair     +-- [tools] schema + name maps
//!     +-- [environment_context] account fallback
//!     +-- [normalization] url/model     +-- [last_message] preview
//!     +-- [headers] header/IP/origin    +-- [session] resolved session ids
//!     +-- [path] gateway path classify
//! ```

use serde_json::{Map, Value};

mod account_session_identity;
#[cfg(test)]
mod alignment_tests;
pub use account_session_identity::{
    apply_account_session_identity, restore_account_session_identity, CodexAccountSessionIdentity,
};
mod chat_completions;
pub use chat_completions::adapt_openai_chat_completions_request;
mod cpa_identity;
mod encrypted_history;
mod endpoint_contract;
mod environment_context;
mod fields;
mod headers;
mod identity;
mod identity_cache;
pub use identity_cache::{
    CodexIdentityCache, CodexIdentityCacheConfig, CodexIdentityCacheSnapshot, CodexIdentityScope,
};
mod installation_identity;
mod last_message;
pub use encrypted_history::strip_encrypted_history;
mod native_responses;
mod normalization;
mod path;
mod policy;
mod prepare;
mod raw_object;
mod session;
mod tools;
mod turn_metadata;

pub use cpa_identity::{apply_cpa_execution_request_identity, apply_cpa_request_identity};
pub use environment_context::{apply_account_default_environment, CodexEnvironmentContextOutcome};
pub use headers::{
    external_origin, extract_client_ip_from_headers, extract_header_value,
    resolve_request_url_from_headers, serialize_headers_json,
};
pub use identity::{resolve_codex_request_identity, CodexRequestIdentity};
pub use installation_identity::force_account_installation_id;
pub use last_message::extract_last_message_content;
pub use native_responses::validate_responses_websocket_request;
pub use normalization::{
    codex_upstream_base_url_from_env, codex_user_agent, compute_codex_upstream_url,
    normalize_codex_client_version, normalize_reasoning_effort, normalize_upstream_base_url,
    DEFAULT_CODEX_UPSTREAM_BASE_URL, DEFAULT_CODEX_WIRE_ORIGINATOR,
};
pub use path::{is_responses_inference_path, CodexGuardianRole, CODEX_GUARDIAN_HEADER};
pub use policy::{
    align_responses_store_with_upstream, apply_codex_fast_policy,
    apply_codex_fast_policy_with_outcome, apply_gpt53_codex_spark_mapping,
};
pub use prepare::{
    align_responses_lite_prefix_ids, is_codex_usage_pre_subtraction_candidate,
    prepare_codex_http_request_body, prepare_gateway_request_from_bytes,
    prepare_gateway_request_from_bytes_for_client_version,
    prepare_gateway_request_from_bytes_with_policy, prepare_responses_websocket_request,
    prepare_responses_websocket_request_for_role, CodexHttpRequestBody, CodexRequestPolicy,
};
pub use session::{
    resolve_codex_session, resolve_codex_thread_id, validate_codex_identity_headers,
};
pub use tools::{normalize_tool_parameters_schema, restore_openai_tool_name};
pub use turn_metadata::encode_codex_turn_metadata_header;

const DEFAULT_PUBLIC_GPT_MODEL_ID: &str = "gpt-5.5";
const NATIVE_RESPONSES_UPSTREAM_UNSUPPORTED_FIELDS: &[&str] = &[
    "max_output_tokens",
    "temperature",
    "top_p",
    "frequency_penalty",
    "presence_penalty",
    "user",
    "metadata",
    "prompt_cache_retention",
    "safety_identifier",
];
const NATIVE_RESPONSES_MESSAGE_ROLES: &[&str] = &["assistant", "developer", "user"];
/// Return a non-empty trimmed JSON string field.
pub fn extract_non_empty_string(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}
fn coerce_non_empty_scalar_to_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) => {
            let trimmed = text.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        },
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(boolean) => Some(boolean.to_string()),
        _ => None,
    }
}
/// Keep caller conversation lineage through protocol translation. Provider
/// preparation remains responsible for stripping unsupported upstream fields.
pub(crate) fn preserve_session_metadata(
    source: &Map<String, Value>,
    target: &mut Map<String, Value>,
) {
    let mut metadata = source
        .get("metadata")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for (source_name, target_name) in [
        ("session_id", "session_id"),
        ("conversation_id", "conversation_id"),
        ("thread_id", "session_id"),
        ("conversation", "conversation_id"),
        ("root_conversation_id", "root_conversation_id"),
        ("parent_session_id", "parent_session_id"),
    ] {
        if let Some(value) = source.get(source_name) {
            let value = value.get("id").unwrap_or(value);
            if value.is_string() || value.is_number() {
                metadata
                    .entry(target_name.to_string())
                    .or_insert_with(|| value.clone());
            }
        }
    }
    if !metadata.is_empty() {
        target.insert("metadata".into(), Value::Object(metadata));
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use axum::{
        body::{Body, Bytes},
        http::{header, HeaderValue, Method, StatusCode},
    };
    use serde_json::json;

    use super::{
        is_codex_usage_pre_subtraction_candidate,
        policy::{
            align_responses_store_with_upstream, apply_codex_fast_policy,
            apply_codex_fast_policy_with_outcome, apply_gpt53_codex_spark_mapping,
        },
        prepare::{
            align_responses_lite_prefix_ids, prepare_codex_http_request_body,
            prepare_gateway_request, prepare_gateway_request_from_bytes_for_client_version,
            prepare_gateway_request_from_bytes_with_policy, CodexRequestPolicy,
        },
    };
    use crate::{
        models::codex_model_transport_profile,
        types::{GatewayResponseAdapter, PreparedGatewayRequest},
    };

    fn model_instructions(model: &str) -> String {
        codex_model_transport_profile(model)
            .expect("model catalog should parse")
            .expect("model profile should exist")
            .base_instructions
            .clone()
    }

    fn prepared_responses_request(path: &str, body: serde_json::Value) -> PreparedGatewayRequest {
        PreparedGatewayRequest {
            original_path: path.to_string(),
            upstream_path: path.to_string(),
            method: Method::POST,
            client_request_body: None,
            request_body: Bytes::from(serde_json::to_vec(&body).expect("request body json")),
            model: body
                .get("model")
                .and_then(serde_json::Value::as_str)
                .map(ToString::to_string),
            client_visible_model: None,
            wants_stream: false,
            force_upstream_stream: false,
            content_type: "application/json".to_string(),
            response_adapter: GatewayResponseAdapter::Responses,
            use_responses_lite: false,
            thread_anchor: None,
            resolved_session_id: None,
            resolved_session_source: None,
            upstream_session_id: None,
            upstream_identity_headers: None,
            strip_account_bound_turn_state: false,
            account_identity_restore_map: Default::default(),
            forked_from_thread_id: None,
            affinity_thread_id: None,
            affinity_parent_thread_id: None,
            tool_name_restore_map: Default::default(),
            billable_multiplier: 1,
            last_message_content: None,
            guardian_role: None,
        }
    }

    #[test]
    fn align_responses_store_with_upstream_sets_false_for_non_azure() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": "hello",
                "previous_response_id": "resp_1"
            }),
        );

        let aligned =
            align_responses_store_with_upstream(&prepared, "https://chatgpt.com/backend-api/codex")
                .expect("store alignment should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&aligned.request_body).expect("aligned body json");

        assert_eq!(body.get("store"), Some(&json!(false)));
        assert_eq!(body.get("previous_response_id"), None);
    }

    #[test]
    fn codex_http_wire_body_compresses_responses_but_not_compaction() {
        let responses = prepared_responses_request(
            "/v1/responses?foo=bar",
            json!({"model": "gpt-5.5", "input": "compress me"}),
        );
        let encoded =
            prepare_codex_http_request_body(&responses).expect("responses body should compress");
        assert_eq!(encoded.content_encoding, Some("zstd"));
        assert_eq!(
            zstd::stream::decode_all(Cursor::new(encoded.bytes.as_ref()))
                .expect("compressed responses body should decode"),
            responses.request_body
        );

        let compact = prepared_responses_request(
            "/v1/responses/compact",
            json!({"model": "gpt-5.5", "input": []}),
        );
        let encoded =
            prepare_codex_http_request_body(&compact).expect("compact body should pass through");
        assert_eq!(encoded.content_encoding, None);
        assert_eq!(encoded.bytes, compact.request_body);
    }

    #[test]
    fn align_responses_store_with_upstream_rejects_non_azure_previous_response_only() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "previous_response_id": "resp_1"
            }),
        );

        let error =
            align_responses_store_with_upstream(&prepared, "https://chatgpt.com/backend-api/codex")
                .expect_err("non-Azure upstream drops previous_response_id");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("requires non-empty `input`"));
    }

    #[test]
    fn spark_mapping_removes_unsupported_reasoning_summary_fields() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.3-codex",
                "input": [],
                "reasoning": {"effort": "high", "summary": "detailed"},
                "stream_options": {"reasoning_summary_delivery": "sequential_cutoff"}
            }),
        );

        let mapped = apply_gpt53_codex_spark_mapping(&prepared, true)
            .expect("Spark mapping should normalize unsupported fields");
        let body: serde_json::Value =
            serde_json::from_slice(&mapped.request_body).expect("mapped body json");

        assert_eq!(body["model"], "gpt-5.3-codex-spark");
        assert_eq!(body["reasoning"]["effort"], "high");
        assert!(body["reasoning"].get("summary").is_none());
        assert!(body.get("stream_options").is_none());
    }

    #[test]
    fn align_responses_store_with_upstream_keeps_prefixed_input_item_ids_for_non_azure() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": [
                    {
                        "type": "message",
                        "id": "msg_item_1",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "pong"}]
                    }
                ]
            }),
        );

        let aligned =
            align_responses_store_with_upstream(&prepared, "https://chatgpt.com/backend-api/codex")
                .expect("store alignment should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&aligned.request_body).expect("aligned body json");

        assert_eq!(body["input"][0]["id"], "msg_item_1");
        assert_eq!(body.get("store"), Some(&json!(false)));
    }

    #[test]
    fn align_responses_store_with_upstream_sets_true_for_azure() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": "hello",
                "store": false,
                "previous_response_id": "resp_1"
            }),
        );

        let aligned = align_responses_store_with_upstream(
            &prepared,
            "https://foo.openai.azure.com/openai/deployments/bar",
        )
        .expect("store alignment should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&aligned.request_body).expect("aligned body json");

        assert_eq!(body.get("store"), Some(&json!(true)));
        assert_eq!(body.get("previous_response_id"), Some(&json!("resp_1")));
    }

    #[test]
    fn align_responses_store_with_upstream_keeps_azure_previous_response_only() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "previous_response_id": "resp_1"
            }),
        );

        let aligned = align_responses_store_with_upstream(
            &prepared,
            "https://foo.openai.azure.com/openai/deployments/bar",
        )
        .expect("Azure stores responses and can continue by response id");
        let body: serde_json::Value =
            serde_json::from_slice(&aligned.request_body).expect("aligned body json");

        assert_eq!(body.get("store"), Some(&json!(true)));
        assert_eq!(body.get("previous_response_id"), Some(&json!("resp_1")));
        assert!(body.get("input").is_none());
    }

    #[test]
    fn align_responses_store_with_upstream_keeps_input_item_ids_for_azure() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": [
                    {
                        "type": "message",
                        "id": "msg_item_1",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": "pong"}]
                    }
                ],
                "store": false
            }),
        );

        let aligned = align_responses_store_with_upstream(
            &prepared,
            "https://foo.openai.azure.com/openai/deployments/bar",
        )
        .expect("store alignment should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&aligned.request_body).expect("aligned body json");

        assert_eq!(body["input"][0]["id"], json!("msg_item_1"));
        assert_eq!(body.get("store"), Some(&json!(true)));
    }

    #[test]
    fn align_responses_store_with_upstream_removes_compact_store_field() {
        let prepared = prepared_responses_request(
            "/v1/responses/compact",
            json!({
                "model": "gpt-5.5",
                "input": [{
                    "type": "message",
                    "id": "msg_item_1",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "hello compact"}]
                }],
                "store": true,
                "previous_response_id": "resp_compact_1"
            }),
        );

        let aligned =
            align_responses_store_with_upstream(&prepared, "https://chatgpt.com/backend-api/codex")
                .expect("store alignment should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&aligned.request_body).expect("aligned body json");

        assert_eq!(body.get("store"), None);
        assert_eq!(body.get("previous_response_id"), None);
        assert_eq!(body["input"][0]["id"], "msg_item_1");
    }

    #[test]
    fn apply_codex_fast_policy_keeps_priority_and_multiplier_when_enabled() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": "hello",
                "service_tier": "fast"
            }),
        );

        let adjusted =
            apply_codex_fast_policy(&prepared, llm_access_core::store::CodexFastMode::Passthrough)
                .expect("fast-enabled policy should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&adjusted.request_body).expect("adjusted body json");

        assert_eq!(body.get("service_tier"), Some(&json!("priority")));
        assert_eq!(adjusted.billable_multiplier, 2);
    }

    #[test]
    fn apply_codex_fast_policy_strips_priority_and_multiplier_when_disabled() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": "hello",
                "service_tier": "priority"
            }),
        );

        let adjusted =
            apply_codex_fast_policy(&prepared, llm_access_core::store::CodexFastMode::ForceOff)
                .expect("fast-disabled policy should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&adjusted.request_body).expect("adjusted body json");

        assert_eq!(body.get("service_tier"), None);
        assert_eq!(adjusted.billable_multiplier, 1);
    }

    #[test]
    fn fast_policy_outcome_separates_normalization_from_removal() {
        use super::policy::apply_codex_fast_policy_with_outcome;

        let request = |tier: &str| {
            prepared_responses_request(
                "/v1/responses",
                json!({"model": "gpt-5.5", "input": "hello", "service_tier": tier}),
            )
        };

        // `fast` normalizes to the wire value `priority`; that is not a removal.
        let (kept, outcome) = apply_codex_fast_policy_with_outcome(
            &request("fast"),
            llm_access_core::store::CodexFastMode::Passthrough,
        )
        .expect("fast-enabled policy");
        assert_eq!(outcome.requested.as_deref(), Some("fast"));
        assert_eq!(outcome.effective.as_deref(), Some("priority"));
        assert!(!outcome.stripped);
        assert_eq!(kept.billable_multiplier, 2);

        let (stripped, outcome) = apply_codex_fast_policy_with_outcome(
            &request("fast"),
            llm_access_core::store::CodexFastMode::ForceOff,
        )
        .expect("fast-disabled policy");
        assert_eq!(outcome.requested.as_deref(), Some("fast"));
        assert_eq!(outcome.effective, None);
        assert!(outcome.stripped);
        assert_eq!(stripped.billable_multiplier, 1);

        // Codex treats Flex as a plain API request option rather than a fast
        // hint, so neither non-forcing mode rewrites it or bills it as fast.
        for mode in [
            llm_access_core::store::CodexFastMode::ForceOff,
            llm_access_core::store::CodexFastMode::Passthrough,
        ] {
            let (flex, outcome) = apply_codex_fast_policy_with_outcome(&request("flex"), mode)
                .expect("non-fast tier policy");
            let body: serde_json::Value =
                serde_json::from_slice(&flex.request_body).expect("flex body json");
            assert_eq!(body.get("service_tier"), Some(&json!("flex")), "{mode:?}");
            assert_eq!(outcome.requested.as_deref(), Some("flex"), "{mode:?}");
            assert_eq!(outcome.effective.as_deref(), Some("flex"), "{mode:?}");
            assert!(!outcome.stripped, "{mode:?}");
            assert_eq!(flex.billable_multiplier, 1, "{mode:?}");
        }
    }

    #[test]
    fn apply_codex_fast_policy_leaves_flex_unchanged_when_disabled() {
        let prepared = prepared_responses_request(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": "hello",
                "service_tier": "flex"
            }),
        );

        let adjusted =
            apply_codex_fast_policy(&prepared, llm_access_core::store::CodexFastMode::ForceOff)
                .expect("non-fast tier policy should succeed");
        let body: serde_json::Value =
            serde_json::from_slice(&adjusted.request_body).expect("adjusted body json");

        assert_eq!(body.get("service_tier"), Some(&json!("flex")));
        assert_eq!(adjusted.billable_multiplier, 1);
    }

    #[test]
    fn codex_fast_modes_cover_force_off_force_on_and_passthrough() {
        let request = |body| prepared_responses_request("/v1/responses", body);

        let forced_off = apply_codex_fast_policy_with_outcome(
            &request(json!({"model": "gpt-5.5", "input": "hello", "service_tier": "fast"})),
            llm_access_core::store::CodexFastMode::ForceOff,
        )
        .expect("force-off policy");
        let off_body: serde_json::Value =
            serde_json::from_slice(&forced_off.0.request_body).expect("force-off body json");
        assert_eq!(off_body.get("service_tier"), None);

        let forced_on = apply_codex_fast_policy_with_outcome(
            &request(json!({"model": "gpt-5.5", "input": "hello"})),
            llm_access_core::store::CodexFastMode::ForceOn,
        )
        .expect("force-on policy");
        let on_body: serde_json::Value =
            serde_json::from_slice(&forced_on.0.request_body).expect("force-on body json");
        assert_eq!(on_body.get("service_tier"), Some(&json!("priority")));

        let forced_on_flex = apply_codex_fast_policy_with_outcome(
            &request(json!({
                "model": "gpt-5.5",
                "input": "hello",
                "service_tier": "flex"
            })),
            llm_access_core::store::CodexFastMode::ForceOn,
        )
        .expect("force-on should override a slower tier");
        let on_flex_body: serde_json::Value =
            serde_json::from_slice(&forced_on_flex.0.request_body).expect("force-on flex json");
        assert_eq!(on_flex_body.get("service_tier"), Some(&json!("priority")));

        let passthrough = apply_codex_fast_policy_with_outcome(
            &request(json!({"model": "gpt-5.5", "input": "hello", "service_tier": "fast"})),
            llm_access_core::store::CodexFastMode::Passthrough,
        )
        .expect("passthrough policy");
        let passthrough_body: serde_json::Value =
            serde_json::from_slice(&passthrough.0.request_body).expect("passthrough body json");
        assert_eq!(passthrough_body.get("service_tier"), Some(&json!("priority")));
    }

    #[tokio::test]
    async fn prepare_gateway_request_rejects_chat_message_without_role() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(r#"{"model":"gpt-5.5","messages":[{"content":"hello"}]}"#);

        let err = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect_err("message without role should fail");

        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("role"));
    }

    #[tokio::test]
    async fn native_responses_preserves_current_array_contract_without_synthetic_session() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{"model":"gpt-5.5","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]}"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("current native responses request should pass");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(prepared.resolved_session_id, None);
        assert_eq!(prepared.last_message_content.as_deref(), Some("hello"));
        assert_eq!(upstream["input"][0]["role"], json!("user"));
        assert_eq!(upstream["stream"], json!(true));
        assert_eq!(upstream["instructions"].as_str(), Some(model_instructions("gpt-5.5").as_str()));
        assert!(upstream.get("prompt_cache_key").is_none());
    }

    #[tokio::test]
    async fn native_responses_expands_string_input_for_standard_transport() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(r#"{"model":"gpt-5.5","input":"  hello shorthand  "}"#);

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("Responses string input should normalize for standard transport");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(!prepared.use_responses_lite);
        assert_eq!(prepared.last_message_content.as_deref(), Some("hello shorthand"));
        assert_eq!(upstream["input"].as_array().map(Vec::len), Some(1));
        assert_eq!(upstream["input"][0]["type"], "message");
        assert_eq!(upstream["input"][0]["role"], "user");
        assert_eq!(upstream["input"][0]["content"][0]["type"], "input_text");
        assert_eq!(upstream["input"][0]["content"][0]["text"], "  hello shorthand  ");
    }

    #[tokio::test]
    async fn native_responses_expands_string_input_before_lite_prefix() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(r#"{"model":"gpt-5.6-sol","input":"hello sol shorthand"}"#);

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("Responses string input should normalize before the Lite prefix");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream["input"][0]["type"], "additional_tools");
        assert_eq!(upstream["input"][1]["role"], "developer");
        assert_eq!(upstream["input"][2]["type"], "message");
        assert_eq!(upstream["input"][2]["role"], "user");
        assert_eq!(upstream["input"][2]["content"][0]["text"], "hello sol shorthand");
    }

    #[tokio::test]
    async fn native_responses_lite_forces_default_access_program_and_aligns_prefix_ids() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("thread-id", "thread-1".parse().expect("thread header"));
        let body = Body::from(
            r#"{"model":"gpt-5.6-sol","input":"hello","prompt_cache_key":"thread-1","access_programs":{"cyber":"daybreak_blue"}}"#,
        );

        let mut prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("Responses Lite request should keep access programs");
        assert!(prepared.use_responses_lite);
        let before: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("normalized body json");
        assert_eq!(before["access_programs"], json!({"cyber": "standard"}));
        assert!(before["input"][0].get("id").is_none());
        assert!(before["input"][1].get("id").is_none());

        prepared.thread_anchor = Some("thread-1".to_string());
        assert!(align_responses_lite_prefix_ids(&mut prepared));
        let aligned: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("aligned body json");
        let additional_tools_id = aligned["input"][0]["id"]
            .as_str()
            .expect("additional tools id")
            .to_string();
        let instructions_id = aligned["input"][1]["id"]
            .as_str()
            .expect("instructions id")
            .to_string();
        assert!(additional_tools_id.starts_with("at_"));
        assert!(instructions_id.starts_with("msg_"));
        assert_eq!(aligned["access_programs"], json!({"cyber": "standard"}));
        let stripped =
            align_responses_store_with_upstream(&prepared, "https://chatgpt.com/backend-api/codex")
                .expect("route-specific store alignment should succeed");
        let stripped_body: serde_json::Value =
            serde_json::from_slice(&stripped.request_body).expect("store-aligned body json");
        assert_eq!(stripped_body["input"][0]["id"], additional_tools_id);
        assert_eq!(stripped_body["input"][1]["id"], instructions_id);
        prepared = stripped;
        assert!(!align_responses_lite_prefix_ids(&mut prepared));

        let mut repeated = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            Body::from(
                r#"{"model":"gpt-5.6-sol","input":"hello","prompt_cache_key":"thread-1","access_programs":{"cyber":"daybreak_red"}}"#,
            ),
            1024 * 1024,
        )
        .await
        .expect("repeated Responses Lite request should normalize");
        repeated.thread_anchor = Some("thread-1".to_string());
        assert!(align_responses_lite_prefix_ids(&mut repeated));
        let repeated_body: serde_json::Value =
            serde_json::from_slice(&repeated.request_body).expect("repeated body json");
        assert_eq!(repeated_body["input"][0]["id"], additional_tools_id);
        assert_eq!(repeated_body["input"][1]["id"], instructions_id);
    }

    #[tokio::test]
    async fn native_responses_compact_expands_string_input() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{"model":"gpt-5.5","input":"compact shorthand","access_programs":{"cyber":"daybreak_red"}}"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses/compact",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("compact Responses string input should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"].as_array().map(Vec::len), Some(1));
        assert_eq!(upstream["input"][0]["type"], "message");
        assert_eq!(upstream["input"][0]["role"], "user");
        assert_eq!(upstream["input"][0]["content"][0]["type"], "input_text");
        assert_eq!(upstream["input"][0]["content"][0]["text"], "compact shorthand");
        assert_eq!(upstream["access_programs"], json!({"cyber": "standard"}));
    }

    #[tokio::test]
    async fn native_responses_rejects_empty_string_input() {
        let error = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &axum::http::HeaderMap::new(),
            Body::from(r#"{"model":"gpt-5.5","input":"   "}"#),
            1024 * 1024,
        )
        .await
        .expect_err("empty Responses string input must still fail locally");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("requires non-empty `input`"));
    }

    #[tokio::test]
    async fn only_explicit_session_or_thread_headers_create_upstream_identity() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("conversation-id", HeaderValue::from_static("ignored-conversation"));
        let body = || {
            Body::from(
                r#"{"model":"gpt-5.5","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]}"#,
            )
        };
        let without_explicit = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body(),
            1024 * 1024,
        )
        .await
        .expect("conversation metadata must not create identity");
        assert_eq!(without_explicit.resolved_session_id, None);

        headers.insert("session-id", HeaderValue::from_static("session-explicit"));
        let with_explicit = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body(),
            1024 * 1024,
        )
        .await
        .expect("explicit session id should pass");
        assert_eq!(with_explicit.resolved_session_id.as_deref(), Some("session-explicit"));
    }

    #[tokio::test]
    async fn native_http_responses_rejects_non_codex_and_websocket_only_fields() {
        let headers = axum::http::HeaderMap::new();
        for (field, value) in [
            ("temperature", json!(0.7)),
            ("truncation", json!("auto")),
            ("previous_response_id", json!("resp_123")),
        ] {
            let mut body = json!({
                "model": "gpt-5.5",
                "input": [{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]
            });
            body.as_object_mut()
                .expect("request object")
                .insert(field.to_string(), value);
            let error = prepare_gateway_request(
                "/v1/responses",
                "",
                axum::http::Method::POST,
                &headers,
                Body::from(body.to_string()),
                1024 * 1024,
            )
            .await
            .expect_err("unsupported native field must be rejected");
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert!(error.message.contains(field));
        }
    }

    #[tokio::test]
    async fn native_http_responses_strips_max_output_tokens() {
        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &axum::http::HeaderMap::new(),
            Body::from(
                json!({
                    "model": "gpt-5.5",
                    "input": [{
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello"}]
                    }],
                    "max_output_tokens": 64
                })
                .to_string(),
            ),
            1024 * 1024,
        )
        .await
        .expect("known compatibility field should be accepted");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream.get("max_output_tokens"), None);
    }

    #[tokio::test]
    async fn prepare_gateway_request_injects_default_instructions_for_bare_chat() {
        let headers = axum::http::HeaderMap::new();
        let body =
            Body::from(r#"{"model":"gpt-5.5","messages":[{"role":"user","content":"hello"}]}"#);

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["instructions"].as_str(), Some(model_instructions("gpt-5.5").as_str()));
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_maps_system_message_to_developer_for_json_object() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "response_format":{"type":"json_object"},
                "messages":[
                    {"role":"system","content":"Return valid JSON only."},
                    {"role":"user","content":"hello"}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with system json instruction should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["text"]["format"]["type"], "json_object");
        assert_eq!(upstream["input"][0]["type"], "message");
        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][0]["content"][0]["type"], "input_text");
        assert_eq!(upstream["input"][0]["content"][0]["text"], "Return valid JSON only.");
        assert_eq!(upstream["instructions"].as_str(), Some(model_instructions("gpt-5.5").as_str()));
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_ignores_null_system_placeholders() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[
                    {"role":"developer","content":"Use the repository instructions."},
                    {"role":"system","content":null},
                    {"role":"user","content":"hello"}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("null system placeholders should be ignored");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"].as_array().map(Vec::len), Some(2));
        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][1]["role"], "user");
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_flattens_json_schema_response_format() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "response_format":{
                    "type":"json_schema",
                    "json_schema":{
                        "name":"batch_product_result",
                        "schema":{
                            "type":"object",
                            "properties":{
                                "results":{
                                    "type":"array",
                                    "items":{
                                        "type":"object",
                                        "properties":{"item_id":{"type":"integer"}},
                                        "required":["item_id"],
                                        "additionalProperties":false
                                    }
                                }
                            },
                            "required":["results"],
                            "additionalProperties":false
                        },
                        "strict":true
                    }
                },
                "messages":[{"role":"user","content":"classify this batch"}]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with json_schema response_format should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        let format = upstream["text"]["format"]
            .as_object()
            .expect("text.format object");

        assert_eq!(format.get("type"), Some(&json!("json_schema")));
        assert_eq!(format.get("name"), Some(&json!("batch_product_result")));
        assert_eq!(format.get("strict"), Some(&json!(true)));
        assert_eq!(
            format
                .get("schema")
                .and_then(|schema| schema.get("properties"))
                .and_then(|properties| properties.get("results"))
                .and_then(|results| results.get("type")),
            Some(&json!("array"))
        );
        assert!(format.get("json_schema").is_none());
    }

    #[test]
    fn prepare_gateway_request_rejects_empty_effective_chat_input() {
        let error = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(
                json!({
                    "model": "gpt-5.5",
                    "messages": [{"role": "user", "content": ""}],
                    "max_tokens": 128
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.144.1",
        )
        .expect_err("empty adapted input must be rejected");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("requires non-empty `input`"));
    }

    #[test]
    fn prepare_gateway_request_rejects_nested_unique_items_in_strict_output_schema() {
        let error = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(
                json!({
                    "model": "gpt-5.5",
                    "messages": [{"role": "user", "content": "classify"}],
                    "response_format": {
                        "type": "json_schema",
                        "json_schema": {
                            "name": "result",
                            "strict": true,
                            "schema": {
                                "type": "object",
                                "properties": {
                                    "ids": {
                                        "type": "array",
                                        "items": {"type": "string"},
                                        "uniqueItems": true
                                    }
                                }
                            }
                        }
                    }
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.144.1",
        )
        .expect_err("unsupported strict schema must be rejected");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("uniqueItems"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_normalizes_nested_strict_output_schema() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.5",
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {
                        "name": "l3_classification_batch",
                        "strict": true,
                        "schema": {
                            "type": "object",
                            "properties": {
                                "rows": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "properties": {
                                            "rowId": {"type": "string", "minLength": 1},
                                            "needsNewTaxonomyCandidate": {
                                                "type": "boolean",
                                                "default": false
                                            },
                                            "taxonomyCandidateSimilarL3Codes": {
                                                "type": "array",
                                                "items": {"type": "string"},
                                                "default": []
                                            }
                                        },
                                        "required": ["rowId"]
                                    }
                                }
                            }
                        }
                    }
                },
                "messages": [{"role": "user", "content": "classify this batch"}]
            })
            .to_string(),
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("strict output schema should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        let schema = &upstream["text"]["format"]["schema"];
        assert_eq!(schema["required"], json!(["rows"]));
        assert_eq!(schema["additionalProperties"], false);

        let rows_schema = &schema["properties"]["rows"];
        assert_eq!(rows_schema["anyOf"][1]["type"], "null");
        let row_schema = &rows_schema["anyOf"][0]["items"];
        let required = row_schema["required"]
            .as_array()
            .expect("row required array");
        assert_eq!(required.len(), 3);
        for field in ["rowId", "needsNewTaxonomyCandidate", "taxonomyCandidateSimilarL3Codes"] {
            assert!(required.iter().any(|value| value == field), "missing {field}");
        }
        assert_eq!(row_schema["additionalProperties"], false);
        assert_eq!(row_schema["properties"]["rowId"]["minLength"], 1);
        let needs_candidate = &row_schema["properties"]["needsNewTaxonomyCandidate"];
        assert_eq!(needs_candidate["anyOf"][0]["type"], "boolean");
        assert_eq!(needs_candidate["anyOf"][1]["type"], "null");
        assert!(needs_candidate["anyOf"][0].get("default").is_none());
        let similar_codes = &row_schema["properties"]["taxonomyCandidateSimilarL3Codes"];
        assert_eq!(similar_codes["anyOf"][0]["type"], "array");
        assert_eq!(similar_codes["anyOf"][1]["type"], "null");
        assert!(similar_codes["anyOf"][0].get("default").is_none());
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_normalizes_strict_function_schema() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.5",
                "messages": [{"role": "user", "content": "look up the row"}],
                "tools": [{
                    "type": "function",
                    "function": {
                        "name": "lookup_row",
                        "strict": true,
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "rowId": {"type": "string"},
                                "includeArchived": {"type": "boolean", "default": false}
                            },
                            "required": ["rowId"]
                        }
                    }
                }]
            })
            .to_string(),
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("strict function schema should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        let parameters = &upstream["tools"][0]["parameters"];

        assert_eq!(parameters["required"], json!(["includeArchived", "rowId"]));
        assert_eq!(parameters["additionalProperties"], false);
        assert_eq!(parameters["properties"]["rowId"]["type"], "string");
        let include_archived = &parameters["properties"]["includeArchived"];
        assert_eq!(include_archived["anyOf"][0]["type"], "boolean");
        assert_eq!(include_archived["anyOf"][1]["type"], "null");
        assert!(include_archived["anyOf"][0].get("default").is_none());
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_maps_system_message_to_developer() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {"type":"message","role":"system","content":[{"type":"input_text","text":"Reply with exactly PONG."}]},
                    {"type":"message","role":"user","content":[{"type":"input_text","text":"ping"}]}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("responses request with system message should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][1]["role"], "user");
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_only_maps_top_level_system_role() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {
                        "type":"message",
                        "role":"system",
                        "content":[
                            {"type":"input_text","text":"Outer system role should map."},
                            {"type":"metadata","role":"system","text":"Nested role is data."}
                        ]
                    }
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("responses request should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][0]["content"][1]["role"], "system");
    }

    #[tokio::test]
    async fn prepare_gateway_request_compact_maps_system_message_to_developer() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {"type":"message","role":"system","content":[{"type":"input_text","text":"Reply with exactly PONG."}]},
                    {"type":"message","role":"user","content":[{"type":"input_text","text":"ping"}]}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses/compact",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("compact request should normalize roles");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][1]["role"], "user");
    }

    #[tokio::test]
    async fn native_responses_rejects_chat_completions_tool_role() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{"model":"gpt-5.5","input":[{"role":"tool","tool_call_id":"call_1","content":"ok"}]}"#,
        );
        let error = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect_err("native responses must not repair Chat Completions tool messages");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("function_call_output"));
    }


    #[tokio::test]
    async fn prepare_gateway_request_responses_skips_local_json_object_validation() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "text":{"format":{"type":"json_object"}},
                "input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("native responses request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["text"]["format"]["type"], "json_object");
        assert_eq!(upstream["input"][0]["content"][0]["text"], "hello");
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_preserves_remote_compaction_v2_trigger() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {"type":"message","role":"user","content":[{"type":"input_text","text":"history"}]},
                    {"type":"compaction_trigger"}
                ],
                "tools":[{"type":"web_search"}],
                "parallel_tool_calls":true
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("remote compaction v2 trigger should pass through native responses");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][1]["type"], "compaction_trigger");
        assert!(upstream["input"][1].get("role").is_none());
        assert_eq!(upstream["tools"], json!([{ "type": "web_search" }]));
        assert_eq!(upstream["parallel_tool_calls"], true);
    }

    #[tokio::test]
    async fn standard_responses_preserves_client_parallel_tool_calls_preference() {
        let headers = axum::http::HeaderMap::new();
        for parallel_tool_calls in [false, true] {
            let body = Body::from(
                json!({
                    "model": "gpt-5.5",
                    "input": [{"role": "user", "content": "hello"}],
                    "tools": [{
                        "type": "function",
                        "name": "lookup",
                        "description": "look something up",
                        "parameters": {"type": "object", "properties": {}}
                    }],
                    "parallel_tool_calls": parallel_tool_calls
                })
                .to_string(),
            );

            let prepared = prepare_gateway_request(
                "/v1/responses",
                "",
                axum::http::Method::POST,
                &headers,
                body,
                1024 * 1024,
            )
            .await
            .expect("standard Responses request should preserve caller preference");
            let upstream: serde_json::Value =
                serde_json::from_slice(&prepared.request_body).expect("upstream body json");

            assert_eq!(upstream["parallel_tool_calls"], parallel_tool_calls);
        }
    }

    #[tokio::test]
    async fn prepare_gateway_request_repairs_chat_tool_call_without_output() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[
                    {"role":"user","content":"hello"},
                    {"role":"assistant","tool_calls":[{"id":"callauto12","type":"function","function":{"name":"lookup","arguments":"{}"}}]}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with unmatched tool call should be repaired");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"].as_array().map(Vec::len), Some(1));
        assert_eq!(upstream["input"][0]["role"], "user");
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_strips_response_only_tool_call_namespace() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[
                    {"role":"user","content":"look up row 1"},
                    {
                        "role":"assistant",
                        "tool_calls":[{
                            "id":"call_1",
                            "type":"function",
                            "namespace":"catalog",
                            "function":{"name":"lookup","arguments":"{\"rowId\":\"1\"}"}
                        }]
                    },
                    {"role":"tool","tool_call_id":"call_1","content":"{\"ok\":true}"}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat tool namespace should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][1]["type"], "function_call");
        assert!(upstream["input"][1].get("namespace").is_none());
        assert_eq!(upstream["input"][2]["type"], "function_call_output");
    }

    #[tokio::test]
    async fn prepare_gateway_request_chat_round_trips_codex_tool_search_items() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.5",
                "messages": [
                    {
                        "role": "assistant",
                        "content": null,
                        "codex_output_items": [
                            {
                                "type": "tool_search_call",
                                "call_id": "search_1",
                                "status": "completed",
                                "execution": "client",
                                "arguments": {"query": "catalog lookup"}
                            },
                            {
                                "type": "tool_search_output",
                                "call_id": "search_1",
                                "status": "completed",
                                "execution": "client",
                                "tools": [{"type": "function", "name": "lookup"}]
                            }
                        ]
                    },
                    {"role": "user", "content": "continue"}
                ]
            })
            .to_string(),
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("Codex tool-search extension items should round-trip");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][0]["type"], "tool_search_call");
        assert_eq!(upstream["input"][1]["type"], "tool_search_output");
        assert_eq!(upstream["input"][2]["role"], "user");
    }

    #[tokio::test]
    async fn prepare_gateway_request_rejects_chat_tool_call_without_id() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[
                    {"role":"user","content":"hello"},
                    {"role":"assistant","tool_calls":[{"type":"function","function":{"name":"lookup","arguments":"{}"}}]}
                ]
            }"#,
        );

        let err = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect_err("chat request without tool call id should fail locally");

        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("missing id"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_repairs_chat_tool_call_without_string_function_name() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[
                    {"role":"user","content":"hello"},
                    {"role":"assistant","tool_calls":[{"id":"callauto12","type":"function","function":{"name":{"bad":true},"arguments":"{}"}}]}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with malformed tool call should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"].as_array().map(Vec::len), Some(1));
        assert_eq!(upstream["input"][0]["role"], "user");
    }

    #[tokio::test]
    async fn prepare_gateway_request_repairs_chat_orphan_tool_output() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[
                    {"role":"user","content":"hello"},
                    {"role":"tool","tool_call_id":"callauto12","content":"{\"ok\":true}"}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with orphan tool output should be repaired");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"].as_array().map(Vec::len), Some(1));
        assert_eq!(upstream["input"][0]["role"], "user");
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_rejects_http_continuation_delta() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "previous_response_id":"resp_1",
                "input":[
                    {"type":"function_call_output","call_id":"callauto12","output":"{\"ok\":true}"}
                ]
            }"#,
        );

        let error = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect_err("HTTP continuation state belongs to response.create websocket frames");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("WebSocket response.create"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_strips_function_call_namespace() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {
                        "type":"function_call",
                        "call_id":"call_ns_1",
                        "name":"find_gameobjects",
                        "namespace":"game_tools",
                        "arguments":"{\"scene\":\"main\"}"
                    },
                    {
                        "type":"function_call_output",
                        "call_id":"call_ns_1",
                        "output":"[]"
                    }
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("native responses request should strip response-only namespace metadata");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"][0]["type"], json!("function_call"));
        assert!(upstream["input"][0].get("namespace").is_none());
        assert_eq!(upstream["input"][0]["name"], json!("find_gameobjects"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_preserves_custom_tool_call_shape() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {"type":"custom_tool_call","call_id":"callpatch1","name":"apply_patch","arguments":"*** Begin Patch"},
                    {"type":"custom_tool_call_output","call_id":"callpatch1","output":"ok"}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("native responses request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"][0]["type"], json!("custom_tool_call"));
        assert_eq!(upstream["input"][0]["call_id"], json!("callpatch1"));
        assert_eq!(upstream["input"][0]["arguments"], json!("*** Begin Patch"));
        assert!(upstream["input"][0].get("input").is_none());
        assert_eq!(upstream["input"][1]["type"], json!("custom_tool_call_output"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_repairs_function_tool_schema_missing_properties() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[{"role":"user","content":"hello"}],
                "tools":[{
                    "type":"function",
                    "function":{
                        "name":"mcp__matlab__detect_matlab_toolboxes",
                        "description":"Detect installed MATLAB toolboxes.",
                        "parameters":{"type":"object"}
                    }
                }]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("tool schema without properties should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["tools"][0]["parameters"], json!({"type":"object","properties":{}}));
    }

    #[tokio::test]
    async fn prepare_gateway_request_coerces_chat_function_tool_scalar_name_to_string() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[{"role":"user","content":"hello"}],
                "tools":[{
                    "type":"function",
                    "function":{
                        "name":123,
                        "parameters":{"type":"object","properties":{}}
                    }
                }]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with scalar function tool name should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["tools"][0]["name"], json!("123"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_chat_function_tool_with_top_level_name() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[{"role":"user","content":"hello"}],
                "tools":[{
                    "type":"function",
                    "name":"lookup",
                    "description":"Look up data.",
                    "parameters":{"type":"object","properties":{"q":{"type":"string"}}}
                }],
                "tool_choice":{"type":"function","name":"lookup"}
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with responses-style function tool should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["tools"][0]["type"], json!("function"));
        assert_eq!(upstream["tools"][0]["name"], json!("lookup"));
        assert_eq!(
            upstream["tools"][0]["parameters"],
            json!({"type":"object","properties":{"q":{"type":"string"}}})
        );
        assert_eq!(upstream["tool_choice"], json!({"type":"function","name":"lookup"}));
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_legacy_functions_and_function_call() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[{"role":"user","content":"hello"}],
                "functions":[{
                    "name":"lookup",
                    "description":"Look up data.",
                    "parameters":{"type":"object","properties":{"q":{"type":"string"}}}
                }],
                "function_call":{"name":"lookup"}
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("legacy chat function request should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["tools"][0]["type"], json!("function"));
        assert_eq!(upstream["tools"][0]["name"], json!("lookup"));
        assert_eq!(
            upstream["tools"][0]["parameters"],
            json!({"type":"object","properties":{"q":{"type":"string"}}})
        );
        assert_eq!(upstream["tool_choice"], json!({"type":"function","name":"lookup"}));
    }

    #[tokio::test]
    async fn prepare_gateway_request_coerces_chat_function_tool_choice_scalar_name_to_string() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "messages":[{"role":"user","content":"hello"}],
                "tool_choice":{
                    "type":"function",
                    "function":{"name":123}
                }
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("chat request with scalar function tool_choice name should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["tool_choice"], json!({"type":"function","name":"123"}));
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_preserves_unmatched_tool_calls() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {"type":"function_call","call_id":"callauto12","name":"lookup","arguments":"{}"}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("native responses request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"][0]["type"], json!("function_call"));
        assert_eq!(upstream["input"][0]["call_id"], json!("callauto12"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_responses_preserves_message_item_ids() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "input":[
                    {"type":"message","id":"item_bad","role":"assistant","content":[{"type":"output_text","text":"pong"}]}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("native responses request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["input"][0]["id"], json!("item_bad"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_anthropic_messages_maps_to_responses() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "max_tokens":512,
                "stream":false,
                "system":"Return JSON only.",
                "tools":[{
                    "name":"lookup_weather",
                    "description":"Look up the weather.",
                    "input_schema":{
                        "type":"object",
                        "properties":{"city":{"type":"string"}},
                        "required":["city"]
                    }
                }],
                "tool_choice":{"type":"tool","name":"lookup_weather"},
                "thinking":{"type":"adaptive","budget_tokens":4096},
                "output_config":{
                    "effort":"high",
                    "format":{
                        "type":"json_schema",
                        "schema":{
                            "type":"object",
                            "properties":{"answer":{"type":"string"}},
                            "required":["answer"],
                            "additionalProperties":false
                        }
                    }
                },
                "messages":[
                    {"role":"user","content":"weather in tokyo"},
                    {"role":"assistant","content":[
                        {"type":"text","text":"Let me check."},
                        {"type":"tool_use","id":"toolu_1","name":"lookup_weather","input":{"city":"Tokyo"}}
                    ]},
                    {"role":"user","content":[
                        {"type":"tool_result","tool_use_id":"toolu_1","content":"{\"temp_c\":24}"}
                    ]}
                ]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/messages",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("messages request should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(prepared.upstream_path, "/v1/responses");
        assert_eq!(upstream["instructions"].as_str(), Some(model_instructions("gpt-5.5").as_str()));
        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][0]["content"][0]["text"], "Return JSON only.");
        assert_eq!(upstream["input"][1]["role"], "user");
        assert_eq!(upstream["input"][1]["content"][0]["text"], "weather in tokyo");
        assert_eq!(upstream["input"][2]["role"], "assistant");
        assert_eq!(upstream["input"][2]["content"][0]["type"], "output_text");
        assert_eq!(upstream["input"][2]["content"][0]["text"], "Let me check.");
        assert_eq!(upstream["input"][3]["type"], "function_call");
        assert_eq!(upstream["input"][3]["call_id"], "toolu_1");
        assert_eq!(upstream["input"][3]["name"], "lookup_weather");
        assert_eq!(upstream["input"][4]["type"], "function_call_output");
        assert_eq!(upstream["input"][4]["call_id"], "toolu_1");
        assert_eq!(upstream["text"]["format"]["type"], "json_schema");
        assert_eq!(upstream["reasoning"]["effort"], "high");
        assert_eq!(upstream["tool_choice"], json!({"type":"function","name":"lookup_weather"}));
        assert_eq!(upstream["stream"], true);
    }

    #[tokio::test]
    async fn prepare_gateway_request_anthropic_messages_rejects_unknown_model() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"claude-sonnet-4-6",
                "messages":[{"role":"user","content":"hello"}]
            }"#,
        );

        let error = prepare_gateway_request(
            "/v1/messages",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect_err("unknown Anthropic model must not be silently rewritten");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("unsupported Codex model"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_anthropic_messages_maps_enabled_thinking_budget_to_xhigh() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "thinking":{"type":"enabled","budget_tokens":24576},
                "messages":[{"role":"user","content":"hello"}]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/messages",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("enabled thinking request should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["reasoning"]["effort"], "xhigh");
    }

    #[tokio::test]
    async fn prepare_gateway_request_anthropic_messages_normalizes_tool_input_schema() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "tools":[{
                    "name":"inspect_file",
                    "input_schema":{
                        "type":"object",
                        "properties":{
                            "payload":{
                                "type":"object"
                            }
                        }
                    }
                }],
                "messages":[{"role":"user","content":"hello"}]
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/messages",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("tool schema request should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(
            upstream["tools"][0]["parameters"]["properties"]["payload"]["properties"],
            json!({})
        );
    }

    #[tokio::test]
    async fn prepare_gateway_request_compact_accepts_current_native_contract() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "instructions":"Ignore the native Codex prompt.",
                "input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello compact"}]}],
                "tools":[{"type":"web_search"}],
                "parallel_tool_calls":true,
                "reasoning":{"effort":"high","summary":"auto"},
                "text":{"verbosity":"low"}
            }"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/responses/compact",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("compact request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][0]["role"], json!("user"));
        assert_eq!(upstream["tools"], json!([{ "type": "web_search" }]));
        assert_eq!(upstream["parallel_tool_calls"], json!(true));
        assert_eq!(upstream["reasoning"], json!({"effort":"high","summary":"auto"}));
        assert_eq!(upstream["text"], json!({"verbosity":"low"}));
        assert_eq!(upstream["instructions"].as_str(), Some(model_instructions("gpt-5.5").as_str()));
        assert!(
            upstream.get("stream").is_none(),
            "compact requests should not inject stream control"
        );
    }

    #[tokio::test]
    async fn prepare_gateway_request_compact_rejects_http_history_and_response_fields() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{
                "model":"gpt-5.5",
                "previous_response_id":"resp_compact_1",
                "input":[
                    {
                        "type":"function_call",
                        "call_id":"call_ns_1",
                        "name":"find_gameobjects",
                        "namespace":"game_tools",
                        "arguments":"{\"scene\":\"main\"}"
                    },
                    {
                        "type":"function_call_output",
                        "call_id":"call_ns_1",
                        "output":"[]"
                    }
                ],
                "tools":[{"type":"web_search"}],
                "parallel_tool_calls":true,
                "reasoning":{"effort":"high","summary":"auto"},
                "text":{"verbosity":"low"},
                "max_output_tokens":64,
                "store":true,
                "include":["reasoning.encrypted_content"],
                "client_metadata":{"source":"test"},
                "tool_choice":"required"
            }"#,
        );

        let error = prepare_gateway_request(
            "/v1/responses/compact",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect_err("compact must reject fields outside the current request contract");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("previous_response_id"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_rewrites_array_style_local_schema_refs() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r##"{
                "model":"gpt-5.5",
                "messages":[{"role":"user","content":"hello"}],
                "tools":[{
                    "type":"function",
                    "function":{
                        "name":"ai-game-developer_assets-create-folder",
                        "parameters":{
                            "type":"object",
                            "properties":{
                                "folders":{"$ref":"#/$defs/game_tools.CreateFolderInput[]"}
                            },
                            "$defs":{
                                "game_tools.CreateFolderInput":{
                                    "type":"object",
                                    "properties":{"path":{"type":"string"}}
                                }
                            }
                        }
                    }
                }]
            }"##,
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("array-style local refs should normalize");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(
            upstream["tools"][0]["parameters"]["properties"]["folders"],
            json!({
                "type":"array",
                "items":{"$ref":"#/$defs/game_tools.CreateFolderInput"}
            })
        );
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_memories_trace_summarize_without_responses_defaults() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{"model":"gpt-5.5","traces":[{"id":"trace-1","metadata":{"source_path":"rollout.jsonl"},"items":[]}]}"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/memories/trace_summarize",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("memory summarize request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(prepared.upstream_path, "/v1/memories/trace_summarize");
        assert_eq!(upstream["traces"][0]["id"], json!("trace-1"));
        assert!(upstream.get("instructions").is_none());
        assert!(upstream.get("tools").is_none());
        assert!(upstream.get("stream").is_none());
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_file_finalize_without_responses_defaults() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(r#"{}"#);

        let prepared = prepare_gateway_request(
            "/v1/files/file_abc123/uploaded",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("file finalize request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(prepared.upstream_path, "/v1/files/file_abc123/uploaded");
        assert_eq!(upstream, json!({}));
        assert!(upstream.get("stream").is_none());
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_file_create_without_responses_defaults() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(r#"{"file_name":"patch.txt","file_size":42,"use_case":"codex"}"#);

        let prepared = prepare_gateway_request(
            "/v1/files",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("file create request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(prepared.upstream_path, "/v1/files");
        assert_eq!(upstream["file_name"], "patch.txt");
        assert_eq!(upstream["file_size"], 42);
        assert!(upstream.get("stream").is_none());
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_hosted_app_file_create_context() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            r#"{"file_name":"report.pdf","file_size":42,"use_case":"codex","codex_connector_id":"library","codex_action_name":"create_library_file","codex_model":"gpt-5.6-sol"}"#,
        );

        let prepared = prepare_gateway_request(
            "/v1/files",
            "",
            axum::http::Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("hosted app file create request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["codex_connector_id"], "library");
        assert_eq!(upstream["codex_action_name"], "create_library_file");
        assert_eq!(upstream["codex_model"], "gpt-5.6-sol");
    }

    #[tokio::test]
    async fn prepare_gateway_request_rejects_partial_hosted_app_file_create_context() {
        let headers = axum::http::HeaderMap::new();
        let err = prepare_gateway_request(
            "/v1/files",
            "",
            axum::http::Method::POST,
            &headers,
            Body::from(
                r#"{"file_name":"report.pdf","file_size":42,"use_case":"codex","codex_connector_id":"library"}"#,
            ),
            1024 * 1024,
        )
        .await
        .expect_err("partial hosted app file context should be rejected");

        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("codex_action_name"));
    }

    #[tokio::test]
    async fn prepare_gateway_request_rejects_nested_file_finalize_path() {
        let headers = axum::http::HeaderMap::new();
        let err = prepare_gateway_request(
            "/v1/files/a/b/uploaded",
            "",
            axum::http::Method::POST,
            &headers,
            Body::from(r#"{}"#),
            1024 * 1024,
        )
        .await
        .expect_err("nested file ids should not match the Codex finalize path");

        assert_eq!(err.status, StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    async fn prepare_gateway_request_accepts_realtime_sdp_without_json_parsing() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/sdp"));
        let sdp = "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\n";

        let prepared = prepare_gateway_request(
            "/v1/realtime/calls",
            "",
            axum::http::Method::POST,
            &headers,
            Body::from(sdp),
            1024 * 1024,
        )
        .await
        .expect("realtime SDP request should pass through");

        assert_eq!(prepared.upstream_path, "/v1/realtime/calls");
        assert_eq!(prepared.content_type, "application/sdp");
        assert_eq!(prepared.model, None);
        assert_eq!(prepared.request_body.as_ref(), sdp.as_bytes());
    }

    #[tokio::test]
    async fn prepare_gateway_request_decodes_zstd_json_body_before_preserving_native_responses() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("zstd"));
        let compressed = zstd::stream::encode_all(
            Cursor::new(
                br#"{"model":"gpt-5.5","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"compressed hello"}]}]}"#,
            ),
            3,
        )
        .expect("compress request body");

        let prepared = prepare_gateway_request(
            "/v1/responses",
            "",
            axum::http::Method::POST,
            &headers,
            Body::from(compressed),
            1024 * 1024,
        )
        .await
        .expect("compressed responses request should pass through");

        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][0]["type"], json!("message"));
        assert_eq!(upstream["input"][0]["content"][0]["text"], json!("compressed hello"));
        assert_eq!(upstream["stream"], json!(true));
        let original: serde_json::Value = serde_json::from_slice(
            prepared
                .client_request_body
                .as_ref()
                .expect("decoded client body retained for CPA identity"),
        )
        .expect("client body json");
        assert_eq!(original["input"][0]["content"][0]["text"], json!("compressed hello"));
        assert_eq!(prepared.last_message_content.as_deref(), Some("compressed hello"));
    }

    #[tokio::test]
    async fn prepare_luna_chat_request_builds_responses_lite_contract() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-luna",
                "messages": [{"role": "user", "content": "hello luna"}],
                "tools": [{
                    "type": "function",
                    "function": {
                        "name": "lookup",
                        "description": "look something up",
                        "parameters": {"type": "object", "properties": {}}
                    }
                }],
                "reasoning_effort": "max"
            })
            .to_string(),
        );

        let prepared = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            body,
            1024 * 1024,
        )
        .await
        .expect("Luna chat request should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream.get("instructions"), None);
        assert_eq!(upstream.get("tools"), None);
        assert_eq!(upstream["input"][0]["type"], "additional_tools");
        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][0]["tools"][0]["name"], "lookup");
        assert_eq!(upstream["input"][1]["type"], "message");
        assert_eq!(upstream["input"][1]["role"], "developer");
        assert!(upstream["input"][1]["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.starts_with("You are Codex")));
        assert_eq!(upstream["reasoning"]["effort"], "max");
        assert_eq!(upstream["reasoning"]["context"], "all_turns");
        assert_eq!(upstream["parallel_tool_calls"], false);
    }

    #[test]
    fn disabled_responses_lite_uses_standard_contract_for_all_lite_models() {
        let headers = axum::http::HeaderMap::new();
        for model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "codex-auto-review"] {
            let body = Bytes::from(
                json!({
                    "model": model,
                    "input": [
                        {
                            "type": "additional_tools",
                            "role": "developer",
                            "tools": [{
                                "type": "function",
                                "name": "lookup",
                                "description": "look something up",
                                "parameters": {"type": "object", "properties": {}}
                            }]
                        },
                        {
                            "type": "message",
                            "role": "developer",
                            "content": [{
                                "type": "input_text",
                                "text": "client supplied reserved instructions"
                            }]
                        },
                        {"role": "user", "content": "hello"}
                    ],
                    "parallel_tool_calls": true,
                    "stream": true
                })
                .to_string(),
            );

            let prepared = prepare_gateway_request_from_bytes_with_policy(
                "/v1/responses",
                "",
                Method::POST,
                &headers,
                body,
                1024 * 1024,
                CodexRequestPolicy {
                    strip_encrypted_content: false,
                    reasoning_effort: None,
                    reasoning_mode: llm_access_core::store::KeyReasoningMode::Force,
                    client_version: "0.146.0",
                    responses_lite_enabled: false,
                },
            )
            .expect("disabled Lite must use the standard Responses contract");
            let upstream: serde_json::Value =
                serde_json::from_slice(&prepared.request_body).expect("upstream body json");

            assert!(!prepared.use_responses_lite, "model={model}");
            assert_eq!(upstream["model"], model);
            assert_eq!(upstream["tools"][0]["name"], "lookup");
            assert_eq!(upstream["instructions"].as_str(), Some(model_instructions(model).as_str()));
            assert!(upstream["input"]
                .as_array()
                .is_some_and(|input| input.iter().all(|item| item["type"] != "additional_tools")));
            assert_eq!(upstream["parallel_tool_calls"], true);
            assert!(upstream["reasoning"].get("effort").is_some());
            assert!(upstream["reasoning"].get("context").is_none());
        }
    }

    #[test]
    fn enabled_responses_lite_uses_lite_contract_for_all_lite_models() {
        let headers = axum::http::HeaderMap::new();
        for model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra", "codex-auto-review"] {
            let prepared = prepare_gateway_request_from_bytes_with_policy(
                "/v1/responses",
                "",
                Method::POST,
                &headers,
                Bytes::from(
                    json!({
                        "model": model,
                        "instructions": "client supplied instructions",
                        "input": [{"role": "user", "content": "hello"}],
                        "parallel_tool_calls": true,
                        "stream": true
                    })
                    .to_string(),
                ),
                1024 * 1024,
                CodexRequestPolicy {
                    strip_encrypted_content: false,
                    reasoning_effort: None,
                    reasoning_mode: llm_access_core::store::KeyReasoningMode::Force,
                    client_version: "0.146.0",
                    responses_lite_enabled: true,
                },
            )
            .expect("enabled Lite must follow the trusted model profile");
            let upstream: serde_json::Value =
                serde_json::from_slice(&prepared.request_body).expect("upstream body json");

            assert!(prepared.use_responses_lite, "model={model}");
            assert_eq!(upstream["input"][0]["type"], "additional_tools");
            assert_eq!(upstream["input"][1]["content"][0]["text"], model_instructions(model));
            assert_eq!(upstream.get("instructions"), None);
            assert_eq!(upstream["parallel_tool_calls"], false);
        }
    }

    #[tokio::test]
    async fn prepare_native_luna_replaces_reserved_lite_instruction_with_model_base() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-luna",
                "input": [
                    {"type": "additional_tools", "role": "developer", "tools": []},
                    {
                        "type": "message",
                        "role": "developer",
                        "content": [{"type": "input_text", "text": "official instructions"}]
                    },
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello"}]
                    }
                ],
                "reasoning": {"effort": "max", "context": "all_turns"},
                "tool_choice": "auto",
                "parallel_tool_calls": false,
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("official Luna request should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        let additional_tools_count = upstream["input"]
            .as_array()
            .expect("input array")
            .iter()
            .filter(|item| item["type"] == "additional_tools")
            .count();

        assert!(prepared.use_responses_lite);
        assert_eq!(additional_tools_count, 1);
        assert_eq!(upstream["input"][1]["content"][0]["text"], model_instructions("gpt-5.6-luna"));
        assert_eq!(upstream.get("instructions"), None);
        assert_eq!(upstream.get("tools"), None);
        assert_eq!(upstream["tool_choice"], "auto");
    }

    #[test]
    fn prepare_native_luna_rejects_non_auto_tool_choice_before_lite_conversion() {
        let error = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(
                json!({
                    "model": "gpt-5.6-luna",
                    "input": [{
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello"}]
                    }],
                    "tools": [{
                        "type": "function",
                        "name": "lookup",
                        "parameters": {"type": "object", "properties": {}}
                    }],
                    "tool_choice": "required"
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.144.1",
        )
        .expect_err("Responses Lite cannot preserve required tool choice semantics");

        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error
            .message
            .contains("only supports top-level tool_choice `auto`"));
    }

    #[tokio::test]
    async fn prepare_native_luna_folds_top_level_fields_into_existing_lite_prefix() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-luna",
                "instructions": "current instructions",
                "tools": [{
                    "type": "function",
                    "name": "current_lookup",
                    "description": "Current lookup tool",
                    "parameters": {"type": "object", "properties": {}}
                }],
                "input": [
                    {
                        "type": "additional_tools",
                        "role": "developer",
                        "tools": [{
                            "type": "function",
                            "name": "stale_lookup",
                            "description": "Stale lookup tool",
                            "parameters": {"type": "object", "properties": {}}
                        }]
                    },
                    {
                        "type": "message",
                        "role": "developer",
                        "content": [{"type": "input_text", "text": "stale instructions"}]
                    },
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello"}]
                    }
                ],
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("mixed Lite representations should canonicalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        let input = upstream["input"].as_array().expect("input array");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream.get("instructions"), None);
        assert_eq!(upstream.get("tools"), None);
        assert_eq!(input[0]["type"], "additional_tools");
        assert_eq!(input[0]["tools"][0]["name"], "current_lookup");
        assert_eq!(input[0]["tools"].as_array().map(Vec::len), Some(1));
        assert_eq!(input[1]["content"][0]["text"], model_instructions("gpt-5.6-luna"));
        assert_eq!(input[2]["role"], "user");
        assert_eq!(
            input
                .iter()
                .filter(|item| item["type"] == "additional_tools")
                .count(),
            1
        );
    }

    #[test]
    fn prepare_native_luna_ignores_empty_top_level_lite_placeholders() {
        let prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(
                json!({
                    "model": "gpt-5.6-luna",
                    "instructions": "",
                    "tools": [],
                    "input": [
                        {
                            "type": "additional_tools",
                            "role": "developer",
                            "tools": [{
                                "type": "function",
                                "name": "lookup",
                                "description": "Look up a row",
                                "parameters": {"type": "object", "properties": {}}
                            }]
                        },
                        {
                            "type": "message",
                            "role": "developer",
                            "content": [{"type": "input_text", "text": "Lite instructions"}]
                        },
                        {
                            "type": "message",
                            "role": "user",
                            "content": [{"type": "input_text", "text": "hello"}]
                        }
                    ]
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.144.1",
        )
        .expect("empty top-level placeholders should not erase the Lite prefix");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream.get("instructions"), None);
        assert_eq!(upstream.get("tools"), None);
        assert_eq!(upstream["input"][0]["tools"][0]["name"], "lookup");
        assert_eq!(upstream["input"][1]["content"][0]["text"], model_instructions("gpt-5.6-luna"));
    }

    #[tokio::test]
    async fn prepare_native_terra_completes_lite_prefix_and_normalizes_nested_strict_tools() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-terra",
                "input": [
                    {
                        "type": "additional_tools",
                        "role": "developer",
                        "tools": [{
                            "type": "namespace",
                            "name": "catalog",
                            "description": "Catalog tools",
                            "tools": [{
                                "type": "function",
                                "name": "lookup",
                                "description": "Look up a row",
                                "strict": true,
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "rowId": {"type": "string"},
                                        "includeArchived": {
                                            "type": "boolean",
                                            "default": false
                                        }
                                    },
                                    "required": ["rowId"]
                                }
                            }]
                        }]
                    },
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello terra"}]
                    }
                ],
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("incomplete Terra Lite prefix should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream["input"][0]["type"], "additional_tools");
        assert_eq!(upstream["input"][1]["type"], "message");
        assert_eq!(upstream["input"][1]["role"], "developer");
        assert!(upstream["input"][1]["content"][0]["text"]
            .as_str()
            .is_some_and(|instructions| instructions.starts_with("You are Codex")));
        assert_eq!(upstream["input"][2]["role"], "user");

        let parameters = &upstream["input"][0]["tools"][0]["tools"][0]["parameters"];
        assert_eq!(parameters["required"], json!(["includeArchived", "rowId"]));
        assert_eq!(parameters["additionalProperties"], false);
        assert_eq!(parameters["properties"]["rowId"]["type"], "string");
        assert_eq!(parameters["properties"]["includeArchived"]["anyOf"][1]["type"], "null");
        assert!(parameters["properties"]["includeArchived"]["anyOf"][0]
            .get("default")
            .is_none());
    }

    #[tokio::test]
    async fn prepare_standard_model_lifts_a_lite_prefix_back_to_top_level_fields() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.5",
                "input": [
                    {
                        "type": "additional_tools",
                        "role": "developer",
                        "tools": [{
                            "type": "function",
                            "name": "lookup",
                            "description": "Look up a row",
                            "parameters": {"type": "object", "properties": {}}
                        }]
                    },
                    {
                        "type": "message",
                        "role": "developer",
                        "content": [{"type": "input_text", "text": "old Lite instructions"}]
                    },
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello standard"}]
                    }
                ],
                "reasoning": {"effort": "high", "context": "all_turns"},
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("standard model should lift a Lite transport prefix");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(!prepared.use_responses_lite);
        assert_eq!(upstream["tools"][0]["name"], "lookup");
        assert_eq!(upstream["input"][0]["role"], "user");
        assert!(upstream["input"]
            .as_array()
            .is_some_and(|input| input.iter().all(|item| item["type"] != "additional_tools")));
        assert!(upstream["instructions"]
            .as_str()
            .is_some_and(|instructions| instructions.starts_with("You are Codex")));
        assert!(upstream["reasoning"].get("context").is_none());
    }

    #[tokio::test]
    async fn prepare_native_terra_converts_legacy_lite_fields_to_input_prefix() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-terra",
                "instructions": "client supplied instructions",
                "tools": [{
                    "type": "function",
                    "name": "lookup",
                    "description": "look something up",
                    "parameters": {"type": "object", "properties": {}}
                }],
                "input": [
                    {
                        "type": "message",
                        "role": "developer",
                        "content": [{"type": "input_text", "text": "environment context"}]
                    },
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "hello terra"}]
                    }
                ],
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("legacy Terra request should normalize to Responses Lite");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream.get("instructions"), None);
        assert_eq!(upstream.get("tools"), None);
        assert_eq!(upstream["input"][0]["type"], "additional_tools");
        assert_eq!(upstream["input"][0]["role"], "developer");
        assert_eq!(upstream["input"][0]["tools"][0]["name"], "lookup");
        assert_eq!(upstream["input"][1]["role"], "developer");
        assert_eq!(upstream["input"][1]["content"][0]["text"], model_instructions("gpt-5.6-terra"));
        assert_eq!(upstream["input"][2]["content"][0]["text"], "environment context");
        assert_eq!(upstream["reasoning"]["context"], "all_turns");
        assert_eq!(upstream["parallel_tool_calls"], false);
    }

    #[tokio::test]
    async fn prepare_native_sol_synthesizes_empty_lite_prefix_for_minimal_request() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-sol",
                "input": [{"role": "user", "content": "hello sol"}],
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("minimal Sol request should normalize to Responses Lite");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream["input"][0]["type"], "additional_tools");
        assert_eq!(upstream["input"][0]["tools"], json!([]));
        assert_eq!(upstream["input"][1]["role"], "developer");
        assert!(upstream["input"][1]["content"][0]["text"]
            .as_str()
            .is_some_and(|instructions| instructions.starts_with("You are Codex")));
        assert_eq!(upstream["input"][2]["role"], "user");
        assert_eq!(upstream.get("instructions"), None);
        assert_eq!(upstream.get("tools"), None);
    }

    #[tokio::test]
    async fn prepare_native_sol_strips_namespace_from_replayed_tool_calls() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.6-sol",
                "input": [
                    {
                        "type": "function_call",
                        "call_id": "call_1",
                        "name": "lookup",
                        "namespace": "catalog",
                        "arguments": "{}"
                    },
                    {
                        "type": "function_call_output",
                        "call_id": "call_1",
                        "output": "ok"
                    },
                    {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "continue"}]
                    }
                ],
                "stream": true
            })
            .to_string(),
        );

        let prepared =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect("Sol history should normalize response-only namespace metadata");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(prepared.use_responses_lite);
        assert_eq!(upstream["input"][2]["type"], "function_call");
        assert!(upstream["input"][2].get("namespace").is_none());
        assert_eq!(upstream["input"][3]["type"], "function_call_output");
    }

    #[tokio::test]
    async fn prepare_direct_spark_rejects_hidden_upstream_model() {
        let headers = axum::http::HeaderMap::new();
        let body = Body::from(
            json!({
                "model": "gpt-5.3-codex-spark",
                "input": [{"role": "user", "content": "hello spark"}],
                "reasoning": {"effort": "high", "summary": "detailed"},
                "stream_options": {"reasoning_summary_delivery": "sequential_cutoff"},
                "stream": true
            })
            .to_string(),
        );

        let error =
            prepare_gateway_request("/v1/responses", "", Method::POST, &headers, body, 1024 * 1024)
                .await
                .expect_err("hidden upstream-only model must not be accepted directly");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert!(error.message.contains("unsupported Codex model"));
    }

    #[test]
    fn prepare_luna_rejects_runtime_older_than_model_minimum() {
        let headers = axum::http::HeaderMap::new();
        let body = Bytes::from(
            json!({
                "model": "gpt-5.6-luna",
                "messages": [{"role": "user", "content": "hello"}]
            })
            .to_string(),
        );

        let err = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            body,
            1024 * 1024,
            "0.142.0",
        )
        .expect_err("old runtime must reject Luna before upstream dispatch");

        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("0.144.0"));
    }

    #[tokio::test]
    async fn prepare_luna_rejects_ultra_but_sol_maps_it_to_wire_max() {
        let headers = axum::http::HeaderMap::new();
        let luna = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            Body::from(
                json!({
                    "model": "gpt-5.6-luna",
                    "messages": [{"role": "user", "content": "hello"}],
                    "reasoning_effort": "ultra"
                })
                .to_string(),
            ),
            1024 * 1024,
        )
        .await
        .expect_err("Luna does not declare ultra");
        assert_eq!(luna.status, StatusCode::BAD_REQUEST);

        let sol = prepare_gateway_request(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            Body::from(
                json!({
                    "model": "gpt-5.6-sol",
                    "messages": [{"role": "user", "content": "hello"}],
                    "reasoning_effort": "ultra"
                })
                .to_string(),
            ),
            1024 * 1024,
        )
        .await
        .expect("Sol declares ultra");
        let upstream: serde_json::Value =
            serde_json::from_slice(&sol.request_body).expect("upstream body json");

        assert_eq!(upstream["reasoning"]["effort"], "max");
        assert_eq!(upstream["reasoning"]["context"], "all_turns");
    }

    #[test]
    fn luna_reasoning_contract_is_identical_across_public_prompt_surfaces() {
        let headers = axum::http::HeaderMap::new();
        let cases = [
            (None, true, "high"),
            (Some("minimal"), false, ""),
            (Some("low"), true, "low"),
            (Some("medium"), true, "medium"),
            (Some("high"), true, "high"),
            (Some("xhigh"), true, "xhigh"),
            (Some("extra_high"), true, "xhigh"),
            (Some("max"), true, "max"),
            (Some("ultra"), false, ""),
            (Some("future"), false, ""),
        ];

        for path in
            ["/v1/chat/completions", "/v1/messages", "/v1/responses", "/v1/responses/compact"]
        {
            for (effort, should_accept, expected_wire_effort) in cases {
                let mut body = match path {
                    "/v1/chat/completions" => json!({
                        "model": "gpt-5.6-luna",
                        "messages": [{"role": "user", "content": "hello"}],
                    }),
                    "/v1/messages" => json!({
                        "model": "gpt-5.6-luna",
                        "messages": [{"role": "user", "content": "hello"}],
                    }),
                    _ => json!({
                        "model": "gpt-5.6-luna",
                        "input": [
                            {"type": "additional_tools", "role": "developer", "tools": []},
                            {
                                "type": "message",
                                "role": "user",
                                "content": [{"type": "input_text", "text": "hello"}]
                            }
                        ],
                    }),
                };
                if let Some(effort) = effort {
                    match path {
                        "/v1/chat/completions" => body["reasoning_effort"] = json!(effort),
                        "/v1/messages" => body["output_config"] = json!({"effort": effort}),
                        _ => body["reasoning"] = json!({"effort": effort}),
                    }
                }

                let result = prepare_gateway_request_from_bytes_for_client_version(
                    path,
                    "",
                    Method::POST,
                    &headers,
                    Bytes::from(body.to_string()),
                    1024 * 1024,
                    "0.144.1",
                );
                if !should_accept {
                    let error = result.expect_err("unsupported effort must be rejected");
                    assert_eq!(
                        error.status,
                        StatusCode::BAD_REQUEST,
                        "path={path} effort={effort:?}"
                    );
                    continue;
                }

                let prepared = result.unwrap_or_else(|error| {
                    panic!("path={path} effort={effort:?} failed: {}", error.message)
                });
                let upstream: serde_json::Value =
                    serde_json::from_slice(&prepared.request_body).expect("upstream body json");
                assert!(prepared.use_responses_lite, "path={path} effort={effort:?}");
                assert_eq!(upstream["input"][0]["type"], "additional_tools");
                assert_eq!(upstream["reasoning"]["effort"], expected_wire_effort);
                assert_eq!(upstream["reasoning"]["context"], "all_turns");
                assert_eq!(upstream["parallel_tool_calls"], false);
            }
        }
    }

    #[test]
    fn missing_reasoning_effort_defaults_to_high_for_every_model_surface() {
        let headers = axum::http::HeaderMap::new();
        let models = [
            "gpt-5.6-sol",
            "gpt-5.6-terra",
            "gpt-5.6-luna",
            "gpt-5.5",
            "gpt-6.1-sol",
            "gpt-6-astra",
            "codex-auto-review",
        ];
        let paths =
            ["/v1/chat/completions", "/v1/messages", "/v1/responses", "/v1/responses/compact"];

        for model in models {
            for path in paths {
                for empty_reasoning in [false, true] {
                    let mut body = match path {
                        "/v1/chat/completions" | "/v1/messages" => json!({
                            "model": model,
                            "messages": [{"role": "user", "content": "hello"}],
                        }),
                        _ => json!({
                            "model": model,
                            "input": [{
                                "type": "message",
                                "role": "user",
                                "content": [{"type": "input_text", "text": "hello"}]
                            }],
                        }),
                    };
                    if empty_reasoning {
                        body["reasoning"] = json!({});
                    }

                    let prepared = prepare_gateway_request_from_bytes_for_client_version(
                        path,
                        "",
                        Method::POST,
                        &headers,
                        Bytes::from(body.to_string()),
                        1024 * 1024,
                        llm_access_core::store::DEFAULT_CODEX_CLIENT_VERSION,
                    )
                    .unwrap_or_else(|error| {
                        panic!(
                            "model={model} path={path} empty_reasoning={empty_reasoning}: {}",
                            error.message
                        )
                    });
                    let upstream: serde_json::Value =
                        serde_json::from_slice(&prepared.request_body).expect("upstream body json");
                    assert_eq!(
                        upstream["reasoning"]["effort"], "high",
                        "model={model} path={path} empty_reasoning={empty_reasoning}"
                    );
                }
            }
        }
    }

    #[test]
    fn standard_model_preserves_legacy_max_alias_as_xhigh() {
        let prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(
                json!({
                    "model": "gpt-5.5",
                    "messages": [{"role": "user", "content": "hello"}],
                    "reasoning_effort": "max",
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.144.1",
        )
        .expect("legacy max alias should remain accepted");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert!(!prepared.use_responses_lite);
        assert_eq!(upstream["reasoning"]["effort"], "xhigh");
    }

    #[test]
    fn native_responses_preserves_only_known_reasoning_summary_delivery() {
        let headers = axum::http::HeaderMap::new();
        let request = |delivery: &str| {
            prepare_gateway_request_from_bytes_for_client_version(
                "/v1/responses",
                "",
                Method::POST,
                &headers,
                Bytes::from(
                    json!({
                        "model": "gpt-5.5",
                        "input": [{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}],
                        "stream_options": {"reasoning_summary_delivery": delivery},
                    })
                    .to_string(),
                ),
                1024 * 1024,
                "0.146.0",
            )
        };

        let prepared = request("sequential_cutoff").expect("known stream option should pass");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");
        assert_eq!(upstream["stream_options"]["reasoning_summary_delivery"], "sequential_cutoff");

        let error = request("parallel").expect_err("unknown stream option must be rejected");
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn native_luna_strips_image_detail_from_lite_input() {
        let prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(
                json!({
                    "model": "gpt-5.6-luna",
                    "input": [
                        {"type": "additional_tools", "role": "developer", "tools": []},
                        {
                            "type": "message",
                            "role": "user",
                            "content": [{
                                "type": "input_image",
                                "image_url": "data:image/png;base64,AA==",
                                "detail": "high"
                            }]
                        }
                    ],
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.144.1",
        )
        .expect("official Luna image request should normalize");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(upstream["input"][1]["content"][0].get("detail"), None);
    }

    #[test]
    fn code_mode_search_is_an_explicit_json_passthrough() {
        let body = json!({
            "id": "search-session",
            "model": "gpt-5.6-luna",
            "commands": {"search_query": [{"q": "Responses Lite"}]},
            "settings": {"allowed_callers": ["direct"]},
        });
        let prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/alpha/search",
            "",
            Method::POST,
            &axum::http::HeaderMap::new(),
            Bytes::from(body.to_string()),
            1024 * 1024,
            "0.144.1",
        )
        .expect("code-mode search should pass through");
        let upstream: serde_json::Value =
            serde_json::from_slice(&prepared.request_body).expect("upstream body json");

        assert_eq!(prepared.upstream_path, "/v1/alpha/search");
        assert_eq!(upstream, body);
    }

    #[test]
    fn usage_pre_subtraction_candidate_requires_missing_or_substantially_different_prompt() {
        let missing = json!({"model": "gpt-5.5", "input": "hello"});
        assert!(is_codex_usage_pre_subtraction_candidate(
            "/v1/responses",
            missing.to_string().as_bytes(),
            Some("gpt-5.5"),
        ));
        assert!(is_codex_usage_pre_subtraction_candidate(
            "/v1/responses",
            missing.to_string().as_bytes(),
            Some("unknown-codex-model"),
        ));

        let builtin = model_instructions("gpt-5.5");
        let comparable = json!({"model": "gpt-5.5", "instructions": builtin});
        assert!(!is_codex_usage_pre_subtraction_candidate(
            "/v1/responses",
            comparable.to_string().as_bytes(),
            Some("gpt-5.5"),
        ));

        let short = json!({"model": "gpt-5.5", "instructions": "be concise"});
        assert!(is_codex_usage_pre_subtraction_candidate(
            "/v1/responses",
            short.to_string().as_bytes(),
            Some("gpt-5.5"),
        ));
    }
}
