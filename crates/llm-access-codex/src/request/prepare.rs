//! Request body intake: read, size-guard, decode, and drive normalization.


use std::{
    collections::BTreeMap,
    io::{Cursor, Read},
};

#[cfg(test)]
use axum::body::{to_bytes, Body};
use axum::{
    body::Bytes,
    http::{header, Method},
};
use http::HeaderMap;
use llm_access_core::store::DEFAULT_CODEX_CLIENT_VERSION;
use serde_json::{Map, Value};

use super::{
    chat_completions::adapt_openai_chat_completions_request,
    endpoint_contract::validate_native_endpoint_contract,
    extract_non_empty_string,
    identity::{resolve_codex_request_identity, CodexRequestIdentity},
    last_message::extract_last_message_content_from_value,
    native_responses::{
        align_responses_lite_prefix_item_ids, apply_codex_model_transport_profile,
        normalize_input_replay_items, normalize_native_responses_request,
        set_codex_default_instructions, strip_responses_input_item_namespaces,
        validate_native_responses_contract, validate_native_responses_request,
        validate_responses_context_window, validate_responses_media_urls,
        validate_responses_websocket_request,
    },
    normalization::{
        filter_responses_request_fields, normalize_codex_public_model, normalize_responses_request,
        rewrite_responses_path, validate_responses_prompt_source, validate_responses_request,
        validate_responses_stream_options,
    },
    path::{
        is_models_path, is_responses_inference_path, is_supported_codex_post_path,
        CodexGuardianRole, CODEX_GUARDIAN_HEADER,
    },
    policy::{normalize_gpt53_codex_spark_request, resolve_billable_multiplier},
    tools::normalize_responses_tool_schemas,
};
use crate::{
    anthropic_messages::adapt_anthropic_messages_request,
    conversation_normalizer::repair_responses_request,
    error::{
        bad_request, bad_request_with_detail, internal_error, method_not_allowed,
        CodexGatewayResult,
    },
    models::{codex_model_is_version_compatible, codex_model_transport_profile},
    types::{GatewayResponseAdapter, PreparedGatewayRequest},
};

const CODEX_HTTP_REQUEST_COMPRESSION_LEVEL: i32 = 3;

/// Finalize Lite prefix IDs after account identity projection. A child thread
/// has its own prefix namespace even when it shares a root and prompt cache.
pub fn align_responses_lite_prefix_ids(prepared: &mut PreparedGatewayRequest) -> bool {
    if !prepared.use_responses_lite {
        return false;
    }
    let Some(thread_id) = prepared
        .upstream_identity_headers
        .as_ref()
        .and_then(|headers| headers.get("thread-id"))
        .and_then(|value| value.to_str().ok())
        .or(prepared.affinity_thread_id.as_deref())
        // Compatibility adapters without an explicit thread use their
        // resolved execution session as the only available thread identity.
        .or(prepared.upstream_session_id.as_deref())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    let Ok(mut value) = serde_json::from_slice::<Value>(&prepared.request_body) else {
        return false;
    };
    let Some(root) = value.as_object_mut() else {
        return false;
    };
    if !align_responses_lite_prefix_item_ids(root, thread_id) {
        return false;
    }
    let Ok(request_body) = serde_json::to_vec(&value) else {
        return false;
    };
    prepared.request_body = request_body.into();
    true
}

/// Return the number of text characters contained in a prompt-like JSON
/// value. Character count is intentionally used here instead of tokenizing;
/// this is only the conservative eligibility check for the fixed allowance.
fn prompt_text_chars(value: &Value) -> usize {
    match value {
        Value::String(text) => text.chars().count(),
        Value::Array(items) => items.iter().map(prompt_text_chars).sum(),
        Value::Object(object) => object
            .get("text")
            .or_else(|| object.get("content"))
            .map(prompt_text_chars)
            .unwrap_or(0),
        _ => 0,
    }
}

fn prompt_chars_from_messages(messages: &Value) -> Option<usize> {
    let items = messages.as_array()?;
    let mut found = false;
    let mut chars = 0usize;
    for item in items {
        let Some(object) = item.as_object() else {
            continue;
        };
        let role = object.get("role").and_then(Value::as_str);
        if matches!(role, Some("system" | "developer")) {
            found = true;
            if let Some(content) = object.get("content") {
                chars = chars.saturating_add(prompt_text_chars(content));
            }
        }
    }
    found.then_some(chars)
}

fn client_system_prompt_chars(gateway_path: &str, root: &Map<String, Value>) -> Option<usize> {
    match gateway_path {
        "/v1/chat/completions" => prompt_chars_from_messages(root.get("messages")?),
        "/v1/messages" => root.get("system").map(prompt_text_chars),
        "/v1/responses" | "/v1/responses/compact" => {
            let mut found = false;
            let mut chars = 0usize;
            if let Some(instructions) = root.get("instructions") {
                found = true;
                chars = chars.saturating_add(prompt_text_chars(instructions));
            }
            if let Some(input) = root.get("input") {
                if let Some(input_chars) = prompt_chars_from_messages(input) {
                    found = true;
                    chars = chars.saturating_add(input_chars);
                }
            }
            found.then_some(chars)
        },
        _ => None,
    }
}

/// Decide whether a Codex request is eligible for the fixed usage allowance.
/// A missing prompt is eligible; a supplied prompt must be substantially
/// different from the managed prompt (outside the 0.5x–2x size band).
pub fn is_codex_usage_pre_subtraction_candidate(
    gateway_path: &str,
    body: &[u8],
    model: Option<&str>,
) -> bool {
    // These requests preserve client instructions, so no managed-prompt
    // allowance is applicable.
    if (is_responses_inference_path(gateway_path) && gateway_path != "/v1/responses")
        || model == Some("gpt-reserve")
    {
        return false;
    }
    let Some(Value::Object(root)) = serde_json::from_slice::<Value>(body).ok() else {
        return false;
    };
    let Some(client_chars) = client_system_prompt_chars(gateway_path, &root) else {
        // The allowance is specifically for requests without a client-owned
        // system/developer prompt. This remains true even when an unknown
        // model has no transport profile to compare against.
        return true;
    };
    let model = model
        .filter(|model| !model.trim().is_empty())
        .unwrap_or(super::DEFAULT_PUBLIC_GPT_MODEL_ID);
    let Ok(Some(profile)) = codex_model_transport_profile(model) else {
        return false;
    };
    let builtin_chars = profile.base_instructions.chars().count();
    client_chars.saturating_mul(2) < builtin_chars || builtin_chars.saturating_mul(2) < client_chars
}

/// Server and per-key policy that controls the Codex upstream wire contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodexRequestPolicy<'a> {
    /// Explicit per-key removal of opaque encrypted replay context.
    pub strip_encrypted_content: bool,
    /// Authenticated key effort, when called by the gateway.
    pub reasoning_effort: Option<llm_access_core::store::KeyReasoningEffort>,
    /// How the key effort interacts with explicit client settings.
    pub reasoning_mode: llm_access_core::store::KeyReasoningMode,
    /// Effective server-owned Codex client version.
    pub client_version: &'a str,
    /// Whether trusted model profiles may activate Responses Lite.
    pub responses_lite_enabled: bool,
}

impl<'a> CodexRequestPolicy<'a> {
    /// Build the backward-compatible default policy for one client version.
    pub const fn new(client_version: &'a str) -> Self {
        Self {
            client_version,
            reasoning_effort: None,
            reasoning_mode: llm_access_core::store::KeyReasoningMode::Force,
            responses_lite_enabled: true,
            strip_encrypted_content: false,
        }
    }
}

/// Final HTTP body bytes and transport encoding for one Codex request.
///
/// The normalized [`PreparedGatewayRequest`] remains plain JSON so routing,
/// retries, diagnostics, and usage capture all operate on the logical payload.
/// This separate value is prepared once per send attempt and may be reused by
/// transport retries without recompressing or changing the logical request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexHttpRequestBody {
    /// Exact bytes sent on the wire.
    pub bytes: Bytes,
    /// HTTP `Content-Encoding`, when the wire bytes are encoded.
    pub content_encoding: Option<&'static str>,
}

/// Prepare the current Codex HTTP wire body.
///
/// Codex CLI enables zstd level 3 for authenticated `/responses` requests.
/// Compaction and non-Responses endpoints retain their original body because
/// their upstream clients do not opt into request compression.
pub fn prepare_codex_http_request_body(
    prepared: &PreparedGatewayRequest,
) -> CodexGatewayResult<CodexHttpRequestBody> {
    let is_responses_post = prepared.method == Method::POST
        && is_responses_inference_path(&prepared.upstream_path)
        && !prepared.request_body.is_empty();
    if !is_responses_post {
        return Ok(CodexHttpRequestBody {
            bytes: prepared.request_body.clone(),
            content_encoding: None,
        });
    }

    let bytes = zstd::stream::encode_all(
        Cursor::new(prepared.request_body.as_ref()),
        CODEX_HTTP_REQUEST_COMPRESSION_LEVEL,
    )
    .map_err(|err| internal_error("Failed to compress Codex request body", err))?;
    Ok(CodexHttpRequestBody {
        bytes: Bytes::from(bytes),
        content_encoding: Some("zstd"),
    })
}

/// Normalize an incoming OpenAI-compatible request into the upstream Codex
/// shape.
///
/// `max_request_body_bytes` caps the body read to prevent oversized payloads
/// from exhausting backend memory.
#[cfg(test)]
pub async fn prepare_gateway_request(
    gateway_path: &str,
    query: &str,
    method: Method,
    headers: &HeaderMap,
    body: Body,
    max_request_body_bytes: usize,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    let body = read_gateway_request_body(body, max_request_body_bytes).await?;
    prepare_gateway_request_from_bytes(
        gateway_path,
        query,
        method,
        headers,
        body,
        max_request_body_bytes,
    )
}
/// Read an Axum request body with the configured gateway byte limit.
#[cfg(test)]
pub async fn read_gateway_request_body(
    body: Body,
    max_request_body_bytes: usize,
) -> CodexGatewayResult<Bytes> {
    to_bytes(body, max_request_body_bytes)
        .await
        .map_err(|err| internal_error("Failed to read llm gateway request body", err))
}
/// Normalize an already-buffered OpenAI-compatible request body.
pub fn prepare_gateway_request_from_bytes(
    gateway_path: &str,
    query: &str,
    method: Method,
    headers: &HeaderMap,
    body: Bytes,
    max_request_body_bytes: usize,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    prepare_gateway_request_from_bytes_for_client_version(
        gateway_path,
        query,
        method,
        headers,
        body,
        max_request_body_bytes,
        DEFAULT_CODEX_CLIENT_VERSION,
    )
}

/// Normalize a request using the effective server-owned Codex client version.
pub fn prepare_gateway_request_from_bytes_for_client_version(
    gateway_path: &str,
    query: &str,
    method: Method,
    headers: &HeaderMap,
    body: Bytes,
    max_request_body_bytes: usize,
    codex_client_version: &str,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    prepare_gateway_request_from_bytes_with_policy(
        gateway_path,
        query,
        method,
        headers,
        body,
        max_request_body_bytes,
        CodexRequestPolicy::new(codex_client_version),
    )
}

/// Normalize a request with the effective server version and per-key features.
pub fn prepare_gateway_request_from_bytes_with_policy(
    gateway_path: &str,
    query: &str,
    method: Method,
    headers: &HeaderMap,
    body: Bytes,
    max_request_body_bytes: usize,
    policy: CodexRequestPolicy<'_>,
) -> CodexGatewayResult<PreparedGatewayRequest> {
    let allows_get = is_models_path(gateway_path);
    let allows_post = is_supported_codex_post_path(gateway_path);
    let method_allowed =
        (method == Method::GET && allows_get) || (method == Method::POST && allows_post);
    if !method_allowed {
        return Err(method_not_allowed(
            "Unsupported method for the requested llm gateway endpoint",
        ));
    }
    // Current Codex retired the per-role Guardian endpoints: both roles share
    // `/responses` and are identified by `x-codex-guardian`. The gateway still
    // accepts the legacy paths from older clients and maps them to a role.
    let inference_path = gateway_path;
    let guardian_role = resolve_guardian_role(gateway_path, headers)?;
    let guardian = guardian_role.is_some();
    let gateway_path = if guardian { "/v1/responses" } else { gateway_path };
    let body = decode_gateway_request_body(headers, body, max_request_body_bytes)?;
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("application/json")
        .to_string();
    let is_json_content = content_type
        .to_ascii_lowercase()
        .starts_with("application/json");
    let mut json_value = if is_json_content && !body.is_empty() {
        serde_json::from_slice::<Value>(&body)
            .map(Some)
            .map_err(|err| bad_request_with_detail("Invalid JSON body", err))?
    } else {
        None
    };
    if let Some(root) = json_value.as_mut().and_then(Value::as_object_mut) {
        normalize_provider_replay(root)?;
    }
    if guardian_role.is_some_and(CodexGuardianRole::suppresses_tier_and_routing) {
        if let Some(root) = json_value.as_mut().and_then(Value::as_object_mut) {
            root.remove("service_tier");
        }
    }
    let is_model_endpoint = matches!(
        gateway_path,
        "/v1/chat/completions"
            | "/v1/messages"
            | "/v1/responses"
            | "/v1/responses/compact"
            | "/v1/alpha/search"
            | "/v1/memories/trace_summarize"
    );
    if is_model_endpoint && !json_value.as_ref().is_some_and(Value::is_object) {
        return Err(bad_request("Codex request requires a JSON object body"));
    }
    let model = json_value
        .as_ref()
        .and_then(|value| value.get("model"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string);
    let profile_model = model
        .as_deref()
        .filter(|model| model.starts_with("gpt-") || *model == "codex-auto-review")
        .unwrap_or(super::DEFAULT_PUBLIC_GPT_MODEL_ID);
    let trusted_model_profile = codex_model_transport_profile(profile_model)
        .map_err(|err| internal_error("Failed to load Codex model transport profiles", err))?;
    let trusted_model_profile = trusted_model_profile.as_deref();
    let reserve = profile_model == "gpt-reserve";
    if reserve && !is_responses_prompt_path(gateway_path) {
        return Err(bad_request(
            "gpt-reserve requires native Responses input with client-provided model settings",
        ));
    }
    if is_model_endpoint && model.is_none() {
        return Err(bad_request("Codex request requires a non-empty string `model`"));
    }
    if is_model_endpoint && trusted_model_profile.is_none() && !reserve {
        return Err(bad_request(&format!("unsupported Codex model `{profile_model}`")));
    }
    if let Some(profile) = trusted_model_profile {
        if !codex_model_is_version_compatible(profile, policy.client_version) {
            return Err(bad_request(&format!(
                "model `{}` requires Codex client version {} or newer",
                profile.slug, profile.minimal_client_version
            )));
        }
    }
    let last_message_content = json_value
        .as_ref()
        .and_then(extract_last_message_content_from_value);
    let billable_multiplier =
        if matches!(gateway_path, "/v1/chat/completions" | "/v1/responses" | "/v1/messages") {
            resolve_billable_multiplier(json_value.as_ref())
        } else {
            1
        };
    let original_wants_stream = json_value
        .as_ref()
        .and_then(|value| value.get("stream"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let original_path = format!("{inference_path}{query}");
    let mut force_upstream_stream = false;
    let mut response_adapter = GatewayResponseAdapter::Responses;
    // Guardian keeps its client-facing path for usage attribution while the
    // upstream request goes to `/responses` with the role header.
    let mut upstream_path =
        if guardian { format!("/v1/responses{query}") } else { original_path.clone() };
    let mut thread_anchor = None;
    let mut tool_name_restore_map = BTreeMap::new();

    // Resolve the authenticated key policy before adapters inject model defaults
    // or validate client effort. Force mode may replace unsupported client values.
    if let (Some(effort), Some(value)) = (policy.reasoning_effort, json_value.as_mut()) {
        if matches!(gateway_path, "/v1/chat/completions" | "/v1/messages" | "/v1/responses") {
            policy
                .reasoning_mode
                .apply(effort, value, gateway_path == "/v1/messages");
        }
    }

    if gateway_path == "/v1/chat/completions" {
        let Some(Value::Object(root)) = json_value.as_mut() else {
            return Err(bad_request("chat.completions requires a JSON object body"));
        };
        let (mut adapted, restore_map) = adapt_openai_chat_completions_request(root)?;
        tool_name_restore_map = restore_map;
        response_adapter = GatewayResponseAdapter::ChatCompletions;
        upstream_path = rewrite_responses_path(gateway_path, query);
        if let Some(prompt_cache_key) = extract_non_empty_string(adapted.get("prompt_cache_key")) {
            thread_anchor = Some(prompt_cache_key.to_string());
        }
        normalize_responses_request("/v1/responses", &mut adapted, thread_anchor.as_deref());
        repair_responses_request(&mut adapted)?;
        filter_responses_request_fields("/v1/responses", &mut adapted);
        if !original_wants_stream {
            adapted.insert("stream".to_string(), Value::Bool(true));
            force_upstream_stream = true;
        }
        json_value = Some(Value::Object(adapted));
    } else if gateway_path == "/v1/messages" {
        let Some(Value::Object(root)) = json_value.as_mut() else {
            return Err(bad_request("messages requires a JSON object body"));
        };
        let (mut adapted, restore_map) = adapt_anthropic_messages_request(root)?;
        tool_name_restore_map = restore_map;
        response_adapter = GatewayResponseAdapter::AnthropicMessages;
        upstream_path = "/v1/responses".to_string();
        if let Some(prompt_cache_key) = extract_non_empty_string(adapted.get("prompt_cache_key")) {
            thread_anchor = Some(prompt_cache_key.to_string());
        }
        normalize_responses_request("/v1/responses", &mut adapted, thread_anchor.as_deref());
        repair_responses_request(&mut adapted)?;
        filter_responses_request_fields("/v1/responses", &mut adapted);
        if !original_wants_stream {
            adapted.insert("stream".to_string(), Value::Bool(true));
            force_upstream_stream = true;
        }
        json_value = Some(Value::Object(adapted));
    } else if is_responses_prompt_path(gateway_path) {
        response_adapter = GatewayResponseAdapter::Responses;
        if let Some(Value::Object(root)) = json_value.as_mut() {
            if policy.strip_encrypted_content {
                super::encrypted_history::strip_encrypted_history(root);
            }
            validate_native_responses_contract(gateway_path, root)?;
            if let Some(prompt_cache_key) = extract_non_empty_string(root.get("prompt_cache_key")) {
                thread_anchor = Some(prompt_cache_key.to_string());
            }
            if !guardian
                && !reserve
                && !(policy.responses_lite_enabled
                    && trusted_model_profile.is_some_and(|profile| profile.use_responses_lite))
            {
                set_codex_default_instructions(root);
            }
            normalize_native_responses_request(gateway_path, root)?;
            if gateway_path == "/v1/responses" && !original_wants_stream {
                root.insert("stream".to_string(), Value::Bool(true));
                force_upstream_stream = true;
            }
        }
    }

    validate_native_endpoint_contract(gateway_path, headers, body.as_ref(), json_value.as_ref())?;

    let resolves_codex_session = matches!(gateway_path, "/v1/chat/completions" | "/v1/messages")
        || is_responses_prompt_path(gateway_path);
    if resolves_codex_session {
        if let Some(Value::Object(root)) = json_value.as_mut() {
            strip_responses_input_item_namespaces(root);
        }
    }

    let identity = if resolves_codex_session {
        resolve_codex_request_identity(headers, json_value.as_ref())?
    } else {
        CodexRequestIdentity::default()
    };
    let resolved_session = identity.session;

    let mut use_responses_lite = false;
    if matches!(gateway_path, "/v1/chat/completions" | "/v1/messages")
        || is_responses_prompt_path(gateway_path)
    {
        let normalized_path = if matches!(gateway_path, "/v1/chat/completions" | "/v1/messages") {
            "/v1/responses"
        } else {
            gateway_path
        };
        let Some(Value::Object(root)) = json_value.as_mut() else {
            return Err(bad_request("responses request requires a JSON object body"));
        };
        // Native Responses history was already cleaned before validation.
        if policy.strip_encrypted_content
            && matches!(gateway_path, "/v1/chat/completions" | "/v1/messages")
        {
            super::encrypted_history::strip_encrypted_history(root);
        }
        validate_responses_prompt_source(normalized_path, root)?;
        use_responses_lite = apply_codex_model_transport_profile(
            normalized_path,
            root,
            trusted_model_profile,
            policy.responses_lite_enabled,
            matches!(gateway_path, "/v1/chat/completions" | "/v1/messages"),
            guardian,
        )?;
        normalize_gpt53_codex_spark_request(root);
        normalize_responses_tool_schemas(root)?;
        validate_responses_stream_options(root)?;
        validate_native_responses_request(normalized_path, root)?;
        validate_responses_media_urls(root)?;
        validate_responses_context_window(root, trusted_model_profile)?;
        if matches!(gateway_path, "/v1/chat/completions" | "/v1/messages") {
            validate_responses_request(normalized_path, root)?;
        }
    }

    let retain_client_body = resolves_codex_session;
    let client_request_body = retain_client_body.then(|| body.clone());
    let request_body = match json_value {
        Some(value) => Bytes::from(
            serde_json::to_vec(&value)
                .map_err(|err| internal_error("Failed to encode gateway request body", err))?,
        ),
        None => body,
    };

    let (request_body, model) = normalize_codex_public_model(request_body, model)?;

    Ok(PreparedGatewayRequest {
        original_path,
        upstream_path,
        method,
        client_request_body,
        request_body,
        model,
        client_visible_model: None,
        wants_stream: original_wants_stream,
        force_upstream_stream,
        content_type,
        response_adapter,
        use_responses_lite,
        thread_anchor,
        resolved_session_id: resolved_session.as_ref().map(|session| session.id.clone()),
        resolved_session_source: resolved_session.as_ref().map(|session| session.source),
        upstream_session_id: resolved_session.as_ref().map(|session| session.id.clone()),
        upstream_identity_headers: None,
        strip_account_bound_turn_state: false,
        account_identity_restore_map: Default::default(),
        forked_from_thread_id: identity.forked_from_thread_id,
        affinity_thread_id: identity.thread_id,
        affinity_parent_thread_id: identity.parent_thread_id,
        tool_name_restore_map,
        billable_multiplier,
        last_message_content,
        guardian_role,
    })
}

/// Normalize one Codex Responses WebSocket `response.create` frame.
///
/// The official client derives this frame from the same model profile and
/// Responses request builder as HTTP. Keeping that decision here prevents the
/// WebSocket transport from drifting into a second model/Lite policy.
pub fn prepare_responses_websocket_request(
    value: &mut Value,
    policy: CodexRequestPolicy<'_>,
) -> CodexGatewayResult<bool> {
    prepare_responses_websocket_request_for_role(value, policy, None)
}

/// Normalize a Responses or Guardian `response.create` frame.
///
/// Current Codex carries the Guardian role in the handshake's
/// `x-codex-guardian` header rather than the WebSocket path, so the caller
/// resolves the role and passes it here.
pub fn prepare_responses_websocket_request_for_role(
    value: &mut Value,
    policy: CodexRequestPolicy<'_>,
    guardian_role: Option<CodexGuardianRole>,
) -> CodexGatewayResult<bool> {
    let guardian = guardian_role.is_some();
    if let Some(root) = value.as_object_mut() {
        normalize_provider_replay(root)?;
    }
    validate_responses_websocket_request(value, policy.client_version)?;
    if let Some(effort) = policy.reasoning_effort {
        policy.reasoning_mode.apply(effort, value, false);
    }
    let root = value
        .as_object_mut()
        .expect("validated responses websocket frame must be an object");
    let model = extract_non_empty_string(root.get("model"))
        .expect("validated responses websocket frame must contain a model");
    let reserve = model == "gpt-reserve";
    let trusted_model_profile = codex_model_transport_profile(model)
        .map_err(|err| internal_error("Failed to load Codex model transport profiles", err))?;
    let trusted_model_profile = trusted_model_profile.as_deref();
    if !guardian
        && !reserve
        && !(policy.responses_lite_enabled
            && trusted_model_profile.is_some_and(|profile| profile.use_responses_lite))
    {
        set_codex_default_instructions(root);
    }
    if guardian_role.is_some_and(CodexGuardianRole::suppresses_tier_and_routing) {
        root.remove("service_tier");
    }
    strip_responses_input_item_namespaces(root);
    if policy.strip_encrypted_content {
        super::encrypted_history::strip_encrypted_history(root);
    }
    normalize_input_replay_items(root);
    normalize_native_responses_request("/v1/responses", root)?;
    validate_responses_prompt_source("/v1/responses", root)?;
    let use_responses_lite = apply_codex_model_transport_profile(
        "/v1/responses",
        root,
        trusted_model_profile,
        policy.responses_lite_enabled,
        false,
        guardian,
    )?;
    normalize_gpt53_codex_spark_request(root);
    normalize_responses_tool_schemas(root)?;
    validate_responses_stream_options(root)?;
    validate_native_responses_request("/v1/responses", root)?;
    validate_responses_media_urls(root)?;
    validate_responses_context_window(root, trusted_model_profile)?;
    set_responses_websocket_lite_metadata(root, use_responses_lite)?;
    Ok(use_responses_lite)
}

const RESPONSES_LITE_WEBSOCKET_METADATA_KEY: &str =
    "ws_request_header_x_openai_internal_codex_responses_lite";

fn set_responses_websocket_lite_metadata(
    root: &mut Map<String, Value>,
    use_responses_lite: bool,
) -> CodexGatewayResult<()> {
    if !use_responses_lite && !root.contains_key("client_metadata") {
        return Ok(());
    }
    let client_metadata = root
        .entry("client_metadata".to_string())
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| bad_request("responses client_metadata must be an object"))?;
    if use_responses_lite {
        client_metadata.insert(
            RESPONSES_LITE_WEBSOCKET_METADATA_KEY.to_string(),
            Value::String("true".to_string()),
        );
    } else {
        client_metadata.remove(RESPONSES_LITE_WEBSOCKET_METADATA_KEY);
    }
    Ok(())
}

/// Resolve the Guardian role for one inference request.
///
/// `x-codex-guardian` is authoritative because current Codex sends both roles
/// to `/responses`. A legacy per-role path still selects a role for older
/// clients, but it must not contradict an explicit header.
fn resolve_guardian_role(
    gateway_path: &str,
    headers: &HeaderMap,
) -> CodexGatewayResult<Option<CodexGuardianRole>> {
    let legacy_role = CodexGuardianRole::from_legacy_path(gateway_path);
    let Some(raw) = headers
        .get(CODEX_GUARDIAN_HEADER)
        .map(|value| {
            value
                .to_str()
                .map_err(|_| bad_request("x-codex-guardian must be valid ASCII text"))
        })
        .transpose()?
    else {
        return Ok(legacy_role);
    };
    let header_role = CodexGuardianRole::from_wire_value(raw)
        .ok_or_else(|| bad_request("x-codex-guardian must be `reviewer` or `classifier`"))?;
    if !is_responses_inference_path(gateway_path) {
        return Err(bad_request(
            "x-codex-guardian is only supported on the Responses inference endpoint",
        ));
    }
    if legacy_role.is_some_and(|legacy| legacy != header_role) {
        return Err(bad_request("x-codex-guardian conflicts with the requested Guardian endpoint"));
    }
    Ok(Some(header_role))
}

fn is_responses_prompt_path(gateway_path: &str) -> bool {
    matches!(gateway_path, "/v1/responses" | "/v1/responses/compact")
}

fn decode_gateway_request_body(
    headers: &HeaderMap,
    body: Bytes,
    max_request_body_bytes: usize,
) -> CodexGatewayResult<Bytes> {
    let Some(content_encoding) = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(body);
    };

    if content_encoding.eq_ignore_ascii_case("identity") {
        return Ok(body);
    }
    if !content_encoding.eq_ignore_ascii_case("zstd") {
        return Err(bad_request("Unsupported request content-encoding"));
    }

    let mut decoder = zstd::stream::Decoder::new(Cursor::new(body.as_ref()))
        .map_err(|err| bad_request_with_detail("Invalid zstd request body", err))?;
    let limit = u64::try_from(max_request_body_bytes)
        .unwrap_or(u64::MAX - 1)
        .saturating_add(1);
    let mut decoded = Vec::new();
    decoder
        .by_ref()
        .take(limit)
        .read_to_end(&mut decoded)
        .map_err(|err| bad_request_with_detail("Invalid zstd request body", err))?;
    if decoded.len() > max_request_body_bytes {
        return Err(bad_request("Decoded request body is too large"));
    }
    Ok(Bytes::from(decoded))
}

/// Provider tags belong to the gateway, never to the native Codex upstream.
fn normalize_provider_replay(root: &mut serde_json::Map<String, Value>) -> CodexGatewayResult<()> {
    use llm_access_support::provider_replay::{self, Source};
    provider_replay::adapt_responses(root, Source::Codex)
        .map_err(|error| bad_request(&error.to_string()))?;
    for message in root
        .get_mut("messages")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if message["role"] != "assistant" {
            continue;
        }
        for block in message
            .get_mut("content")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(plain) = provider_replay::foreign_thinking(block, Source::Codex)
                .map_err(|error| bad_request(&error.to_string()))?
            {
                *block = plain;
            }
        }
    }
    Ok(())
}
