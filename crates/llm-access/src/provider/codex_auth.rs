//! Codex upstream URL/version/session-header resolution + encrypted-reasoning
//! retry.

use std::time::Duration;

use axum::{
    body::Bytes,
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use llm_access_codex::{
    request::{CodexGuardianRole, CodexHttpRequestBody, CODEX_GUARDIAN_HEADER},
    types::PreparedGatewayRequest,
};
use llm_access_core::{provider::ProtocolFamily, store::AdminConfigStore};
use serde_json::Value;

use super::{
    CodexAffinityRuntimeConfig, CodexAuthSnapshot, CodexDispatchRuntimeConfig,
    CodexTurnMetadataHeader, CodexUpstreamSessionHeaders, DEFAULT_WIRE_ORIGINATOR,
};

/// Workspace account routing override forwarded to the Codex backend.
///
/// Codex resolves this from workspace routing discovery and accepts only a
/// closed set of values; `NO_CONSTRAINT` routes send no header at all.
pub(super) const CODEX_ACCOUNT_ROUTING_HEADER: &str = "x-openai-account-routing-override";

/// Values Codex is willing to put in [`CODEX_ACCOUNT_ROUTING_HEADER`].
const CODEX_ACCOUNT_ROUTING_VALUES: &[&str] = &["us", "us_cr"];

/// Return the account routing override when the client supplied a value Codex
/// would itself send.
///
/// Anything else is dropped rather than forwarded: an unrecognized region
/// constraint must not reach the backend as an opaque passthrough value.
pub(super) fn codex_account_routing_override(headers: &HeaderMap) -> Option<String> {
    let value = header_value(headers, CODEX_ACCOUNT_ROUTING_HEADER)?;
    CODEX_ACCOUNT_ROUTING_VALUES
        .contains(&value.as_str())
        .then_some(value)
}

const CODEX_UPSTREAM_PASSTHROUGH_HEADERS: &[&str] = &[
    "x-openai-subagent",
    "x-codex-beta-features",
    "x-codex-parent-thread-id",
    "x-codex-window-id",
    "x-openai-memgen-request",
    "x-openai-internal-codex-residency",
    "x-responsesapi-include-timing-metrics",
    "x-oai-attestation",
    "traceparent",
    "tracestate",
    "baggage",
];

pub fn normalized_codex_gateway_path(path: &str) -> Option<String> {
    if is_native_codex_path(path) {
        return Some(path.to_string());
    }
    let alias = path
        .strip_prefix("/api/llm-gateway")
        .or_else(|| path.strip_prefix("/api/codex-gateway"))
        .or_else(|| path.strip_prefix("/api/llm-access"))?;
    match alias {
        "/models" | "/v1/models" => Some("/v1/models".to_string()),
        "/chat/completions" | "/v1/chat/completions" => Some("/v1/chat/completions".to_string()),
        "/responses" | "/v1/responses" => Some("/v1/responses".to_string()),
        "/guardian" | "/v1/guardian" => Some("/v1/guardian".to_string()),
        "/guardian-classifier" | "/v1/guardian-classifier" => {
            Some("/v1/guardian-classifier".to_string())
        },
        "/responses/compact" | "/v1/responses/compact" => Some("/v1/responses/compact".to_string()),
        "/messages" | "/v1/messages" => Some("/v1/messages".to_string()),
        value => {
            let suffix = value.strip_prefix("/v1").unwrap_or(value);
            let canonical = match suffix {
                "/alpha/search"
                | "/memories/trace_summarize"
                | "/realtime/calls"
                | "/live"
                | "/files" => format!("/v1{suffix}"),
                value if value.starts_with("/files/") && value.ends_with("/uploaded") => {
                    format!("/v1{value}")
                },
                _ => return None,
            };
            if canonical.starts_with("/v1/files/") {
                return is_file_finalize_path(&canonical).then_some(canonical);
            }
            Some(canonical)
        },
    }
}

fn is_native_codex_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/models"
            | "/v1/messages"
            | "/v1/chat/completions"
            | "/v1/responses"
            | "/v1/guardian"
            | "/v1/guardian-classifier"
            | "/v1/responses/compact"
            | "/v1/alpha/search"
            | "/v1/memories/trace_summarize"
            | "/v1/realtime/calls"
            | "/v1/live"
            | "/v1/files"
    ) || is_file_finalize_path(path)
}

fn is_file_finalize_path(path: &str) -> bool {
    let Some(id) = path
        .strip_prefix("/v1/files/")
        .and_then(|value| value.strip_suffix("/uploaded"))
    else {
        return false;
    };
    !id.is_empty() && !id.contains('/')
}
pub fn codex_protocol_family_for_endpoint(endpoint: &str) -> ProtocolFamily {
    if endpoint == "/v1/messages" || endpoint.starts_with("/v1/messages?") {
        ProtocolFamily::Anthropic
    } else {
        ProtocolFamily::OpenAi
    }
}
pub(crate) fn codex_upstream_base_url() -> String {
    llm_access_codex::request::codex_upstream_base_url_from_env()
}
pub(crate) fn compute_codex_upstream_url(base: &str, path: &str) -> String {
    llm_access_codex::request::compute_codex_upstream_url(base, path)
}
pub fn normalize_codex_client_version(raw: &str) -> Option<String> {
    llm_access_codex::request::normalize_codex_client_version(raw)
}
pub(crate) fn resolve_codex_client_version(raw: Option<&str>) -> String {
    raw.and_then(normalize_codex_client_version)
        .unwrap_or_else(|| llm_access_core::store::DEFAULT_CODEX_CLIENT_VERSION.to_string())
}
fn resolve_codex_account_attempt_limit(raw: u64) -> usize {
    usize::try_from(raw).unwrap_or(usize::MAX).max(1)
}
pub async fn load_codex_dispatch_runtime_config(
    admin_config_store: &dyn AdminConfigStore,
) -> Result<CodexDispatchRuntimeConfig, Response> {
    match admin_config_store.get_admin_runtime_config().await {
        Ok(config) => Ok(CodexDispatchRuntimeConfig {
            client_version: resolve_codex_client_version(Some(&config.codex_client_version)),
            account_attempt_limit: resolve_codex_account_attempt_limit(
                config.account_failure_retry_limit,
            ),
            upstream_error_cooldown: Duration::from_secs(
                config.codex_upstream_error_cooldown_seconds,
            ),
            max_request_body_bytes: super::resolve_max_request_body_bytes(
                config.max_request_body_bytes,
            ),
            usage_pre_subtraction_enabled: config.codex_usage_pre_subtraction_enabled,
            usage_pre_subtraction_tokens: config.codex_usage_pre_subtraction_tokens,
            affinity: CodexAffinityRuntimeConfig::from_admin_config(&config),
            moderation_fallback: super::moderation_fallback::ModerationFallbackConfig::from(
                &config,
            ),
        }),
        Err(_) => {
            Err((StatusCode::INTERNAL_SERVER_ERROR, "runtime config store error").into_response())
        },
    }
}
pub fn codex_user_agent(client_version: &str) -> String {
    llm_access_codex::request::codex_user_agent(client_version)
}
pub fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}
fn first_header_value(headers: &HeaderMap, names: &[&str]) -> Option<String> {
    names
        .iter()
        .find_map(|name| header_value(headers, name))
        .and_then(normalize_explicit_codex_id)
}
fn normalize_explicit_codex_id(value: String) -> Option<String> {
    let value = value.trim();
    (!value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control))
        .then(|| value.to_string())
}
fn parse_codex_turn_metadata_header(headers: &HeaderMap) -> CodexTurnMetadataHeader {
    let Some(raw) = header_value(headers, "x-codex-turn-metadata") else {
        return CodexTurnMetadataHeader::default();
    };
    let Ok(value) = serde_json::from_str::<Value>(&raw) else {
        return CodexTurnMetadataHeader::default();
    };
    CodexTurnMetadataHeader {
        session_id: json_string_field(&value, "session_id"),
        thread_id: json_string_field(&value, "thread_id"),
    }
}
fn json_string_field(value: &Value, name: &str) -> Option<String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}
fn account_codex_turn_metadata_header(
    headers: &HeaderMap,
    installation_id: &str,
) -> Option<String> {
    let raw = header_value(headers, "x-codex-turn-metadata")?;
    let mut value = serde_json::from_str::<Value>(&raw).ok()?;
    let metadata = value.as_object_mut()?;
    metadata.insert("installation_id".to_string(), Value::String(installation_id.to_string()));
    llm_access_codex::request::encode_codex_turn_metadata_header(metadata).ok()
}
fn account_identity_headers<'a>(
    headers: &'a HeaderMap,
    prepared: Option<&PreparedGatewayRequest>,
) -> std::borrow::Cow<'a, HeaderMap> {
    let Some(projected) = prepared.and_then(|request| request.upstream_identity_headers.as_ref())
    else {
        return std::borrow::Cow::Borrowed(headers);
    };
    let mut headers = headers.clone();
    if prepared.is_some_and(|request| request.strip_account_bound_turn_state) {
        headers.remove("x-codex-turn-state");
    }
    for name in [
        "session-id",
        "session_id",
        "thread-id",
        "thread_id",
        "x-client-request-id",
        "x-codex-parent-thread-id",
        "x-openai-subagent",
        "x-codex-turn-metadata",
        "x-codex-window-id",
    ] {
        headers.remove(name);
    }
    headers.extend(projected.clone());
    std::borrow::Cow::Owned(headers)
}

fn resolve_codex_upstream_session_headers(
    request_headers: &HeaderMap,
    prepared: Option<&PreparedGatewayRequest>,
) -> CodexUpstreamSessionHeaders {
    let metadata = parse_codex_turn_metadata_header(request_headers);
    let session_id = prepared
        .and_then(|request| request.upstream_session_id.clone())
        .or_else(|| first_header_value(request_headers, &["session-id", "session_id"]))
        .or_else(|| metadata.session_id.and_then(normalize_explicit_codex_id))
        .or_else(|| prepared.and_then(|request| request.resolved_session_id.clone()));
    let thread_id = first_header_value(request_headers, &["thread-id", "thread_id"])
        .or_else(|| metadata.thread_id.and_then(normalize_explicit_codex_id));
    let client_request_id = header_value(request_headers, "x-client-request-id")
        .and_then(normalize_explicit_codex_id)
        .or_else(|| thread_id.clone());

    CodexUpstreamSessionHeaders {
        session_id,
        thread_id,
        client_request_id,
    }
}

fn codex_routing_hint(prepared: &PreparedGatewayRequest) -> Option<String> {
    if !matches!(
        prepared.upstream_path.split('?').next(),
        Some("/v1/responses" | "/v1/responses/compact")
    ) {
        return None;
    }
    // Codex omits the routing hint for reviewer traffic so the backend selects
    // the reviewer model itself.
    if prepared
        .guardian_role
        .is_some_and(CodexGuardianRole::suppresses_tier_and_routing)
    {
        return None;
    }
    let model = prepared.model.as_deref()?;
    let body = serde_json::from_slice::<Value>(&prepared.request_body).ok()?;
    let service_tier = body
        .get("service_tier")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let hint = service_tier
        .map_or_else(|| format!("model={model}"), |tier| format!("model={model};tier={tier}"));
    hint.parse::<HeaderValue>().ok().map(|_| hint)
}

pub(super) fn codex_websocket_upstream_headers(
    request_headers: &HeaderMap,
    auth: &CodexAuthSnapshot,
    codex_client_version: &str,
    responses_protocol: bool,
    prepared: Option<&PreparedGatewayRequest>,
) -> HeaderMap {
    let projected_headers = account_identity_headers(request_headers, prepared);
    let request_headers = projected_headers.as_ref();
    let mut headers = HeaderMap::new();
    let mut insert = |name: &'static str, value: String| {
        if let Ok(value) = value.parse() {
            headers.insert(name, value);
        }
    };
    insert("authorization", format!("Bearer {}", auth.access_token));
    insert(
        "user-agent",
        header_value(request_headers, header::USER_AGENT.as_str())
            .unwrap_or_else(|| codex_user_agent(codex_client_version)),
    );
    insert(
        "originator",
        header_value(request_headers, "originator")
            .unwrap_or_else(|| DEFAULT_WIRE_ORIGINATOR.to_string()),
    );
    insert("version", codex_client_version.to_string());
    let guardian_role = prepared
        .and_then(|prepared| prepared.guardian_role)
        .or_else(|| {
            header_value(request_headers, CODEX_GUARDIAN_HEADER)
                .as_deref()
                .and_then(CodexGuardianRole::from_wire_value)
        });
    if responses_protocol
        && !guardian_role.is_some_and(CodexGuardianRole::suppresses_tier_and_routing)
    {
        if let Some(value) = match prepared {
            Some(prepared) => codex_routing_hint(prepared),
            None => header_value(request_headers, "x-codex-routing-hint"),
        } {
            insert("x-codex-routing-hint", value);
        }
    }
    if let Some(role) = guardian_role {
        insert(CODEX_GUARDIAN_HEADER, role.wire_value().to_string());
    }
    if let Some(routing_override) = codex_account_routing_override(request_headers) {
        insert(CODEX_ACCOUNT_ROUTING_HEADER, routing_override);
    }
    let session_headers = resolve_codex_upstream_session_headers(request_headers, prepared);
    if let Some(value) = session_headers.session_id {
        insert("session-id", value);
    }
    if let Some(value) = session_headers.thread_id {
        insert("thread-id", value);
    }
    if let Some(value) = session_headers.client_request_id {
        insert("x-client-request-id", value);
    }
    if let Some(value) = auth.account_id.clone() {
        insert("chatgpt-account-id", value);
    }
    if auth.is_fedramp_account {
        insert("x-openai-fedramp", "true".to_string());
    }
    if !responses_protocol {
        insert("x-codex-installation-id", auth.installation_id.clone());
    }
    if let Some(value) = account_codex_turn_metadata_header(request_headers, &auth.installation_id)
    {
        insert("x-codex-turn-metadata", value);
    }
    if let Some(value) = header_value(request_headers, "x-codex-turn-state") {
        insert("x-codex-turn-state", value);
    }
    for &name in CODEX_UPSTREAM_PASSTHROUGH_HEADERS {
        if let Some(value) = header_value(request_headers, name) {
            insert(name, value);
        }
    }
    let incoming_beta = header_value(request_headers, "openai-beta");
    let beta = if responses_protocol
        && !incoming_beta
            .as_deref()
            .is_some_and(|value| value.contains("responses_websockets="))
    {
        "responses_websockets=2026-02-06".to_string()
    } else {
        incoming_beta.unwrap_or_default()
    };
    if !beta.is_empty() {
        insert("openai-beta", beta);
    }
    headers
}
pub fn is_codex_invalid_encrypted_content_response(status: StatusCode, bytes: &Bytes) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    if codex_error_code_from_bytes(bytes).as_deref() == Some("invalid_encrypted_content") {
        return true;
    }
    std::str::from_utf8(bytes.as_ref())
        .map(|body| body.contains("invalid_encrypted_content"))
        .unwrap_or(false)
}
fn codex_error_code_from_bytes(bytes: &Bytes) -> Option<String> {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|value| codex_error_code_from_value(&value))
}
fn codex_error_code_from_value(value: &Value) -> Option<String> {
    let error = value.get("error").unwrap_or(value);
    if let Some(code) = json_string_field(error, "code") {
        return Some(code);
    }
    let message = json_string_field(error, "message")?;
    serde_json::from_str::<Value>(&message)
        .ok()
        .and_then(|nested| codex_error_code_from_value(&nested))
}
pub fn retry_codex_with_recovered_reasoning(
    prepared: &PreparedGatewayRequest,
    status: StatusCode,
    error: &Bytes,
) -> Option<PreparedGatewayRequest> {
    let mut value = serde_json::from_slice::<Value>(&prepared.request_body).ok()?;
    let root = value.as_object_mut()?;
    let encrypted_invalid = is_codex_invalid_encrypted_content_response(status, error);
    let missing_id = if status == StatusCode::NOT_FOUND {
        let error: Value = serde_json::from_slice(error).ok()?;
        let message = error
            .get("error")
            .unwrap_or(&error)
            .get("message")?
            .as_str()?;
        message
            .strip_prefix("Item with id '")
            .and_then(|rest| rest.split_once("' not found."))
            .filter(|(_, rest)| {
                rest.contains("Items are not persisted when `store` is set to false")
            })
            .map(|(id, _)| id.to_owned())
    } else {
        None
    };
    let items = root.get_mut("input")?.as_array_mut()?;
    // A 404 only authorizes rebuilding reasoning when the missing reference
    // actually identifies a reasoning item in this request. Never erase a
    // message, tool call/result, or an opaque compaction checkpoint.
    if !encrypted_invalid
        && !missing_id.as_ref().is_some_and(|id| {
            items
                .iter()
                .any(|item| item["type"] == "reasoning" && item["id"] == *id)
        })
    {
        return None;
    }
    let mut changed = false;
    let mut rebuilt = Vec::with_capacity(items.len());
    for item in std::mem::take(items) {
        let encrypted = item
            .get("encrypted_content")
            .and_then(Value::as_str)
            .is_some_and(|content| !content.is_empty());
        let unavailable = item["type"] == "reasoning"
            && ((encrypted_invalid && encrypted)
                || (missing_id.is_some()
                    && (!encrypted || missing_id.as_ref().is_some_and(|id| item["id"] == *id))));
        if !unavailable {
            rebuilt.push(item);
            continue;
        }
        changed = true;
        let content: Vec<Value> = ["summary", "content"]
            .into_iter()
            .flat_map(|field| item[field].as_array().into_iter().flatten())
            .filter_map(|part| part.get("text").and_then(Value::as_str))
            .filter(|text| !text.is_empty())
            .map(|text| serde_json::json!({"type":"output_text", "text":text}))
            .collect();
        if !content.is_empty() {
            rebuilt
                .push(serde_json::json!({"type":"message", "role":"assistant", "content":content}));
        }
    }
    *items = rebuilt;
    if !changed || items.is_empty() {
        return None;
    }
    let request_body = Bytes::from(serde_json::to_vec(&value).ok()?);
    let mut retry = prepared.clone();
    retry.request_body = request_body;
    Some(retry)
}
pub fn add_codex_upstream_headers(
    mut upstream: reqwest::RequestBuilder,
    request_headers: &HeaderMap,
    prepared: &PreparedGatewayRequest,
    wire_body: &CodexHttpRequestBody,
    auth: &CodexAuthSnapshot,
    codex_client_version: &str,
) -> reqwest::RequestBuilder {
    let projected_headers = account_identity_headers(request_headers, Some(prepared));
    let request_headers = projected_headers.as_ref();
    let session_headers = resolve_codex_upstream_session_headers(request_headers, Some(prepared));
    let incoming_turn_state = header_value(request_headers, "x-codex-turn-state");

    upstream = upstream
        .bearer_auth(&auth.access_token)
        .header(
            reqwest::header::ACCEPT,
            if prepared.wants_stream || prepared.force_upstream_stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .header(
            reqwest::header::USER_AGENT,
            header_value(request_headers, header::USER_AGENT.as_str())
                .unwrap_or_else(|| codex_user_agent(codex_client_version)),
        )
        .header(
            reqwest::header::HeaderName::from_static("originator"),
            header_value(request_headers, "originator")
                .unwrap_or_else(|| DEFAULT_WIRE_ORIGINATOR.to_string()),
        )
        .header("version", codex_client_version);
    if !prepared.upstream_path.starts_with("/v1/responses")
        && !llm_access_codex::request::is_responses_inference_path(&prepared.upstream_path)
    {
        upstream = upstream.header("x-codex-installation-id", &auth.installation_id);
    }
    if let Some(routing_hint) = codex_routing_hint(prepared) {
        upstream = upstream.header("x-codex-routing-hint", routing_hint);
    }
    if let Some(role) = prepared.guardian_role {
        upstream = upstream.header(CODEX_GUARDIAN_HEADER, role.wire_value());
    }
    if let Some(routing_override) = codex_account_routing_override(request_headers) {
        upstream = upstream.header(CODEX_ACCOUNT_ROUTING_HEADER, routing_override);
    }
    if prepared.use_responses_lite {
        upstream = upstream.header("x-openai-internal-codex-responses-lite", "true");
    }
    if !wire_body.bytes.is_empty() {
        upstream = upstream
            .header(reqwest::header::CONTENT_TYPE, prepared.content_type.as_str())
            .body(wire_body.bytes.clone());
        if let Some(content_encoding) = wire_body.content_encoding {
            upstream = upstream.header(reqwest::header::CONTENT_ENCODING, content_encoding);
        }
    }
    if let Some(client_request_id) = session_headers.client_request_id.as_deref() {
        upstream = upstream.header("x-client-request-id", client_request_id);
    }
    if let Some(turn_state) = incoming_turn_state.as_deref() {
        upstream = upstream.header("x-codex-turn-state", turn_state);
    }
    if let Some(turn_metadata) =
        account_codex_turn_metadata_header(request_headers, &auth.installation_id)
    {
        upstream = upstream.header("x-codex-turn-metadata", turn_metadata);
    }
    if let Some(value) = header_value(request_headers, "openai-beta") {
        upstream = upstream.header("openai-beta", value);
    }
    for &header_name in CODEX_UPSTREAM_PASSTHROUGH_HEADERS {
        if let Some(value) = header_value(request_headers, header_name) {
            upstream = upstream.header(header_name, value);
        }
    }
    if let Some(session_id) = session_headers.session_id.as_deref() {
        upstream = upstream.header("session-id", session_id);
    }
    if let Some(thread_id) = session_headers.thread_id.as_deref() {
        upstream = upstream.header("thread-id", thread_id);
    }
    if let Some(account_id) = auth.account_id.as_deref() {
        upstream = upstream.header("chatgpt-account-id", account_id);
    }
    if auth.is_fedramp_account {
        upstream = upstream.header("x-openai-fedramp", "true");
    }
    upstream
}

#[cfg(test)]
mod tests {
    use axum::{body::Bytes, http::Method};
    use serde_json::json;

    use super::*;

    #[test]
    fn reasoning_recovery_is_scoped_to_confirmed_reasoning_errors() {
        let body = json!({"model":"gpt-6-astra", "input":[
            {"role":"user","content":"continue"},
            {"type":"reasoning","id":"rs_missing","summary":[],"encrypted_content":"sealed"},
            {"type":"function_call","id":"fc_saved","call_id":"call_saved","name":"read","arguments":"{}"},
            {"type":"function_call_output","call_id":"call_saved","output":"keep this"},
            {"type":"compaction","encrypted_content":"checkpoint"}
        ]});
        let prepared = llm_access_codex::request::prepare_gateway_request_from_bytes(
            "/v1/responses",
            "",
            Method::POST,
            &HeaderMap::new(),
            Bytes::from(body.to_string()),
            1024 * 1024,
        )
        .expect("prepare reasoning fixture");
        let error = |id| {
            Bytes::from(json!({"error":{"message":format!(
            "Item with id '{id}' not found. Items are not persisted when `store` is set to false."
        )}}).to_string())
        };
        assert!(retry_codex_with_recovered_reasoning(
            &prepared,
            StatusCode::UNAUTHORIZED,
            &error("rs_missing")
        )
        .is_none());
        assert!(retry_codex_with_recovered_reasoning(
            &prepared,
            StatusCode::NOT_FOUND,
            &error("fc_saved")
        )
        .is_none());
        assert!(retry_codex_with_recovered_reasoning(
            &prepared,
            StatusCode::NOT_FOUND,
            &error("rs_other")
        )
        .is_none());
        let original = prepared.request_body.clone();
        let fixed = retry_codex_with_recovered_reasoning(
            &prepared,
            StatusCode::NOT_FOUND,
            &error("rs_missing"),
        )
        .expect("recover missing reasoning");
        let fixed: Value = serde_json::from_slice(&fixed.request_body).expect("recovered JSON");
        let before: Value = serde_json::from_slice(&original).expect("original prepared JSON");
        let expected: Vec<_> = before["input"]
            .as_array()
            .expect("original input")
            .iter()
            .filter(|item| item["id"] != "rs_missing")
            .cloned()
            .collect();
        assert_eq!(fixed["input"], json!(expected));
        assert_eq!(prepared.request_body, original);
    }

    #[test]
    fn upstream_headers_use_server_version_and_lite_profile() {
        let mut headers = HeaderMap::new();
        headers.insert("version", "0.1.0".parse().expect("header value"));
        headers.insert(
            "x-openai-internal-codex-responses-lite",
            "false".parse().expect("header value"),
        );
        headers.insert(
            "x-codex-routing-hint",
            "model=spoofed;tier=flex".parse().expect("header value"),
        );
        headers.insert(
            "x-codex-installation-id",
            "11111111-1111-4111-8111-111111111111"
                .parse()
                .expect("header value"),
        );
        headers.insert(
            "x-codex-turn-metadata",
            r#"{"installation_id":"11111111-1111-4111-8111-111111111111","session_id":"session-a"}"#
                .parse()
                .expect("header value"),
        );
        headers.insert(
            "x-openai-internal-codex-residency",
            "us".parse().expect("residency header value"),
        );
        let prepared =
            llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
                "/v1/chat/completions",
                "",
                Method::POST,
                &headers,
                Bytes::from(
                    json!({
                        "model": "gpt-5.6-luna",
                        "messages": [{"role": "user", "content": "hello"}],
                        "service_tier": "priority"
                    })
                    .to_string(),
                ),
                1024 * 1024,
                "0.144.1",
            )
            .expect("Luna request should normalize");
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };
        let wire_body = llm_access_codex::request::prepare_codex_http_request_body(&prepared)
            .expect("Codex HTTP body should encode");

        let request = add_codex_upstream_headers(
            reqwest::Client::new().post("https://example.com/responses"),
            &headers,
            &prepared,
            &wire_body,
            &auth,
            "0.144.1",
        )
        .build()
        .expect("request should build");

        assert_eq!(request.headers()["version"], "0.144.1");
        assert_eq!(request.headers()[reqwest::header::CONTENT_ENCODING], "zstd");
        assert_eq!(request.headers()["x-openai-internal-codex-residency"], "us");
        assert_eq!(request.headers()["x-openai-internal-codex-responses-lite"], "true");
        assert_eq!(request.headers()["x-codex-routing-hint"], "model=gpt-5.6-luna;tier=priority");
        assert!(request.headers().get("x-codex-installation-id").is_none());
        let turn_metadata: Value = serde_json::from_str(
            request.headers()["x-codex-turn-metadata"]
                .to_str()
                .expect("turn metadata header"),
        )
        .expect("turn metadata JSON");
        assert_eq!(turn_metadata["installation_id"], "f930da16-c89f-4d3c-b5d0-58b50f5d71e8");
        assert_eq!(turn_metadata["session_id"], "session-a");
        let compressed = request
            .body()
            .and_then(reqwest::Body::as_bytes)
            .expect("request body bytes");
        assert_eq!(compressed, wire_body.bytes.as_ref());
    }

    #[test]
    fn account_routing_override_is_forwarded_only_for_codex_accepted_values() {
        let prepared =
            llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
                "/v1/responses",
                "",
                Method::POST,
                &HeaderMap::new(),
                Bytes::from(json!({"model": "gpt-5.6-luna", "input": "hello"}).to_string()),
                1024 * 1024,
                "0.144.1",
            )
            .expect("responses request should normalize");
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };
        let wire_body = llm_access_codex::request::prepare_codex_http_request_body(&prepared)
            .expect("Codex HTTP body should encode");

        // `NO_CONSTRAINT` routes send no header at all upstream, and an
        // unrecognized constraint must not be relayed as an opaque value.
        for (value, expected) in
            [("us", Some("us")), ("us_cr", Some("us_cr")), ("NO_CONSTRAINT", None), ("eu", None)]
        {
            let mut headers = HeaderMap::new();
            headers
                .insert(CODEX_ACCOUNT_ROUTING_HEADER, value.parse().expect("routing header value"));
            let http = add_codex_upstream_headers(
                reqwest::Client::new().post("https://example.com/responses"),
                &headers,
                &prepared,
                &wire_body,
                &auth,
                "0.144.1",
            )
            .build()
            .expect("request should build");
            let websocket = codex_websocket_upstream_headers(
                &headers,
                &auth,
                "0.144.1",
                // responses_protocol
                true,
                Some(&prepared),
            );
            for observed in [http.headers(), &websocket] {
                assert_eq!(
                    observed
                        .get(CODEX_ACCOUNT_ROUTING_HEADER)
                        .map(|value| value.to_str().expect("routing header text")),
                    expected,
                    "routing override `{value}`"
                );
            }
        }
    }

    #[test]
    fn standard_upstream_headers_omit_lite_identity() {
        let headers = HeaderMap::new();
        let prepared =
            llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
                "/v1/chat/completions",
                "",
                Method::POST,
                &headers,
                Bytes::from(
                    json!({
                        "model": "gpt-5.5",
                        "messages": [{"role": "user", "content": "hello"}]
                    })
                    .to_string(),
                ),
                1024 * 1024,
                "0.144.1",
            )
            .expect("standard request should normalize");
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };
        let wire_body = llm_access_codex::request::prepare_codex_http_request_body(&prepared)
            .expect("Codex HTTP body should encode");

        let request = add_codex_upstream_headers(
            reqwest::Client::new().post("https://example.com/responses"),
            &headers,
            &prepared,
            &wire_body,
            &auth,
            "0.144.1",
        )
        .build()
        .expect("request should build");

        assert_eq!(request.headers()["version"], "0.144.1");
        assert!(request
            .headers()
            .get("x-openai-internal-codex-responses-lite")
            .is_none());
    }

    #[test]
    fn disabled_lite_feature_omits_lite_identity_for_luna() {
        let headers = HeaderMap::new();
        let prepared = llm_access_codex::request::prepare_gateway_request_from_bytes_with_policy(
            "/v1/responses",
            "",
            Method::POST,
            &headers,
            Bytes::from(
                json!({
                    "model": "gpt-5.6-luna",
                    "input": [{"role": "user", "content": "hello"}],
                    "stream": true
                })
                .to_string(),
            ),
            1024 * 1024,
            llm_access_codex::request::CodexRequestPolicy {
                strip_encrypted_content: false,
                reasoning_effort: None,
                reasoning_mode: llm_access_core::store::KeyReasoningMode::Force,
                client_version: "0.144.1",
                responses_lite_enabled: false,
            },
        )
        .expect("disabled Lite request should normalize");
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };
        let wire_body = llm_access_codex::request::prepare_codex_http_request_body(&prepared)
            .expect("Codex HTTP body should encode");

        let request = add_codex_upstream_headers(
            reqwest::Client::new().post("https://example.com/responses"),
            &headers,
            &prepared,
            &wire_body,
            &auth,
            "0.144.1",
        )
        .build()
        .expect("request should build");

        assert!(request
            .headers()
            .get("x-openai-internal-codex-responses-lite")
            .is_none());
    }

    #[test]
    fn websocket_headers_use_cpa_upstream_session_identity() {
        let headers = HeaderMap::new();
        let mut prepared =
            llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
                "/v1/responses",
                "",
                Method::POST,
                &headers,
                Bytes::from(
                    json!({
                        "model": "gpt-5.5",
                        "input": [{
                            "type": "message",
                            "role": "user",
                            "content": [{"type": "input_text", "text": "hello"}]
                        }],
                        "stream": true
                    })
                    .to_string(),
                ),
                1024 * 1024,
                "0.146.0",
            )
            .expect("responses request should normalize");
        llm_access_codex::request::apply_cpa_request_identity(
            &mut prepared,
            "caller-a",
            &headers,
            &mut llm_access_codex::request::CodexIdentityCache::default().scope(),
        )
        .expect("CPA identity");
        let session_id = prepared
            .upstream_session_id
            .as_deref()
            .expect("upstream session");
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };

        let upstream =
            codex_websocket_upstream_headers(&headers, &auth, "0.146.0", true, Some(&prepared));

        assert_eq!(
            upstream
                .get("session-id")
                .and_then(|value| value.to_str().ok()),
            Some(session_id)
        );
        assert_eq!(
            upstream
                .get("conversation_id")
                .and_then(|value| value.to_str().ok()),
            None
        );
        assert!(upstream
            .get("x-openai-internal-codex-responses-lite")
            .is_none());
    }

    #[test]
    fn websocket_headers_use_per_request_lite_metadata_and_prepared_routing_hint() {
        let headers = HeaderMap::new();
        let prepared =
            llm_access_codex::request::prepare_gateway_request_from_bytes_for_client_version(
                "/v1/responses",
                "",
                Method::POST,
                &headers,
                Bytes::from(
                    json!({
                        "model": "gpt-5.6-terra",
                        "input": [{"role": "user", "content": "hello"}],
                        "stream": true,
                        "service_tier": "priority"
                    })
                    .to_string(),
                ),
                1024 * 1024,
                "0.146.0",
            )
            .expect("Lite responses request should normalize");
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };

        let upstream =
            codex_websocket_upstream_headers(&headers, &auth, "0.146.0", true, Some(&prepared));

        assert!(upstream
            .get("x-openai-internal-codex-responses-lite")
            .is_none());
        assert_eq!(
            upstream
                .get("x-codex-routing-hint")
                .and_then(|value| value.to_str().ok()),
            Some("model=gpt-5.6-terra;tier=priority")
        );
    }

    #[test]
    fn websocket_preconnect_preserves_the_clients_routing_hint() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-codex-routing-hint",
            "model=gpt-5.6-sol;tier=priority"
                .parse()
                .expect("routing hint"),
        );
        headers.insert(
            "x-openai-internal-codex-residency",
            "eu".parse().expect("residency header value"),
        );
        let auth = CodexAuthSnapshot {
            access_token: "token".to_string(),
            account_id: Some("account".to_string()),
            installation_id: "f930da16-c89f-4d3c-b5d0-58b50f5d71e8".to_string(),
            is_fedramp_account: false,
        };

        let upstream = codex_websocket_upstream_headers(&headers, &auth, "0.146.0", true, None);

        assert_eq!(
            upstream
                .get("x-codex-routing-hint")
                .and_then(|value| value.to_str().ok()),
            Some("model=gpt-5.6-sol;tier=priority")
        );
        assert_eq!(
            upstream
                .get("x-openai-internal-codex-residency")
                .and_then(|value| value.to_str().ok()),
            Some("eu")
        );
    }
}
