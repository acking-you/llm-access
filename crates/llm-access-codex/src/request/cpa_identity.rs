//! CPA-compatible upstream session identity for Codex requests.

use http::HeaderMap;
use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    error::{internal_error, CodexGatewayResult},
    types::{GatewayResponseAdapter, PreparedGatewayRequest},
};

const IDENTITY_VERSION: &str = "cpa-session-root-v1";
const IDENTITY_PREFIX: &str = "ctx:v1:";
const CALLER_SCOPE_PREFIX: &[u8] = b"cli-proxy-api:caller-scope:v1\0";
const INSTRUCTION_CHAR_LIMIT: usize = 50;

#[derive(Serialize)]
struct CanonicalRoot {
    version: &'static str,
    format: &'static str,
    caller_scope: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    instructions: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    user: Vec<CanonicalPart>,
    #[serde(skip_serializing_if = "String::is_empty")]
    resource: String,
}

#[derive(Serialize)]
struct CanonicalPart {
    kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    mime: String,
    value: String,
}

/// Add CPA's caller-scoped upstream session and account-affinity identity.
pub fn apply_cpa_request_identity(
    prepared: &mut PreparedGatewayRequest,
    caller_id: &str,
    headers: &HeaderMap,
) -> CodexGatewayResult<()> {
    let mut upstream = serde_json::from_slice::<Value>(&prepared.request_body)
        .map_err(|err| internal_error("failed to decode adapted CPA request", err))?;
    let Some(root) = upstream.as_object_mut() else {
        return Ok(());
    };
    if let Some(prompt_cache_key) = root
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| is_explicit_id(value))
    {
        let prompt_cache_key = prompt_cache_key.to_string();
        prepared.thread_anchor = Some(prompt_cache_key.clone());
        prepared.upstream_session_id = Some(prompt_cache_key.clone());
        if prepared.resolved_session_id.is_none() {
            prepared.resolved_session_id = Some(prompt_cache_key);
            prepared.resolved_session_source =
                Some(crate::types::CodexResolvedSessionSource::PromptCacheKey);
        }
        return Ok(());
    }
    if prepared.resolved_session_id.is_some() || has_explicit_header_identity(headers) {
        return Ok(());
    }
    let Some(original_body) = prepared.client_request_body.as_deref() else {
        return Ok(());
    };
    let original = serde_json::from_slice::<Value>(original_body)
        .map_err(|err| internal_error("failed to decode original CPA request", err))?;
    let Some(original) = original.as_object() else {
        return Ok(());
    };
    let format = match prepared.response_adapter {
        GatewayResponseAdapter::ChatCompletions => "openai",
        GatewayResponseAdapter::AnthropicMessages => "claude",
        GatewayResponseAdapter::Responses => "openai-response",
    };
    let (instructions, user) = match prepared.response_adapter {
        GatewayResponseAdapter::Responses => canonical_responses_root(original),
        GatewayResponseAdapter::ChatCompletions | GatewayResponseAdapter::AnthropicMessages => {
            canonical_messages_root(
                original,
                prepared.response_adapter == GatewayResponseAdapter::AnthropicMessages,
            )
        },
    };
    if user.is_empty() {
        return Ok(());
    }
    let mut scope_hasher = Sha256::new();
    scope_hasher.update(CALLER_SCOPE_PREFIX);
    scope_hasher.update(caller_id.trim().as_bytes());
    let canonical = CanonicalRoot {
        version: IDENTITY_VERSION,
        format,
        caller_scope: format!("{:x}", scope_hasher.finalize()),
        instructions,
        user,
        resource: String::new(),
    };
    let mut hasher = Sha256::new();
    hasher.update(
        serde_json::to_vec(&canonical)
            .map_err(|err| internal_error("failed to encode CPA cache identity", err))?,
    );
    let derived_id = format!("{IDENTITY_PREFIX}{:x}", hasher.finalize());
    let identity = format!("cli-proxy-api\0codex\0derived-session\0{derived_id}");
    let cache_key = Uuid::new_v5(&Uuid::NAMESPACE_OID, identity.as_bytes()).to_string();
    root.insert("prompt_cache_key".to_string(), Value::String(cache_key.clone()));
    prepared.request_body = serde_json::to_vec(&upstream)
        .map_err(|err| internal_error("failed to encode CPA upstream request", err))?
        .into();
    prepared.thread_anchor = Some(cache_key.clone());
    prepared.upstream_session_id = Some(cache_key.clone());
    prepared.resolved_session_id = Some(cache_key);
    prepared.resolved_session_source = Some(crate::types::CodexResolvedSessionSource::CpaDerived);
    Ok(())
}

fn has_explicit_header_identity(headers: &HeaderMap) -> bool {
    [
        "x-claude-code-session-id",
        "x-session-id",
        "session-id",
        "session_id",
        "x-session-affinity",
        "x-client-request-id",
    ]
    .into_iter()
    .any(|name| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .is_some_and(is_explicit_id)
    })
}

fn is_explicit_id(value: &str) -> bool {
    let value = value.trim();
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

fn canonical_messages_root(
    body: &Map<String, Value>,
    include_top_level_system: bool,
) -> (Vec<String>, Vec<CanonicalPart>) {
    let mut instructions = Vec::new();
    if include_top_level_system {
        if let Some(system) = body.get("system") {
            append_instruction(&mut instructions, system);
        }
    }
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return (instructions, Vec::new());
    };
    for message in messages {
        let Some(message) = message.as_object() else {
            continue;
        };
        match message
            .get("role")
            .and_then(Value::as_str)
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("system" | "developer") => {
                if let Some(content) = message.get("content") {
                    append_instruction(&mut instructions, content);
                }
            },
            Some("user") => {
                return (
                    instructions,
                    message
                        .get("content")
                        .map(canonical_parts)
                        .unwrap_or_default(),
                );
            },
            _ => {},
        }
    }
    (instructions, Vec::new())
}

fn canonical_responses_root(body: &Map<String, Value>) -> (Vec<String>, Vec<CanonicalPart>) {
    let mut instructions = Vec::new();
    if let Some(value) = body.get("instructions") {
        append_instruction(&mut instructions, value);
    }
    let Some(input) = body.get("input") else {
        return (instructions, Vec::new());
    };
    if input.is_string() {
        return (instructions, canonical_parts(input));
    }
    let Some(items) = input.as_array() else {
        return (instructions, Vec::new());
    };
    for item in items {
        let Some(item) = item.as_object() else {
            continue;
        };
        match item
            .get("role")
            .and_then(Value::as_str)
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("system" | "developer") => {
                if let Some(content) = item.get("content") {
                    append_instruction(&mut instructions, content);
                }
            },
            Some("user") => {
                return (
                    instructions,
                    item.get("content").map(canonical_parts).unwrap_or_default(),
                );
            },
            _ => {},
        }
    }
    (instructions, Vec::new())
}

fn append_instruction(instructions: &mut Vec<String>, value: &Value) {
    let text = canonical_parts(value)
        .into_iter()
        .filter(|part| part.kind == "text" && !part.value.is_empty())
        .map(|part| part.value)
        .collect::<Vec<_>>()
        .join("\n");
    if !text.is_empty() {
        instructions.push(text.chars().take(INSTRUCTION_CHAR_LIMIT).collect());
    }
}

fn canonical_parts(value: &Value) -> Vec<CanonicalPart> {
    let mut parts = Vec::new();
    append_canonical_parts(&mut parts, value);
    parts
}

fn append_canonical_parts(parts: &mut Vec<CanonicalPart>, value: &Value) {
    match value {
        Value::Null => {},
        Value::String(text) if !text.is_empty() => parts.push(CanonicalPart {
            kind: "text".to_string(),
            mime: String::new(),
            value: text.clone(),
        }),
        Value::Array(items) => {
            for item in items {
                append_canonical_parts(parts, item);
            }
        },
        Value::Object(object) => {
            if let Some(text) = object.get("text") {
                append_canonical_parts(parts, text);
                return;
            }
            for key in ["content", "parts"] {
                if let Some(nested) = object.get(key) {
                    append_canonical_parts(parts, nested);
                    return;
                }
            }
            if let Some(image_url) = object.get("image_url") {
                append_media_part(parts, "image", image_url, "");
                return;
            }
            if let Some(inline_data) = object
                .get("inlineData")
                .or_else(|| object.get("inline_data"))
            {
                append_media_part(parts, "inline_data", inline_data, "");
                return;
            }
            if let Some(file_data) = object.get("fileData").or_else(|| object.get("file_data")) {
                append_media_part(parts, "file", file_data, "");
                return;
            }
            if let Some(source) = object.get("source") {
                append_media_part(
                    parts,
                    object
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("media"),
                    source,
                    object
                        .get("media_type")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                );
                return;
            }
            if let Ok(encoded) = serde_json::to_string(&normalized_json(value)) {
                parts.push(CanonicalPart {
                    kind: "json".to_string(),
                    mime: String::new(),
                    value: encoded,
                });
            }
        },
        other => {
            if let Ok(encoded) = serde_json::to_string(other) {
                parts.push(CanonicalPart {
                    kind: "json".to_string(),
                    mime: String::new(),
                    value: encoded,
                });
            }
        },
    }
}

fn append_media_part(
    parts: &mut Vec<CanonicalPart>,
    kind: &str,
    value: &Value,
    fallback_mime: &str,
) {
    let kind = if kind.trim().is_empty() { "media" } else { kind.trim() };
    match value {
        Value::String(value) if !value.is_empty() => parts.push(CanonicalPart {
            kind: kind.to_string(),
            mime: fallback_mime.to_string(),
            value: value.clone(),
        }),
        Value::Object(object) => {
            let mime = ["mimeType", "mime_type", "media_type"]
                .into_iter()
                .find_map(|key| object.get(key).and_then(Value::as_str))
                .unwrap_or(fallback_mime);
            let media = ["url", "uri", "fileUri", "file_uri", "data"]
                .into_iter()
                .find_map(|key| object.get(key).and_then(Value::as_str));
            if let Some(media) = media.filter(|value| !value.is_empty()) {
                parts.push(CanonicalPart {
                    kind: kind.to_string(),
                    mime: mime.to_string(),
                    value: media.to_string(),
                });
            }
        },
        other => append_canonical_parts(parts, other),
    }
}

fn normalized_json(value: &Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .iter()
                .filter(|(key, _)| !key.trim().eq_ignore_ascii_case("cache_control"))
                .map(|(key, child)| (key.clone(), normalized_json(child)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(normalized_json).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use axum::{body::Bytes, http::Method};
    use serde_json::json;

    use super::*;
    use crate::request::prepare_gateway_request_from_bytes_for_client_version;

    fn prepared_chat(body: Value, caller: &str) -> PreparedGatewayRequest {
        let headers = HeaderMap::new();
        let mut prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            Bytes::from(body.to_string()),
            1024 * 1024,
            "0.146.0",
        )
        .expect("chat request should normalize");
        apply_cpa_request_identity(&mut prepared, caller, &headers)
            .expect("CPA cache identity should apply");
        prepared
    }

    fn prompt_cache_key(prepared: &PreparedGatewayRequest) -> String {
        serde_json::from_slice::<Value>(&prepared.request_body)
            .expect("upstream JSON")
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .expect("prompt_cache_key")
            .to_string()
    }

    #[test]
    fn caller_scoped_root_is_stable_upstream_session() {
        let first = prepared_chat(
            json!({
                "model":"gpt-5.5",
                "messages":[
                    {"role":"system","content":"be concise"},
                    {"role":"user","content":"first prompt"}
                ]
            }),
            "secret-a",
        );
        let grown = prepared_chat(
            json!({
                "model":"gpt-5.5",
                "messages":[
                    {"role":"system","content":"be concise"},
                    {"role":"user","content":"first prompt"},
                    {"role":"assistant","content":"answer"},
                    {"role":"user","content":"follow up"}
                ]
            }),
            "secret-a",
        );
        let other_caller = prepared_chat(
            json!({
                "model":"gpt-5.5",
                "messages":[
                    {"role":"system","content":"be concise"},
                    {"role":"user","content":"first prompt"}
                ]
            }),
            "secret-b",
        );

        let first_key = prompt_cache_key(&first);
        assert_eq!(first_key, prompt_cache_key(&grown));
        assert_ne!(first_key, prompt_cache_key(&other_caller));
        assert!(Uuid::parse_str(&first_key).is_ok());
        assert_eq!(first.resolved_session_id.as_deref(), Some(first_key.as_str()));
        assert_eq!(
            first.resolved_session_source,
            Some(crate::types::CodexResolvedSessionSource::CpaDerived)
        );
        assert_eq!(first.thread_anchor.as_deref(), Some(first_key.as_str()));
    }

    #[test]
    fn unsupported_body_session_id_does_not_suppress_cpa_identity() {
        let headers = HeaderMap::new();
        let mut prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            Bytes::from(
                json!({
                    "model":"gpt-5.5",
                    "session_id":"body-only",
                    "messages":[{"role":"user","content":"hello"}]
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.146.0",
        )
        .expect("chat request should normalize");

        apply_cpa_request_identity(&mut prepared, "secret-a", &headers)
            .expect("CPA identity should be derived");

        let cache_key = prompt_cache_key(&prepared);
        assert!(Uuid::parse_str(&cache_key).is_ok());
        assert_eq!(prepared.resolved_session_id.as_deref(), Some(cache_key.as_str()));
        assert_eq!(
            prepared.resolved_session_source,
            Some(crate::types::CodexResolvedSessionSource::CpaDerived)
        );
        let upstream =
            serde_json::from_slice::<Value>(&prepared.request_body).expect("adapted upstream JSON");
        assert!(upstream.get("session_id").is_none());
    }

    #[test]
    fn explicit_identity_prevents_derived_cache_identity() {
        let headers = HeaderMap::new();
        let mut prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/chat/completions",
            "",
            Method::POST,
            &headers,
            Bytes::from(
                json!({
                    "model":"gpt-5.5",
                    "prompt_cache_key":"client-cache",
                    "messages":[{"role":"user","content":"hello"}]
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.146.0",
        )
        .expect("chat request should normalize");
        apply_cpa_request_identity(&mut prepared, "secret-a", &headers)
            .expect("explicit identity should pass");

        assert_eq!(prompt_cache_key(&prepared), "client-cache");
        assert_eq!(prepared.resolved_session_id.as_deref(), Some("client-cache"));
        assert_eq!(
            prepared.resolved_session_source,
            Some(crate::types::CodexResolvedSessionSource::PromptCacheKey)
        );
    }

    #[test]
    fn native_responses_uses_cpa_response_root() {
        let headers = HeaderMap::new();
        let mut prepared = prepare_gateway_request_from_bytes_for_client_version(
            "/v1/responses",
            "",
            Method::POST,
            &headers,
            Bytes::from(
                json!({
                    "model":"gpt-5.5",
                    "instructions":"be concise",
                    "input":[
                        {"role":"user","content":[{"type":"input_text","text":"first prompt"}]}
                    ]
                })
                .to_string(),
            ),
            1024 * 1024,
            "0.146.0",
        )
        .expect("responses request should normalize");
        apply_cpa_request_identity(&mut prepared, "secret-a", &headers)
            .expect("CPA session identity should apply");

        let cache_key = prompt_cache_key(&prepared);
        assert_eq!(prepared.resolved_session_id.as_deref(), Some(cache_key.as_str()));
        assert_eq!(
            prepared.resolved_session_source,
            Some(crate::types::CodexResolvedSessionSource::CpaDerived)
        );
    }
}
