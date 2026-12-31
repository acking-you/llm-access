//! Stateless Responses ingress for Kiro. The caller authenticates and reserves
//! usage before conversion. The converted Messages request runs through normal
//! Kiro moderation, account selection and retries exactly once.

use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderValue, Request, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json,
};
use llm_access_managed_protocol::{
    openai::{
        compatibility::{OpaqueContextPolicy, ResponsesCompatibility},
        request::{prepare_client_functions, FunctionNames},
        responses_to_kiro_messages,
    },
    server::responses::wrap_complete_messages_response,
};
use serde_json::{json, Value};

/// Per-call state needed to translate one Messages reply.
pub struct Reply {
    model: String,
    names: FunctionNames,
    compatibility: ResponsesCompatibility,
}

impl Reply {
    /// Exact gateway-created identities only. Never infer a client's logical
    /// function name by removing an arbitrary MCP prefix.
    pub fn function_names(&self) -> &FunctionNames {
        &self.names
    }

    /// Translate JSON or SSE, keeping cancellation tied to the downstream body.
    pub async fn finish(self, response: Response, request_id: String) -> Response {
        if !response.status().is_success() {
            return response;
        }
        let response = wrap_complete_messages_response(response, &self.model, self.names).await;
        self.compatibility
            .restore_response(response, None, request_id)
            .await
    }
}

/// Read bounded JSON, lower client tools and history, and prepare a Messages
/// request.
pub async fn prepare(
    request: Request<Body>,
    limit: usize,
) -> Result<(Request<Body>, Reply), Response> {
    let (request, reply, _) = prepare_with_original(request, limit).await?;
    Ok((request, reply))
}

/// Return the bounded client bytes separately so the request owner can apply
/// its existing audit retention policy after all moderation and fallback.
pub async fn prepare_with_original(
    request: Request<Body>,
    limit: usize,
) -> Result<(Request<Body>, Reply, axum::body::Bytes), Response> {
    let (mut parts, body) = request.into_parts();
    if parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|length| length.parse::<u64>().ok())
        .is_some_and(|length| length > limit as u64)
    {
        return Err(oversized());
    }
    let bytes = to_bytes(body, limit).await.map_err(|_| oversized())?;
    let mut value = serde_json::from_slice::<Value>(&bytes)
        .map_err(|_| invalid("Request body must be valid JSON", None))?;
    // Inspect original function names, namespaces and schema conventions before
    // compatibility lowering or the Messages adapter can change their identity.
    let normalization = llm_access_protocol::client_instructions::normalize(&mut value);
    let (encoded, reply) = match encode_messages(value, limit) {
        Ok(converted) => converted,
        Err(mut response) => {
            response.extensions_mut().insert(normalization.harness);
            return Err(response);
        },
    };
    parts.extensions.insert(normalization);
    parts.uri = Uri::from_static("/v1/messages");
    parts.headers.remove(header::TRANSFER_ENCODING);
    parts
        .headers
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    parts
        .headers
        .insert(header::CONTENT_LENGTH, encoded.len().into());
    Ok((Request::from_parts(parts, Body::from(encoded)), reply, bytes))
}

fn encode_messages(mut value: Value, limit: usize) -> Result<(Vec<u8>, Reply), Response> {
    let model = validate(&mut value)?;
    let compatibility = ResponsesCompatibility::prepare(&mut value, OpaqueContextPolicy::Reject)
        .map_err(|error| invalid(&error.to_string(), None))?;
    let mut messages = responses_to_kiro_messages(&value)
        .map_err(|error| invalid(&error.to_string(), Some("input")))?;
    if messages.messages.is_empty() {
        return Err(invalid("Provide at least one input message", Some("input")));
    }
    let names = prepare_client_functions(&mut messages, value.get("tool_choice"));
    messages.max_tokens = Some(messages.max_tokens.unwrap_or(4096));
    apply_output_options(&value, &mut messages.extra)?;
    let encoded = serde_json::to_vec(&messages)
        .map_err(|_| invalid("Input cannot be converted to Messages", Some("input")))?;
    if encoded.len() > limit {
        return Err(oversized());
    }
    Ok((encoded, Reply {
        model,
        names,
        compatibility,
    }))
}

fn apply_output_options(
    value: &Value,
    extra: &mut serde_json::Map<String, Value>,
) -> Result<(), Response> {
    if let Some(effort) = value.pointer("/reasoning/effort").and_then(Value::as_str) {
        if effort == "none" {
            extra.remove("output_config");
            extra.insert("thinking".into(), json!({"type":"disabled"}));
        } else {
            extra.insert("thinking".into(), json!({"type":"adaptive"}));
            let effort = match effort {
                "minimal" | "fast" => "low",
                other => other,
            };
            extra.insert("output_config".into(), json!({"effort":effort}));
        }
    }
    if let Some(format) = value.pointer("/text/format").filter(|v| !v.is_null()) {
        let schema = match format["type"].as_str() {
            Some("json_schema") if format["schema"].is_object() => Some(format["schema"].clone()),
            Some("json_object") => Some(json!({"type":"object"})),
            Some("text") => None,
            _ => return Err(invalid("Unsupported or invalid text format", Some("text.format"))),
        };
        if let Some(schema) = schema {
            extra.remove("response_format");
            extra.entry("output_config").or_insert_with(|| json!({}))["format"] =
                json!({"type":"json_schema","schema":schema});
        }
    }
    Ok(())
}

fn validate(value: &mut Value) -> Result<String, Response> {
    let body = value
        .as_object_mut()
        .ok_or_else(|| invalid("Expected a JSON object", None))?;
    body.retain(|_, value| !value.is_null());
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("A model is required", Some("model")))?
        .to_owned();
    body.insert("model".into(), Value::String(model.clone()));
    if !matches!(body.get("input"), Some(Value::String(_) | Value::Array(_))) {
        return Err(invalid("Input must be a string or an array of items", Some("input")));
    }
    for key in ["previous_response_id", "conversation", "prompt"] {
        if body.contains_key(key) {
            return Err(invalid(
                "This service is stateless. Supply the complete input history.",
                Some(key),
            ));
        }
    }
    for key in ["store", "background"] {
        if body.get(key).is_some_and(|v| v != false) {
            return Err(invalid("Only synchronous, stateless requests are supported", Some(key)));
        }
    }
    for key in ["stream", "parallel_tool_calls"] {
        if body.get(key).is_some_and(|v| !v.is_boolean()) {
            return Err(invalid("Expected a boolean", Some(key)));
        }
    }
    for key in ["reasoning", "metadata", "text"] {
        if body.get(key).is_some_and(|v| !v.is_object()) {
            return Err(invalid("Expected an object", Some(key)));
        }
    }
    if body.get("instructions").is_some_and(|v| !v.is_string()) {
        return Err(invalid("Expected a string", Some("instructions")));
    }
    for key in ["max_output_tokens", "max_tokens"] {
        if body
            .get(key)
            .is_some_and(|v| !matches!(v.as_i64(), Some(1..=2_147_483_647)))
        {
            return Err(invalid("Expected a positive token limit", Some(key)));
        }
    }
    Ok(model)
}

fn oversized() -> Response {
    (StatusCode::PAYLOAD_TOO_LARGE, "Request exceeds the gateway size limit").into_response()
}

fn invalid(message: &str, param: Option<&str>) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error":{"type":"invalid_request_error","message":message,"param":param,"code":null}}))).into_response()
}

/// Project public errors into the Responses envelope without losing HTTP
/// status, retry hints or request identifiers. Never copy an unknown backend
/// payload.
pub async fn normalize_error(response: Response) -> Response {
    if response.status().is_success() {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    let status = parts.status;
    let bytes = to_bytes(body, 64 * 1024).await.unwrap_or_default();
    let parsed = serde_json::from_slice::<Value>(&bytes).unwrap_or_default();
    let public = &parsed["error"];
    let default = status.canonical_reason().unwrap_or("Request failed");
    let message = public["message"]
        .as_str()
        .or_else(|| parsed["message"].as_str())
        .or_else(|| {
            if parsed.is_null() && status.is_client_error() {
                std::str::from_utf8(&bytes).ok()
            } else {
                None
            }
        })
        .filter(|s| !s.is_empty())
        .unwrap_or(default);
    let kind = match status {
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
        _ if status.is_client_error() => "invalid_request_error",
        _ => "server_error",
    };
    let envelope = json!({"error":{"type":kind, "message":message, "param":public["param"],"code":public["code"]}});
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.remove(header::CONTENT_ENCODING);
    parts
        .headers
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Response::from_parts(parts, Body::from(envelope.to_string()))
}

#[cfg(test)]
mod tests;
