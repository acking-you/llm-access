//! The caller's model identifies the whole route, not an individual fallback
//! node. Restore only protocol model fields after upstream usage observation.

use axum::{body::Bytes, http::HeaderMap};
use serde_json::Value;

pub(super) fn restore_json(body: &[u8], requested_model: Option<&str>) -> Option<Bytes> {
    let model = requested_model.filter(|model| !model.is_empty())?;
    let mut value: Value = serde_json::from_slice(body).ok()?;
    restore_value(&mut value, model)
        .then(|| Bytes::from(serde_json::to_vec(&value).expect("JSON value serializes")))
}

pub(super) fn restore_value(value: &mut Value, model: &str) -> bool {
    let mut changed = false;
    // Buffered Chat/Messages/Responses, Chat chunks, Responses lifecycle
    // events and Anthropic message_start. Never recurse into tool arguments,
    // generated JSON, metadata, reasoning or content blocks.
    for pointer in ["/model", "/response/model", "/message/model"] {
        if let Some(field) = value.pointer_mut(pointer) {
            if field.as_str() != Some(model) {
                *field = Value::String(model.to_owned());
                changed = true;
            }
        }
    }
    changed
}

pub(super) fn restore_headers(headers: &mut HeaderMap, requested_model: Option<&str>) {
    if let Some(model) = requested_model.filter(|model| !model.is_empty()) {
        if headers.contains_key("openai-model") {
            headers.remove("openai-model");
            if let Ok(model) = model.parse() {
                headers.insert("openai-model", model);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn protocol_identity_is_independent_of_upstream_alias_and_generated_content() {
        let content =
            json!({"model":"actual-vendor-version","input":{"model":"actual-vendor-version"}});
        for (value, expected) in [
            (
                json!({"model":"actual-vendor-version","choices":[{"message":{"content":content}}]}),
                json!({"model":"public-model","choices":[{"message":{"content":content}}]}),
            ),
            (
                json!({"type":"message_start","message":{"model":"actual-vendor-version","content":[content]}}),
                json!({"type":"message_start","message":{"model":"public-model","content":[content]}}),
            ),
            (
                json!({"type":"response.completed","response":{"model":"actual-vendor-version","output":[content],"metadata":content}}),
                json!({"type":"response.completed","response":{"model":"public-model","output":[content],"metadata":content}}),
            ),
        ] {
            let wire = serde_json::to_vec(&value).expect("JSON");
            let restored = restore_json(&wire, Some("public-model")).expect("restored");
            assert_eq!(serde_json::from_slice::<Value>(&restored).expect("JSON"), expected);
            assert!(restore_json(&restored, Some("public-model")).is_none());
        }
        for body in [b"[DONE]".as_slice(), br#"{"delta":"actual-vendor-version"}"#, b"not JSON"] {
            assert!(restore_json(body, Some("public-model")).is_none());
        }
        assert!(restore_json(br#"{"model":"upstream"}"#, None).is_none());
    }

    #[test]
    fn model_header_uses_the_same_public_identity() {
        let mut headers = HeaderMap::new();
        headers.insert("openai-model", "upstream-alias".parse().expect("header"));
        headers.insert("x-request-id", "upstream-request".parse().expect("header"));
        restore_headers(&mut headers, Some("public-model"));
        assert_eq!(headers["openai-model"], "public-model");
        assert_eq!(headers["x-request-id"], "upstream-request");
    }
}
