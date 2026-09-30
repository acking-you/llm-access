//! Connection-scoped Responses interruption, separate from generation
//! admission.

use serde_json::Value;

/// Return true only for a valid interrupt targeting this connection's active
/// response.
pub(super) fn validate_interrupt(
    text: &str,
    active_response: Option<&str>,
) -> Result<bool, String> {
    let Ok(value) = serde_json::from_str::<Value>(text) else { return Ok(false) };
    if value.get("type").and_then(Value::as_str) != Some("response.interrupt") {
        return Ok(false);
    }
    let root = value.as_object().expect("typed interrupt is an object");
    if root
        .keys()
        .any(|key| !matches!(key.as_str(), "type" | "response_id" | "mode"))
    {
        return Err("response.interrupt contains unsupported fields".into());
    }
    if value.get("mode").and_then(Value::as_str) != Some("discard_partial_items") {
        return Err("response.interrupt mode must be discard_partial_items".into());
    }
    let id = value
        .get("response_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or("response.interrupt requires a non-empty response_id")?;
    if active_response != Some(id) {
        return Err("response.interrupt must target the active response on this websocket".into());
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn interrupts_cannot_target_another_response_or_smuggle_generation_fields() {
        let mut value = json!({"type":"response.interrupt","response_id":"resp-a","mode":"discard_partial_items"});
        assert_eq!(validate_interrupt(&value.to_string(), Some("resp-a")), Ok(true));
        assert!(validate_interrupt(&value.to_string(), None).is_err());
        assert!(validate_interrupt(&value.to_string(), Some("resp-b")).is_err());
        value["model"] = json!("gpt-6.1-sol");
        assert!(validate_interrupt(&value.to_string(), Some("resp-a")).is_err());
        assert_eq!(validate_interrupt(r#"{"type":"response.create"}"#, None), Ok(false));
    }
}
