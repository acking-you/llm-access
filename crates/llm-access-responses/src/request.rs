use serde_json::{json, Map, Value};

/// Normalize one user-facing reasoning effort without guessing future values.
pub(crate) fn normalize_reasoning_effort(value: &str) -> Option<String> {
    let value = value.trim().to_ascii_lowercase();
    if value.is_empty() {
        return None;
    }
    Some(match value.as_str() {
        "extra_high" => "xhigh".to_string(),
        "persistent" => "disabled".to_string(),
        _ => value,
    })
}

/// Recursively normalize a tool's JSON-Schema into the upstream-accepted shape.
///
/// For a Responses fallback, this rewrites a `"$ref": "X[]"` shorthand into a
/// proper `array`/`items` schema; guarantees every `"type": "object"` node
/// carries a `properties` map (the upstream rejects objects without one); and
/// recurses through `items`, `additionalProperties`, `not`, the
/// `allOf`/`anyOf`/`oneOf`/`prefixItems` arrays, and the `$defs`/`definitions`
/// maps. Non-object/array values pass through unchanged.
pub(crate) fn normalize_tool_parameters_schema(value: Value) -> Value {
    match value {
        Value::Object(mut obj) => {
            if let Some(array_ref) = obj
                .get("$ref")
                .and_then(Value::as_str)
                .map(str::trim)
                .and_then(|reference| reference.strip_suffix("[]"))
                .filter(|reference| !reference.is_empty())
            {
                let mut rewritten = Map::new();
                rewritten.insert("type".to_string(), Value::String("array".to_string()));
                rewritten.insert(
                    "items".to_string(),
                    normalize_tool_parameters_schema(json!({ "$ref": array_ref })),
                );
                for (key, child) in obj {
                    if key == "$ref" {
                        continue;
                    }
                    rewritten.insert(key, normalize_tool_parameters_schema(child));
                }
                return Value::Object(rewritten);
            }

            if obj
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|schema_type| schema_type == "object")
            {
                match obj.get_mut("properties") {
                    Some(Value::Object(properties)) => {
                        for child in properties.values_mut() {
                            *child = normalize_tool_parameters_schema(child.take());
                        }
                    },
                    Some(other) => {
                        *other = Value::Object(Map::new());
                    },
                    None => {
                        obj.insert("properties".to_string(), Value::Object(Map::new()));
                    },
                }
            }

            for key in ["items", "additionalProperties", "not"] {
                if let Some(child) = obj.get_mut(key) {
                    *child = normalize_tool_parameters_schema(child.take());
                }
            }
            for key in ["allOf", "anyOf", "oneOf", "prefixItems"] {
                if let Some(Value::Array(items)) = obj.get_mut(key) {
                    for item in items {
                        *item = normalize_tool_parameters_schema(item.take());
                    }
                }
            }
            for key in ["$defs", "definitions"] {
                if let Some(Value::Object(defs)) = obj.get_mut(key) {
                    for schema in defs.values_mut() {
                        *schema = normalize_tool_parameters_schema(schema.take());
                    }
                }
            }
            Value::Object(obj)
        },
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(normalize_tool_parameters_schema)
                .collect(),
        ),
        other => other,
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
