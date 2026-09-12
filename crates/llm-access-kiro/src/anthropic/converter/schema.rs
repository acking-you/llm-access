//! JSON-schema normalization for tool parameters and multimodal
//! tool-schema compatibility checks (some schema keywords are rejected by the
//! upstream when images are present).

use std::collections::BTreeMap;

use super::MULTIMODAL_UNSUPPORTED_SCHEMA_KEYWORDS;
use crate::wire::{InputSchema, Tool};

pub fn permissive_object_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "properties": {},
        "required": [],
        "additionalProperties": true
    })
}

// Ensures a JSON schema object has all required top-level fields
// (type, properties, required, additionalProperties) so Kiro's
// tool validation does not reject it.
pub fn normalize_json_schema(schema: serde_json::Value) -> serde_json::Value {
    let serde_json::Value::Object(mut obj) = schema else {
        return permissive_object_schema();
    };
    if obj
        .get("type")
        .and_then(|v| v.as_str())
        .is_none_or(|s| s.is_empty())
    {
        obj.insert("type".to_string(), serde_json::Value::String("object".to_string()));
    }
    match obj.get("properties") {
        Some(serde_json::Value::Object(_)) => {},
        _ => {
            obj.insert("properties".to_string(), serde_json::Value::Object(serde_json::Map::new()));
        },
    }
    let required = match obj.remove("required") {
        Some(serde_json::Value::Array(items)) => serde_json::Value::Array(
            items
                .into_iter()
                .filter_map(|value| value.as_str().map(|text| serde_json::json!(text)))
                .collect(),
        ),
        _ => serde_json::Value::Array(Vec::new()),
    };
    obj.insert("required".to_string(), required);
    match obj.get("additionalProperties") {
        Some(serde_json::Value::Bool(_)) | Some(serde_json::Value::Object(_)) => {},
        _ => {
            obj.insert("additionalProperties".to_string(), serde_json::Value::Bool(true));
        },
    }
    serde_json::Value::Object(obj)
}

/// Bedrock's custom-tool dialect rejects composition keywords at the root of
/// `inputSchema`, even though Anthropic clients commonly use a root union for
/// tool arguments.  Preserve the useful object shape by merging the object
/// branches into one permissive object.  Nested composition remains intact.
pub fn normalize_tool_input_schema(schema: serde_json::Value) -> serde_json::Value {
    let mut schema = normalize_json_schema(schema);
    let serde_json::Value::Object(obj) = &mut schema else {
        return schema;
    };
    let keyword = ["anyOf", "oneOf", "allOf"]
        .into_iter()
        .find(|key| obj.contains_key(*key));
    let Some(keyword) = keyword else {
        return schema;
    };
    let Some(serde_json::Value::Array(branches)) = obj.remove(keyword) else {
        return schema;
    };
    let definitions = obj
        .get("$defs")
        .cloned()
        .or_else(|| obj.get("definitions").cloned());
    let mut merged_properties = obj
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .cloned()
        .unwrap_or_default();
    let existing_required = obj
        .get("required")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut branch_required = Vec::new();
    let mut all_object_branches = true;
    for branch in branches
        .into_iter()
        .flat_map(|branch| expand_schema_branches(branch, definitions.as_ref()))
    {
        let Some(branch) = branch.as_object() else {
            all_object_branches = false;
            continue;
        };
        if let Some(properties) = branch
            .get("properties")
            .and_then(serde_json::Value::as_object)
        {
            merged_properties.extend(properties.clone());
        }
        branch_required.push(
            branch
                .get("required")
                .and_then(serde_json::Value::as_array)
                .cloned()
                .unwrap_or_default(),
        );
    }
    if !all_object_branches {
        return schema;
    }
    let mut required = existing_required;
    if keyword == "allOf" {
        for items in &branch_required {
            required.extend(items.iter().cloned());
        }
    } else if let Some(first) = branch_required.first() {
        required.extend(
            first
                .iter()
                .filter(|candidate| {
                    branch_required
                        .iter()
                        .all(|items| items.contains(candidate))
                })
                .cloned(),
        );
    }
    required.sort_by_key(|value| value.to_string());
    required.dedup();
    obj.insert("type".to_string(), serde_json::json!("object"));
    obj.insert("properties".to_string(), serde_json::Value::Object(merged_properties));
    obj.insert("required".to_string(), serde_json::Value::Array(required));
    // A union branch may set this to false while another branch has different
    // fields.  The merged object must accept fields from every branch.
    obj.insert("additionalProperties".to_string(), serde_json::json!(true));
    schema
}

fn resolve_local_schema_ref(
    value: serde_json::Value,
    definitions: Option<&serde_json::Value>,
) -> serde_json::Value {
    let Some(reference) = value.get("$ref").and_then(serde_json::Value::as_str) else {
        return value;
    };
    let Some(definitions) = definitions.and_then(serde_json::Value::as_object) else {
        return value;
    };
    let Some(name) = reference
        .strip_prefix("#/$defs/")
        .or_else(|| reference.strip_prefix("#/definitions/"))
    else {
        return value;
    };
    definitions.get(name).cloned().unwrap_or(value)
}

fn expand_schema_branches(
    value: serde_json::Value,
    definitions: Option<&serde_json::Value>,
) -> Vec<serde_json::Value> {
    let value = resolve_local_schema_ref(value, definitions);
    let Some(object) = value.as_object() else {
        return vec![value];
    };
    for keyword in ["anyOf", "oneOf", "allOf"] {
        if let Some(serde_json::Value::Array(branches)) = object.get(keyword) {
            return branches
                .iter()
                .cloned()
                .flat_map(|branch| expand_schema_branches(branch, definitions))
                .collect();
        }
    }
    vec![value]
}

pub fn collect_schema_keywords(value: &serde_json::Value, counts: &mut BTreeMap<String, usize>) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, child) in map {
                if MULTIMODAL_UNSUPPORTED_SCHEMA_KEYWORDS.contains(&key.as_str()) {
                    *counts.entry(key.clone()).or_default() += 1;
                }
                collect_schema_keywords(child, counts);
            }
        },
        serde_json::Value::Array(items) => {
            for child in items {
                collect_schema_keywords(child, counts);
            }
        },
        _ => {},
    }
}

fn schema_contains_multimodal_unsupported_keywords(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(map) => map.iter().any(|(key, child)| {
            MULTIMODAL_UNSUPPORTED_SCHEMA_KEYWORDS.contains(&key.as_str())
                || schema_contains_multimodal_unsupported_keywords(child)
        }),
        serde_json::Value::Array(items) => items
            .iter()
            .any(schema_contains_multimodal_unsupported_keywords),
        _ => false,
    }
}

fn content_value_contains_image(content: &serde_json::Value) -> bool {
    let serde_json::Value::Array(items) = content else {
        return false;
    };
    items.iter().any(|item| {
        let Some(block_type) = item.get("type").and_then(|value| value.as_str()) else {
            return false;
        };
        match block_type {
            "image" => true,
            "tool_result" => item
                .get("content")
                .is_some_and(content_value_contains_image),
            _ => false,
        }
    })
}

pub fn request_message_contains_image(message: &crate::anthropic::types::Message) -> bool {
    content_value_contains_image(&message.content)
}

pub fn apply_multimodal_tool_schema_compatibility(tools: &mut [Tool], has_images: bool) {
    if !has_images {
        return;
    }
    for tool in tools {
        let schema = &tool.tool_specification.input_schema.json;
        if schema_contains_multimodal_unsupported_keywords(schema) {
            tool.tool_specification.input_schema =
                InputSchema::from_json(permissive_object_schema());
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_json_schema_repairs_null_fields() {
        let normalized = normalize_json_schema(serde_json::json!({
            "type": null,
            "properties": null,
            "required": null,
            "additionalProperties": null
        }));

        assert_eq!(normalized["type"], "object");
        assert_eq!(normalized["properties"], serde_json::json!({}));
        assert_eq!(normalized["required"], serde_json::json!([]));
        assert_eq!(normalized["additionalProperties"], serde_json::json!(true));
    }

    #[test]
    fn normalize_tool_input_schema_merges_root_union_object_branches() {
        let normalized = normalize_tool_input_schema(serde_json::json!({
            "anyOf": [
                {"type": "object", "properties": {"command": {"type": "string"}}, "required": ["command"]},
                {"type": "object", "properties": {"cmd": {"type": "string"}}, "required": ["cmd"]}
            ]
        }));

        assert_eq!(normalized["type"], "object");
        assert!(normalized["properties"].get("command").is_some());
        assert!(normalized["properties"].get("cmd").is_some());
        assert!(normalized.get("anyOf").is_none());
        assert_eq!(normalized["required"], serde_json::json!([]));
    }

    #[test]
    fn normalize_tool_input_schema_resolves_root_refs_before_merging() {
        let normalized = normalize_tool_input_schema(serde_json::json!({
            "$defs": {
                "a": {"type": "object", "properties": {"a": {"type": "string"}}, "required": ["a"]},
                "b": {"oneOf": [{"type": "object", "properties": {"b": {"type": "string"}}}, {"type": "object", "properties": {"c": {"type": "string"}}}]}
            },
            "oneOf": [{"$ref": "#/$defs/a"}, {"$ref": "#/$defs/b"}]
        }));

        assert!(normalized["properties"].get("a").is_some());
        assert!(normalized["properties"].get("b").is_some());
        assert!(normalized["properties"].get("c").is_some());
        assert!(normalized.get("oneOf").is_none());
    }
}
