//! Cloud Code's Claude adapter consumes the Google Schema proto, whereas
//! Gemini accepts full JSON Schema in parametersJsonSchema.
use serde_json::{Value, json};

/// Keep reference graphs compact, including recursive definitions. Expanding
/// refs can grow exponentially and is unnecessary: Google's Schema supports
/// `defs` and `ref` with `#/defs/...` paths.
/// https://cloud.google.com/vertex-ai/generative-ai/docs/reference/rest/v1/Schema
pub(super) fn claude_parameters(schema: &mut Value) {
    let Some(object) = schema.as_object_mut() else { return };
    for field in ["$schema", "$id", "$anchor", "$dynamicAnchor", "$vocabulary", "$comment"] {
        object.remove(field);
    }
    if let Some(definitions) = object.remove("$defs") {
        object.insert("defs".into(), definitions);
    }
    if let Some(mut reference) = object.remove("$ref") {
        if let Some(value) = reference.as_str()
            && let Some(tail) = value.strip_prefix("#/$defs/")
        {
            reference = json!(format!("#/defs/{tail}"));
        }
        object.insert("ref".into(), reference);
    }
    // Schema has inclusive bounds only. Preserve exclusive constraints as
    // instructions instead of sending unknown proto fields.
    for field in ["exclusiveMinimum", "exclusiveMaximum"] {
        if let Some(constraint) = object.remove(field) {
            let description = object.entry("description").or_insert_with(|| json!(""));
            *description = json!(format!(
                "{} [JSON Schema constraint: {field}={constraint}]",
                description.as_str().unwrap_or_default()
            ));
        }
    }
    // Visit schema positions only. Property/definition names and literal
    // default/example data can themselves contain names such as "$schema".
    for field in ["properties", "defs", "patternProperties", "dependentSchemas"] {
        if let Some(children) = object.get_mut(field).and_then(Value::as_object_mut) {
            for child in children.values_mut() {
                claude_parameters(child);
            }
        }
    }
    for field in ["anyOf", "oneOf", "allOf", "prefixItems"] {
        if let Some(children) = object.get_mut(field).and_then(Value::as_array_mut) {
            for child in children {
                claude_parameters(child);
            }
        }
    }
    // Cloud Code's Claude conversion emits an invalid JSON Schema type for
    // an untyped union. When every branch has the same type, making that
    // common type explicit preserves the union's validation semantics.
    if !object.contains_key("type") {
        for field in ["anyOf", "oneOf"] {
            let common = object
                .get(field)
                .and_then(Value::as_array)
                .and_then(|branches| {
                    let kind = branches.first()?.get("type")?.as_str()?;
                    branches
                        .iter()
                        .all(|branch| branch["type"] == kind)
                        .then(|| kind.to_owned())
                });
            if let Some(kind) = common {
                object.insert("type".into(), json!(kind));
                break;
            }
        }
    }
    for field in
        ["items", "additionalProperties", "not", "if", "then", "else", "contains", "propertyNames"]
    {
        if let Some(child) = object.get_mut(field) {
            claude_parameters(child);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn references_and_recursive_definitions_stay_compact() {
        let mut schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {"node": {"type":"object", "properties": {
                "next": {"$ref":"#/$defs/node"},
                "limit": {"type":"integer", "exclusiveMinimum":0}
            }}},
            "type":"object",
            "oneOf":[{"$ref":"#/$defs/node"}],
            "properties": {
                "$schema": {"type":"string"},
                "$ref": {"type":"string", "default":"#/$defs/node"},
                "data": {"type":"object", "default":{"$schema":"literal", "$ref":"literal"}}
            },
            "additionalProperties":false
        });
        claude_parameters(&mut schema);
        assert!(schema.get("$schema").is_none());
        assert!(schema.get("$defs").is_none());
        assert_eq!(schema["oneOf"][0], json!({"ref":"#/defs/node"}));
        assert_eq!(schema["defs"]["node"]["properties"]["next"], json!({"ref":"#/defs/node"}));
        assert!(
            schema["defs"]["node"]["properties"]["limit"]
                .get("exclusiveMinimum")
                .is_none()
        );
        assert!(
            schema["defs"]["node"]["properties"]["limit"]["description"]
                .as_str()
                .unwrap()
                .contains("exclusiveMinimum=0")
        );
        assert_eq!(schema["properties"]["$schema"], json!({"type":"string"}));
        assert_eq!(schema["properties"]["$ref"]["default"], "#/$defs/node");
        assert_eq!(
            schema["properties"]["data"]["default"],
            json!({"$schema":"literal", "$ref":"literal"})
        );
        assert_eq!(schema["additionalProperties"], false);
    }

    #[test]
    fn nested_object_unions_gain_their_common_type_without_losing_branches() {
        let mut schema = json!({"type":"object", "properties": {"target": {
            "anyOf": [
                {"type":"object", "properties":{"local":{"type":"boolean"}}, "required":["local"]},
                {"type":"object", "properties":{"remote":{"type":"string"}}, "required":["remote"]}
            ]
        }}});
        let branches = schema["properties"]["target"]["anyOf"].clone();
        claude_parameters(&mut schema);
        assert_eq!(schema["properties"]["target"]["type"], "object");
        assert_eq!(schema["properties"]["target"]["anyOf"], branches);
    }
}
