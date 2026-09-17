//! Cloud Code's Claude adapter consumes the Google Schema proto, whereas
//! Gemini accepts full JSON Schema in parametersJsonSchema.
use serde_json::{Value, json};

/// Keep reference graphs compact, including recursive definitions. Expanding
/// refs can grow exponentially and is unnecessary: Google's Schema supports
/// `defs` and `ref` with `#/defs/...` paths.
/// https://cloud.google.com/vertex-ai/generative-ai/docs/reference/rest/v1/Schema
pub(super) fn claude_parameters(schema: &mut Value) {
    let Some(object) = schema.as_object_mut() else { return };
    // `encrypted` is a client annotation, not a Google Schema field. Only
    // remove annotations at schema nodes, never property names or literals.
    for field in
        ["$schema", "$id", "$anchor", "$dynamicAnchor", "$vocabulary", "$comment", "encrypted"]
    {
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
    // Cloud Code's Claude adapter produces invalid input_schema for nested
    // object anyOf. Discriminated/closed object variants are mutually
    // exclusive, so oneOf is an equivalent encoding, with every branch kept.
    if !object.contains_key("oneOf")
        && object
            .get("anyOf")
            .and_then(Value::as_array)
            .is_some_and(|branches| {
                // Bound pairwise equivalence checks; leave unusually large
                // schemas unchanged rather than doing quadratic request work.
                (2..=64).contains(&branches.len())
                    && branches.iter().all(|branch| branch["type"] == "object")
                    && branches.iter().enumerate().all(|(index, left)| {
                        branches[index + 1..]
                            .iter()
                            .all(|right| disjoint_objects(left, right))
                    })
            })
    {
        let branches = object.remove("anyOf").expect("checked object union");
        object.insert("oneOf".into(), branches);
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

fn disjoint_objects(left: &Value, right: &Value) -> bool {
    let forbidden_required = |a: &Value, b: &Value| {
        b["additionalProperties"] == false
            && b.get("patternProperties").is_none()
            && required_properties(a).any(|name| {
                b.get("properties")
                    .and_then(|properties| properties.get(name))
                    .is_none()
            })
    };
    if forbidden_required(left, right) || forbidden_required(right, left) {
        return true;
    }
    required_properties(left).any(|name| {
        if !required_properties(right).any(|value| value == name) {
            return false;
        }
        let left_values = left["properties"][name]["enum"].as_array();
        let right_values = right["properties"][name]["enum"].as_array();
        matches!((left_values, right_values), (Some(a), Some(b)) if !a.is_empty() && !b.is_empty() && a.iter().all(|value| !b.contains(value)))
    })
}

fn required_properties(schema: &Value) -> impl Iterator<Item = &str> {
    schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encryption_annotations_are_removed_only_at_schema_nodes() {
        let mut schema = json!({"type":"object", "encrypted":true,
            "$defs":{"secret":{"type":"string","encrypted":true}},
            "properties":{
                "encrypted":{"type":"boolean","encrypted":false},
                "nested":{"type":"array","items":{"anyOf":[
                    {"type":"string","encrypted":true},
                    {"type":"number","encrypted":false}
                ]}},
                "data":{"type":"object","default":{"encrypted":true},
                    "example":{"encrypted":"literal"}}
            }, "required":["encrypted"]});
        claude_parameters(&mut schema);
        assert!(schema.get("encrypted").is_none());
        assert_eq!(schema["defs"]["secret"], json!({"type":"string"}));
        assert_eq!(schema["properties"]["encrypted"], json!({"type":"boolean"}));
        assert_eq!(schema["required"], json!(["encrypted"]));
        assert_eq!(
            schema["properties"]["nested"]["items"]["anyOf"],
            json!([{"type":"string"},{"type":"number"}])
        );
        assert_eq!(schema["properties"]["data"]["default"], json!({"encrypted":true}));
        assert_eq!(schema["properties"]["data"]["example"], json!({"encrypted":"literal"}));
    }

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

    #[test]
    fn exclusive_object_unions_use_one_of_without_dropping_variants() {
        let mut schema = json!({"anyOf":[
            {"type":"object", "properties":{"type":{"type":"string", "enum":["file"]}}, "required":["type"]},
            {"type":"object", "properties":{"type":{"type":"string", "enum":["review"]}}, "required":["type"], "additionalProperties":false},
            {"type":"object", "properties":{"type":{"type":"string", "enum":["review"]}, "base":{"type":"string"}}, "required":["type","base"], "additionalProperties":false}
        ]});
        let branches = schema["anyOf"].clone();
        claude_parameters(&mut schema);
        assert!(schema.get("anyOf").is_none());
        assert_eq!(schema["oneOf"], branches);
        assert_eq!(schema["type"], "object");
    }
}
