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
    // JSON object keys are always strings. This common record annotation adds
    // no constraint, and Google's typed Schema has no propertyNames field.
    if object.get("propertyNames").is_some_and(|value| {
        *value == true || *value == json!({}) || *value == json!({"type":"string"})
    }) {
        object.remove("propertyNames");
    }
    // Google Schema encodes scalar enum values as strings even when type is
    // BOOLEAN/INTEGER/NUMBER. Keep the type so values retain their JSON type
    // when Cloud Code reconstructs the Claude input_schema.
    let kind = object
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let scalar_enum = object
        .get("enum")
        .and_then(Value::as_array)
        .is_some_and(|values| {
            !values.is_empty()
                && values.iter().all(|value| match kind {
                    "boolean" => value.is_boolean(),
                    "integer" => value.is_i64() || value.is_u64(),
                    "number" => value.is_number(),
                    _ => false,
                })
        });
    if scalar_enum && let Some(values) = object.get_mut("enum").and_then(Value::as_array_mut) {
        for value in values {
            *value = Value::String(value.to_string());
        }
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
    // A singleton enum expresses a string const in Google's typed Schema.
    // Non-string constants have no typed Google Schema equivalent; preserve the
    // constraint as model-facing prose instead of sending an unknown field.
    if let Some(value) = object
        .get("const")
        .filter(|value| value.is_string())
        .cloned()
    {
        let compatible = object.get("enum").is_none_or(|values| {
            values
                .as_array()
                .is_some_and(|values| values.contains(&value))
        });
        if compatible {
            object.entry("type").or_insert_with(|| json!("string"));
            object.remove("const");
            object.insert("enum".into(), json!([value]));
        }
    } else if let Some(value) = object.remove("const") {
        let description = object.entry("description").or_insert_with(|| json!(""));
        *description = json!(format!(
            "{} [JSON Schema constraint: const={value}]",
            description.as_str().unwrap_or_default()
        ));
    }
    // JSON Schema permits a type array; Google Schema's type is a scalar enum.
    // Keep all alternatives and all sibling constraints when expressing the union.
    if let Some(types) = object.get("type").and_then(Value::as_array).cloned() {
        let non_null: Vec<_> = types
            .iter()
            .filter(|kind| *kind != "null")
            .cloned()
            .collect();
        if non_null.len() == 1
            && types.iter().all(Value::is_string)
            && !object.contains_key("enum")
            && !object.contains_key("const")
            && !object.contains_key("nullable")
        {
            object.insert("type".into(), non_null[0].clone());
            if types.iter().any(|kind| kind == "null") {
                object.insert("nullable".into(), json!(true));
            }
        } else if !types.is_empty()
            && types.iter().all(Value::is_string)
            && !object.contains_key("anyOf")
        {
            object.remove("type");
            object.insert(
                "anyOf".into(),
                Value::Array(types.into_iter().map(|kind| json!({"type":kind})).collect()),
            );
        }
    }
    // A record with a single unanchored match-all pattern and no named fields
    // has exactly the same key/value constraints as additionalProperties.
    // Other regex maps cannot be represented by Google's Schema contract.
    let no_named_properties = object.get("properties").is_none_or(|properties| {
        properties
            .as_object()
            .is_some_and(|properties| properties.is_empty())
    });
    if let Some(patterns) = object
        .get("patternProperties")
        .and_then(Value::as_object)
        .cloned()
    {
        let match_all =
            patterns.len() == 1 && (patterns.contains_key(".*") || patterns.contains_key("^(.*)$"));
        if no_named_properties && match_all {
            let value = patterns.values().next().cloned().expect("one pattern");
            object.remove("patternProperties");
            object.insert("additionalProperties".into(), value);
        } else {
            object.remove("patternProperties");
            let description = object.entry("description").or_insert_with(|| json!(""));
            *description = json!(format!(
                "{} [JSON Schema constraint: patternProperties omitted by Google Schema transport]",
                description.as_str().unwrap_or_default()
            ));
        }
    }
    // Google Schema has no uniqueness constraint for arrays.
    if object
        .remove("uniqueItems")
        .as_ref()
        .is_some_and(|value| value.as_bool() == Some(true))
    {
        let description = object.entry("description").or_insert_with(|| json!(""));
        *description = json!(format!(
            "{} [JSON Schema constraint: uniqueItems=true]",
            description.as_str().unwrap_or_default()
        ));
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

/// Reject constraints that the typed Claude transport cannot represent rather
/// than silently deleting them or consuming an upstream attempt with invalid
/// JSON.
pub(super) fn validate_claude_schema(schema: &Value, path: &str) -> anyhow::Result<()> {
    let Some(object) = schema.as_object() else { return Ok(()) };
    for field in ["const", "patternProperties", "uniqueItems", "propertyNames"] {
        anyhow::ensure!(
            !object.contains_key(field),
            "Antigravity Claude schema normalization left unsupported `{field}` at {path}"
        );
    }
    anyhow::ensure!(
        object.get("enum").is_none_or(|values| values
            .as_array()
            .is_some_and(|values| values.iter().all(Value::is_string))),
        "Antigravity Claude cannot represent non-scalar enum values at {path}"
    );
    anyhow::ensure!(
        !object.get("type").is_some_and(Value::is_array),
        "Antigravity Claude cannot represent the combined type union at {path}"
    );
    for field in ["properties", "defs"] {
        if let Some(children) = object.get(field).and_then(Value::as_object) {
            for (name, child) in children {
                validate_claude_schema(child, &format!("{path}/{field}/{name}"))?;
            }
        }
    }
    for field in ["anyOf", "oneOf", "allOf", "prefixItems"] {
        if let Some(children) = object.get(field).and_then(Value::as_array) {
            for (index, child) in children.iter().enumerate() {
                validate_claude_schema(child, &format!("{path}/{field}/{index}"))?;
            }
        }
    }
    for field in
        ["items", "additionalProperties", "not", "if", "then", "else", "contains", "propertyNames"]
    {
        if let Some(child) = object.get(field) {
            validate_claude_schema(child, &format!("{path}/{field}"))?;
        }
    }
    Ok(())
}

/// A recursive union of all JSON value types also permits any JSON value as
/// an object's property value. Express that exact constraint with `true`.
/// Gemini otherwise mistakes additionalProperties recursion for a required
/// reference cycle, even though the empty object terminates the recursion.
pub(super) fn gemini_parameters(schema: &mut Value) {
    let Some(definitions) = schema.get_mut("$defs").and_then(Value::as_object_mut) else {
        return;
    };
    for (name, definition) in definitions {
        let reference =
            json!({"$ref":format!("#/$defs/{}", name.replace('~', "~0").replace('/', "~1"))});
        let Some(object) = definition
            .as_object_mut()
            .filter(|object| object.len() == 1)
        else {
            continue;
        };
        let Some(branches) = object.get_mut("anyOf").and_then(Value::as_array_mut) else {
            continue;
        };
        let scalar_types = ["string", "number", "boolean", "null"];
        let array = json!({"type":"array","items":reference});
        let record = json!({"type":"object","additionalProperties":reference});
        let record_with_properties =
            json!({"type":"object","properties":{},"additionalProperties":reference});
        if branches.len() == 6
            && scalar_types
                .iter()
                .all(|kind| branches.contains(&json!({"type":kind})))
            && branches.contains(&array)
            && let Some(record) = branches
                .iter_mut()
                .find(|branch| **branch == record || **branch == record_with_properties)
        {
            record["additionalProperties"] = json!(true);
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
    fn scalar_enums_use_google_wire_strings_and_redundant_key_types_are_removed() {
        let mut schema = json!({"type":"object","properties":{
            "return":{"type":"boolean","enum":[true]},
            "count":{"type":"integer","enum":[1,2]},
            "ratio":{"type":"number","enum":[1.5]},
            "labels":{"type":"object","propertyNames":{"type":"string"},"additionalProperties":{"type":"string"}},
            "propertyNames":{"type":"string","default":"enum"},
            "literal":{"type":"object","default":{"propertyNames":{"type":"string"},"enum":[true]}}
        }});
        let literal = schema["properties"]["literal"].clone();
        claude_parameters(&mut schema);
        validate_claude_schema(&schema, "test").unwrap();
        assert_eq!(schema["properties"]["return"], json!({"type":"boolean","enum":["true"]}));
        assert_eq!(schema["properties"]["count"], json!({"type":"integer","enum":["1","2"]}));
        assert_eq!(schema["properties"]["ratio"], json!({"type":"number","enum":["1.5"]}));
        assert_eq!(
            schema["properties"]["labels"],
            json!({"type":"object","additionalProperties":{"type":"string"}})
        );
        assert_eq!(schema["properties"]["literal"], literal);
        assert!(schema["properties"].get("propertyNames").is_some());
        let mut restricted = json!({"type":"object","propertyNames":{"pattern":"^x-"}});
        claude_parameters(&mut restricted);
        assert_eq!(restricted["propertyNames"], json!({"pattern":"^x-"}));
        assert!(validate_claude_schema(&restricted, "test").is_err());
        assert!(validate_claude_schema(&json!({"enum":[null]}), "test").is_err());
        let mut mixed = json!({"type":["string","boolean"],"enum":["yes",true]});
        claude_parameters(&mut mixed);
        assert!(validate_claude_schema(&mixed, "test").is_err());
    }

    #[test]
    fn recursive_json_values_keep_all_values_without_a_required_record_cycle() {
        let mut schema = json!({"type":"object","properties":{"value":{"$ref":"#/$defs/value"}},"$defs":{
            "value":{"anyOf":[{"type":"string"},{"type":"number"},{"type":"boolean"},{"type":"null"},
                {"type":"array","items":{"$ref":"#/$defs/value"}},
                {"type":"object","properties":{},"additionalProperties":{"$ref":"#/$defs/value"}}]}
        }});
        let original = schema.clone();
        gemini_parameters(&mut schema);
        assert_eq!(schema["$defs"]["value"]["anyOf"][5]["additionalProperties"], true);
        schema["$defs"]["value"]["anyOf"][5]["additionalProperties"] =
            json!({"$ref":"#/$defs/value"});
        assert_eq!(schema, original, "all other constraints and recursion must remain intact");
        for mutation in ["restricted_string", "restricted_object", "missing_null"] {
            let mut restricted = original.clone();
            match mutation {
                "restricted_string" => {
                    restricted["$defs"]["value"]["anyOf"][0]["maxLength"] = json!(10)
                },
                "restricted_object" => {
                    restricted["$defs"]["value"]["anyOf"][5]["minProperties"] = json!(1)
                },
                _ => {
                    restricted["$defs"]["value"]["anyOf"]
                        .as_array_mut()
                        .unwrap()
                        .remove(3);
                },
            }
            let expected = restricted.clone();
            gemini_parameters(&mut restricted);
            assert_eq!(restricted, expected, "{mutation} is not an unconstrained JSON value");
        }
    }

    #[test]
    fn scalar_constants_nullable_types_and_record_maps_keep_their_constraints() {
        let mut schema = json!({"type":"object", "properties": {
            "tag": {"type":"string","const":"file", "enum":["file","review"]},
            "optional": {"type":["string","null"], "minLength":2},
            "union": {"type":["string","integer"]},
            "restricted": {"type":["string","null"],"enum":["allowed"]},
            "labels": {"type":"object","patternProperties":{".*":{"type":"string", "const":"yes"}},"additionalProperties":false},
            "const": {"type":"string","default":"const"},
            "literal": {"type":"object","default":{"const":"literal","patternProperties":true}}
        }});
        claude_parameters(&mut schema);
        validate_claude_schema(&schema, "tools/test").unwrap();
        assert_eq!(schema["properties"]["tag"], json!({"type":"string","enum":["file"]}));
        assert_eq!(
            schema["properties"]["optional"],
            json!({"type":"string","nullable":true,"minLength":2})
        );
        assert_eq!(
            schema["properties"]["union"],
            json!({"anyOf":[{"type":"string"},{"type":"integer"}]})
        );
        assert_eq!(
            schema["properties"]["labels"],
            json!({"type":"object","additionalProperties":{"type":"string","enum":["yes"]}})
        );
        assert_eq!(
            schema["properties"]["restricted"],
            json!({"anyOf":[{"type":"string"},{"type":"null"}],"enum":["allowed"]})
        );
        assert_eq!(schema["properties"]["const"]["default"], "const");
        assert_eq!(
            schema["properties"]["literal"]["default"],
            json!({"const":"literal","patternProperties":true})
        );
    }

    #[test]
    fn unsupported_constraints_are_normalized_before_google_schema_validation() {
        let mut schema = json!({"type":"object","properties":{"payload":{
            "type":"object","patternProperties":{"^x-":{"type":"string"}},"uniqueItems":true,
            "const":true
        },"plain_array":{"type":"array","uniqueItems":false}}});
        claude_parameters(&mut schema);
        validate_claude_schema(&schema, "tools/test").unwrap();
        assert!(
            schema["properties"]["payload"]
                .get("patternProperties")
                .is_none()
        );
        assert!(schema["properties"]["payload"].get("uniqueItems").is_none());
        assert!(
            schema["properties"]["payload"]["description"]
                .as_str()
                .unwrap()
                .contains("const=true")
        );
        assert!(
            schema["properties"]["plain_array"]
                .get("uniqueItems")
                .is_none()
        );
        assert!(
            schema["properties"]["plain_array"]
                .get("description")
                .is_none()
        );
    }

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
