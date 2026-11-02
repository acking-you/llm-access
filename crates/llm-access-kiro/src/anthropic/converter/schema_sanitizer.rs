//! Stable IDE 1.2.56 tool-schema transformation. References are relocated only
//! when a nullable-array collapse preserves every referenced target. Runtime
//! tool schemas represent root combinators through a referenced definition.

use serde_json::{json, Map, Value};

type Path = Vec<String>;

#[derive(Default)]
struct Context {
    targets: Vec<Path>,
    saw_ref: bool,
    relocations: Vec<(Path, Path)>,
}

pub(super) fn sanitize(schema: Value) -> Value {
    let Value::Object(mut object) = schema else {
        return json!({"type":"object", "properties":{}});
    };
    if object.is_empty() {
        return json!({"type":"object", "properties":{}});
    }
    if !object.get("required").is_some_and(Value::is_array) {
        object.remove("required");
    }
    let mut context = Context::default();
    collect_refs(&Value::Object(object.clone()), &mut context);
    for key in ["title", "default", "examples", "$id", "$schema"] {
        object.remove(key);
    }
    if !context.saw_ref {
        object.remove("$defs");
        object.remove("definitions");
    }
    if object
        .get("type")
        .is_none_or(|v| v.is_null() || v == "" || v == false)
    {
        object.insert("type".into(), json!("object"));
    }
    for key in ["properties", "$defs", "definitions", "items", "additionalProperties"] {
        if let Some(value) = object.remove(key) {
            let path = vec![key.to_string()];
            object.insert(key.into(), transform(value, &path, &path, &mut context));
        }
    }
    let mut result = Value::Object(object);
    relocate_refs(&mut result, &context.relocations);
    reference_root_combinators(result)
}

/// Runtime rejects inline root combinators but accepts referenced constraints.
/// Keep every constraint, tool argument and definition intact: flattening
/// unions into optional properties would discard exclusivity and branch
/// requirements.
fn reference_root_combinators(mut schema: Value) -> Value {
    let object = schema.as_object_mut().expect("sanitized schema object");
    const COMBINATORS: [&str; 3] = ["allOf", "anyOf", "oneOf"];
    if !COMBINATORS.iter().any(|key| object.contains_key(*key)) {
        return schema;
    }
    if object.get("$defs").is_some_and(|defs| !defs.is_object()) {
        return schema;
    }
    let mut name = "__kiro_root_constraints".to_string();
    let mut suffix = 0;
    while object
        .get("$defs")
        .is_some_and(|defs| defs.get(&name).is_some())
    {
        suffix += 1;
        name = format!("__kiro_root_constraints_{suffix}");
    }
    let mut constraints = Map::new();
    let mut relocations = Vec::new();
    for key in COMBINATORS.into_iter().chain(["$ref"]) {
        if let Some(value) = object.remove(key) {
            constraints.insert(key.into(), value);
            relocations.push((vec![key.into()], vec!["$defs".into(), name.clone(), key.into()]));
        }
    }
    object
        .entry("$defs")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .expect("checked definitions")
        .insert(name.clone(), Value::Object(constraints));
    object.insert("$ref".into(), json!(encode_pointer(&["$defs".into(), name])));
    relocate_refs(&mut schema, &relocations);
    schema
}

fn collect_refs(value: &Value, context: &mut Context) {
    match value {
        Value::Array(items) => items.iter().for_each(|item| collect_refs(item, context)),
        Value::Object(object) => {
            for key in ["$ref", "$dynamicRef", "$recursiveRef"] {
                if let Some(reference) = object.get(key).and_then(Value::as_str) {
                    context.saw_ref = true;
                    if let Some(path) = decode_pointer(reference) {
                        context.targets.push(path);
                    }
                }
            }
            object.values().for_each(|item| collect_refs(item, context));
        },
        _ => {},
    }
}

fn decode_pointer(reference: &str) -> Option<Path> {
    if reference == "#" {
        return Some(Vec::new());
    }
    reference
        .strip_prefix("#/")?
        .split('/')
        .map(|part| {
            let mut bytes = Vec::new();
            let mut input = part.bytes();
            while let Some(byte) = input.next() {
                if byte == b'%' {
                    let high = char::from(input.next()?).to_digit(16)?;
                    let low = char::from(input.next()?).to_digit(16)?;
                    bytes.push((high * 16 + low) as u8);
                } else {
                    bytes.push(byte);
                }
            }
            Some(
                String::from_utf8(bytes)
                    .ok()?
                    .replace("~1", "/")
                    .replace("~0", "~"),
            )
        })
        .collect()
}

fn encode_pointer(path: &[String]) -> String {
    let mut result = "#".to_string();
    for part in path {
        result.push('/');
        for byte in part.replace('~', "~0").replace('/', "~1").bytes() {
            if byte.is_ascii_alphanumeric() || b"-_.!~*'()$".contains(&byte) {
                result.push(char::from(byte));
            } else {
                use std::fmt::Write;
                let _ = write!(result, "%{byte:02X}");
            }
        }
    }
    result
}

fn child(path: &[String], key: impl Into<String>) -> Path {
    let mut result = path.to_vec();
    result.push(key.into());
    result
}

fn wrapper(object: &Map<String, Value>) -> bool {
    object.get("anyOf").is_some_and(Value::is_array)
        && object
            .keys()
            .all(|key| matches!(key.as_str(), "anyOf" | "description" | "title"))
}

#[derive(Default)]
struct Branches {
    real: Vec<(Value, Path)>,
    nullable: bool,
    metadata: Map<String, Value>,
}

fn flatten(items: &[Value], path: &[String], branches: &mut Branches) {
    for (index, value) in items.iter().enumerate() {
        let path = child(path, index.to_string());
        if let Some(object) = value.as_object() {
            if object.get("type").is_some_and(|v| v == "null") {
                branches.nullable = true;
                continue;
            }
            if object
                .get("not")
                .and_then(Value::as_object)
                .is_some_and(Map::is_empty)
            {
                continue;
            }
            if wrapper(object) {
                flatten(
                    object["anyOf"].as_array().expect("checked array"),
                    &child(&path, "anyOf"),
                    branches,
                );
                for key in ["description", "title"] {
                    if let Some(value) = object.get(key) {
                        branches
                            .metadata
                            .entry(key)
                            .or_insert_with(|| value.clone());
                    }
                }
                continue;
            }
        }
        branches.real.push((value.clone(), path));
    }
}

fn transform(
    value: Value,
    source: &[String],
    destination: &[String],
    context: &mut Context,
) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .enumerate()
                .map(|(i, value)| {
                    transform(
                        value,
                        &child(source, i.to_string()),
                        &child(destination, i.to_string()),
                        context,
                    )
                })
                .collect(),
        ),
        Value::Object(object) => {
            if wrapper(&object) {
                let mut branches = Branches::default();
                flatten(
                    object["anyOf"].as_array().expect("checked array"),
                    &child(source, "anyOf"),
                    &mut branches,
                );
                if branches.real.len() == 1 {
                    let (branch, path) = &branches.real[0];
                    let array = branch
                        .get("type")
                        .is_some_and(|v| v == "array" || v == &json!(["array"]));
                    let safe = context
                        .targets
                        .iter()
                        .filter(|target| target.starts_with(source) && target.as_slice() != source)
                        .all(|target| {
                            target.starts_with(path) && (!branches.nullable || target != path)
                        });
                    if array && safe {
                        context
                            .relocations
                            .push((path.clone(), destination.to_vec()));
                        let mut result = transform(branch.clone(), path, destination, context);
                        let result_object = result.as_object_mut().expect("array schema object");
                        if branches.nullable {
                            let ty = result_object.remove("type").expect("array type");
                            let mut types = match ty {
                                Value::Array(types) => types,
                                ty => vec![ty],
                            };
                            if !types.iter().any(|ty| ty == "null") {
                                types.push(json!("null"));
                            }
                            result_object.insert("type".into(), Value::Array(types));
                        }
                        for key in ["description", "title"] {
                            if let Some(value) =
                                branches.metadata.get(key).or_else(|| object.get(key))
                            {
                                result_object.entry(key).or_insert_with(|| value.clone());
                            }
                        }
                        return result;
                    }
                }
            }
            Value::Object(
                object
                    .into_iter()
                    .map(|(key, value)| {
                        let value = transform(
                            value,
                            &child(source, &key),
                            &child(destination, &key),
                            context,
                        );
                        (key, value)
                    })
                    .collect(),
            )
        },
        value => value,
    }
}

fn relocate_refs(value: &mut Value, relocations: &[(Path, Path)]) {
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| relocate_refs(item, relocations)),
        Value::Object(object) => {
            for (key, value) in object {
                if matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef") {
                    if let Some(path) = value.as_str().and_then(decode_pointer) {
                        if let Some((source, destination)) = relocations
                            .iter()
                            .filter(|(source, _)| path.starts_with(source))
                            .max_by_key(|(source, _)| source.len())
                        {
                            let target = destination
                                .iter()
                                .chain(&path[source.len()..])
                                .cloned()
                                .collect::<Path>();
                            *value = json!(encode_pointer(&target));
                        }
                    }
                } else {
                    relocate_refs(value, relocations);
                }
            }
        },
        _ => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nullable_array_relocates_refs_and_preserves_referenced_alternatives() {
        let input = json!({"title":"root", "required":null, "properties":{
            "files":{"anyOf":[{"type":"array","items":{"type":"string"}},{"type":"null"},{"not":{}}]},
            "element":{"$ref":"#/properties/files/anyOf/0/items"}
        }});
        let output = sanitize(input.clone());
        assert_eq!(
            output["properties"]["files"],
            json!({"type":["array","null"],"items":{"type":"string"}})
        );
        assert_eq!(output["properties"]["element"]["$ref"], "#/properties/files/items");
        assert!(output.get("required").is_none());
        let mut protected = input;
        protected["properties"]["element"]["$ref"] = json!("#/properties/files/anyOf/1");
        assert!(sanitize(protected)["properties"]["files"]["anyOf"].is_array());
    }

    #[test]
    fn references_definitions_and_root_unions_keep_their_semantics() {
        let input = json!({"$defs":{"a":{"type":"string"}},"properties":{"a":{"$ref":"#/$defs/a"}},"oneOf":[{"required":["a"]},{"required":["b"]}]});
        let result = sanitize(input.clone());
        assert_eq!(result["$defs"]["a"], input["$defs"]["a"]);
        assert_eq!(result["$defs"]["__kiro_root_constraints"]["oneOf"], input["oneOf"]);
        assert_eq!(result["$ref"], "#/$defs/__kiro_root_constraints");
        assert!(sanitize(json!({"$defs":{"unused":{}}}))
            .get("$defs")
            .is_none());
        let pointer = "#/properties/a~1b/%E4%B8%AD/anyOf/0";
        assert_eq!(encode_pointer(&decode_pointer(pointer).expect("valid fixture")), pointer);
        assert!(decode_pointer("#/%ZZ").is_none());
    }

    #[test]
    fn root_combinators_preserve_validation_and_are_idempotent() {
        for combinator in ["allOf", "anyOf", "oneOf"] {
            let mut input = json!({
                "type":"object", "properties":{"id":{"type":"integer"},"name":{"type":"string"}},
                "additionalProperties":false
            });
            input[combinator] = json!([{"required":["id"]},{"required":["name"]}]);
            let output = sanitize(input.clone());
            assert!(output.get(combinator).is_none());
            assert_eq!(sanitize(output.clone()), output);
            let before = jsonschema::validator_for(&input).expect("original schema");
            let after = jsonschema::validator_for(&output).expect("referenced schema");
            for instance in [
                json!({}),
                json!({"id":42}),
                json!({"name":"test"}),
                json!({"id":42,"name":"test"}),
                json!({"id":"42"}),
                json!({"id":42,"extra":true}),
                json!(null),
            ] {
                assert_eq!(
                    before.is_valid(&instance),
                    after.is_valid(&instance),
                    "{combinator}: {instance}"
                );
            }
        }
    }

    #[test]
    fn root_combinator_references_survive_hoisting_and_definition_collisions() {
        let input = json!({
            "type":"object",
            "$defs":{"__kiro_root_constraints":{"required":["id"]}},
            "$ref":"#/$defs/__kiro_root_constraints",
            "properties":{"id":{"type":"integer"},"copy":{"$ref":"#/oneOf/0/properties/id"}},
            "oneOf":[{"properties":{"id":{"const":1}},"required":["id"]},
                     {"properties":{"id":{"const":2}},"required":["id"]}]
        });
        let output = sanitize(input.clone());
        assert_eq!(output["$ref"], "#/$defs/__kiro_root_constraints_1");
        assert_eq!(
            output["$defs"]["__kiro_root_constraints"],
            input["$defs"]["__kiro_root_constraints"]
        );
        assert_eq!(output["$defs"]["__kiro_root_constraints_1"]["$ref"], input["$ref"]);
        assert_eq!(
            output["properties"]["copy"]["$ref"],
            "#/$defs/__kiro_root_constraints_1/oneOf/0/properties/id"
        );
        let before = jsonschema::validator_for(&input).expect("original schema");
        let after = jsonschema::validator_for(&output).expect("referenced schema");
        for instance in [
            json!({}),
            json!({"id":1}),
            json!({"id":2}),
            json!({"id":3}),
            json!({"id":1,"copy":1}),
            json!({"id":1,"copy":2}),
        ] {
            assert_eq!(before.is_valid(&instance), after.is_valid(&instance), "{instance}");
        }
    }
    #[test]
    fn combined_root_constraints_preserve_evaluated_properties_and_dynamic_pointers() {
        let input = json!({
            "type":"object",
            "allOf":[{"properties":{"id":{"type":"integer"}},"required":["id"]}],
            "anyOf":[{"properties":{"id":{"minimum":1}}},{"required":["name"]}],
            "oneOf":[{"properties":{"id":{"const":1}}},{"properties":{"id":{"const":2}}}],
            "unevaluatedProperties":false
        });
        let output = sanitize(input.clone());
        let before = jsonschema::validator_for(&input).expect("original schema");
        let after = jsonschema::validator_for(&output).expect("referenced schema");
        for instance in [
            json!({}),
            json!({"id":1}),
            json!({"id":2}),
            json!({"id":3}),
            json!({"id":1,"extra":true}),
            json!({"id":"1"}),
        ] {
            assert_eq!(before.is_valid(&instance), after.is_valid(&instance), "{instance}");
        }
        for reference in ["$dynamicRef", "$recursiveRef"] {
            let mut input = json!({"allOf":[{"type":"object"}], "properties":{"child":{}}});
            input["properties"]["child"][reference] = json!("#/allOf/0");
            let output = sanitize(input);
            assert_eq!(
                output["properties"]["child"][reference],
                "#/$defs/__kiro_root_constraints/allOf/0"
            );
        }
    }
}
