//! Stable IDE 1.2.56 tool-schema transformation. References are relocated only
//! when a nullable-array collapse preserves every referenced target.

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
    result
}

fn collect_refs(value: &Value, context: &mut Context) {
    match value {
        Value::Array(items) => items.iter().for_each(|item| collect_refs(item, context)),
        Value::Object(object) => {
            if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
                context.saw_ref = true;
                if let Some(path) = decode_pointer(reference) {
                    context.targets.push(path);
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
                if key == "$ref" {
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
        assert_eq!(result["$defs"], input["$defs"]);
        assert_eq!(result["oneOf"], input["oneOf"]);
        assert!(sanitize(json!({"$defs":{"unused":{}}}))
            .get("$defs")
            .is_none());
        let pointer = "#/properties/a~1b/%E4%B8%AD/anyOf/0";
        assert_eq!(encode_pointer(&decode_pointer(pointer).expect("valid fixture")), pointer);
        assert!(decode_pointer("#/%ZZ").is_none());
    }
}
