//! One-to-one, top-level JSON key conversion. The client retains ownership of
//! every value and its units, nested objects, defaults and execution policy.
use std::{collections::BTreeMap, sync::atomic::AtomicUsize};

use serde::Serialize;
use serde_json::{Map, Value};

use super::rules::{self, Rule};

#[derive(Serialize)]
pub(super) struct Binding {
    pub source: &'static str,
    pub target: &'static str,
    pub arguments: Vec<(&'static str, &'static str)>,
    pub history: usize,
    pub restored: AtomicUsize,
    #[serde(skip)]
    rule: Rule,
    #[serde(skip)]
    pub wire: String,
    #[serde(skip)]
    pub qualified: String,
    #[serde(skip)]
    fields: BTreeMap<String, Field>,
}

#[derive(PartialEq)]
struct Field {
    required: bool,
    kind: Option<&'static str>,
}

impl Field {
    fn accepts(&self, value: &Value) -> bool {
        match self.kind {
            Some("string") => value.is_string(),
            Some("boolean") => value.is_boolean(),
            Some("number") => value.is_number(),
            Some("integer") => value.is_u64() || value.is_i64(),
            Some("object") => value.is_object(),
            Some("array") => value.is_array(),
            _ => true,
        }
    }
}

// A nested pointer can refer back to a property at the root. Renaming
// that property in isolation would silently change the client's contract.
pub(super) fn contains_reference(value: &Value, depth: usize) -> bool {
    if depth > 32 {
        return true;
    }
    match value {
        Value::Object(obj) => obj.iter().any(|(k, v)| {
            matches!(k.as_str(), "$ref" | "$recursiveRef" | "$dynamicRef")
                || contains_reference(v, depth + 1)
        }),
        Value::Array(values) => values.iter().any(|v| contains_reference(v, depth + 1)),
        _ => false,
    }
}

impl Binding {
    pub fn new(
        rule: Rule,
        schema: &Value,
        wire: &str,
        qualified: &str,
    ) -> Result<Self, &'static str> {
        let root = schema.as_object().ok_or("schema")?;
        if schema["type"] != "object"
            || root.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "type"
                        | "properties"
                        | "required"
                        | "additionalProperties"
                        | "description"
                        | "title"
                        | "$schema"
                        | "strict"
                )
            })
            || root
                .get("additionalProperties")
                .is_some_and(|v| !v.is_boolean())
            || contains_reference(schema, 0)
        {
            return Err("schema");
        }
        let props = schema["properties"].as_object().ok_or("schema")?;
        if props.len() > 64 || props.keys().any(|name| name.len() > 128) {
            return Err("budget");
        }
        if matches!(rule.source, "readFile" | "writeFile" | "write_file")
            && props.contains_key("file_path")
            && props.contains_key("filePath")
        {
            return Err("collision");
        }
        if rule.target == "read_file"
            && rule.source != "read_file"
            && props.contains_key("path")
            && (props.contains_key("file_path") || props.contains_key("filePath"))
            && rules::read_with_native_path(rule.source, schema) != Some(rule)
        {
            return Err("collision");
        }
        let mut arguments = Vec::new();
        let mut fields = BTreeMap::new();
        for (key, field) in props {
            let core = rule.core.iter().any(|(old, _)| *old == key);
            let kind = match field.get("type").and_then(Value::as_str) {
                Some("string") => Some("string"),
                Some("boolean") => Some("boolean"),
                Some("number") => Some("number"),
                Some("integer") => Some("integer"),
                Some("object") => Some("object"),
                Some("array") => Some("array"),
                _ => None,
            };
            let alias = rule
                .optional
                .iter()
                .find(|(old, _)| *old == key)
                .map(|(_, new)| *new);
            let expected = match alias {
                Some("start_in_background" | "replace_all") => Some("boolean"),
                Some("cwd" | "includePattern") => Some("string"),
                _ if core => Some("string"),
                _ => None,
            };
            if expected.is_some() && kind != expected {
                return Err("schema");
            }
            fields.insert(key.to_owned(), Field {
                required: false,
                kind,
            });
        }
        for &(old, new) in rule.core.iter().chain(rule.optional) {
            if !props.contains_key(old) {
                if rule.core.iter().any(|(k, _)| *k == old) {
                    return Err("schema");
                }
                continue;
            }
            if old != new {
                if props.contains_key(new) || arguments.iter().any(|&(_, n)| n == new) {
                    return Err("collision");
                }
                arguments.push((old, new));
            }
        }
        if let Some(required) = root.get("required") {
            for name in required.as_array().ok_or("schema")? {
                let field = fields
                    .get_mut(name.as_str().ok_or("schema")?)
                    .ok_or("schema")?;
                if field.required {
                    return Err("schema");
                }
                field.required = true;
            }
        }
        // A directory listing may use the client's current directory.
        // Never invent a path or make that default unusable. Other rules
        // need explicit operands to have the same meaning on both sides.
        if rule.target != "list_directory"
            && !rule
                .core
                .iter()
                .all(|(key, _)| fields.get(*key).is_some_and(|field| field.required))
        {
            return Err("schema");
        }
        Ok(Self {
            rule,
            restored: AtomicUsize::new(0),
            wire: wire.to_owned(),
            qualified: qualified.to_owned(),
            source: rule.source,
            target: rule.target,
            fields,
            arguments,
            history: 0,
        })
    }

    fn keys(&self, obj: &mut Map<String, Value>, forward: bool) {
        for &(old, new) in &self.arguments {
            let (from, to) = if forward { (old, new) } else { (new, old) };
            if let Some(value) = obj.remove(from) {
                obj.insert(to.to_owned(), value);
            }
        }
    }

    pub fn check_call(&self, name: &str, input: &Value) -> Result<bool, &'static str> {
        if name == self.wire || name == self.qualified {
            if !input.as_object().is_some_and(|obj| self.accepts(obj)) {
                return Err("history");
            }
            return Ok(true);
        }
        if name.eq_ignore_ascii_case(self.target) {
            return Err("history");
        }
        Ok(false)
    }

    pub fn rebind(&self, schema: &Value) -> Result<Self, &'static str> {
        let bound = Self::new(self.rule, schema, &self.wire, &self.qualified)?;
        if bound.fields != self.fields || bound.arguments != self.arguments {
            return Err("schema");
        }
        Ok(bound)
    }

    pub fn same_contract(&self, schema: &Value) -> bool {
        self.rebind(schema).is_ok()
    }

    pub fn schema(&self, schema: &mut Value) {
        if let Some(props) = schema["properties"].as_object_mut() {
            self.keys(props, true);
        }
        if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
            for field in required {
                if let Some((_, new)) = self
                    .arguments
                    .iter()
                    .find(|(old, _)| field.as_str() == Some(*old))
                {
                    *field = Value::from(*new);
                }
            }
        }
    }

    pub fn accepts(&self, obj: &Map<String, Value>) -> bool {
        obj.iter()
            .all(|(name, v)| self.fields.get(name).is_some_and(|f| f.accepts(v)))
            && self
                .fields
                .iter()
                .all(|(k, f)| !f.required || obj.contains_key(k))
    }

    // Validate all historic inputs before mutating any. An argument with both
    // spellings, or from an earlier incompatible tool version, cancels the
    // binding for the entire request.
    pub fn forward(&self, obj: &mut Map<String, Value>) {
        self.keys(obj, true)
    }

    pub fn reverse(&self, obj: &mut Map<String, Value>) -> Result<(), &'static str> {
        if self.arguments.iter().any(|(old, _)| obj.contains_key(*old)) {
            return Err("argument_name");
        }
        self.keys(obj, false);
        if !self.accepts(obj) {
            return Err("argument_shape");
        }
        Ok(())
    }
}
