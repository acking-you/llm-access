//! Direct, caller-owned Kiro tool specifications. No local executor, hosted
//! capability, or built-in semantics are inferred from a custom declaration.

use std::{collections::BTreeSet, sync::Arc};

use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{rules, AssistantPart, Conversation, Turn};

const MAX_SCHEMA_BYTES: usize = 64 * 1024;
const MAX_PATTERN_PROGRAM: usize = 256 * 1024;
// This name is reserved locally, never a hosted or built-in operation.
const CLIENT_SEARCH: &str = "client_web_search_v1";

#[derive(Clone)]
pub(super) struct ClientFunction {
    pub source: String,
    pub qualified: String,
    pub wire: String,
    pub mcp: Option<String>,
    contract: Arc<Contract>,
}

struct Contract {
    fields: BTreeSet<String>,
    compiled: [u8; 32],
    validator: jsonschema::Validator,
}

fn fingerprint(mut schema: Value) -> Result<[u8; 32], &'static str> {
    schema.sort_all_objects();
    let bytes = serde_json::to_vec(&schema).map_err(|_| "schema")?;
    if bytes.len() > MAX_SCHEMA_BYTES {
        return Err("budget");
    }
    Ok(Sha256::digest(bytes).into())
}

impl ClientFunction {
    pub fn new(
        name: &str,
        qualified: &str,
        schema: &Value,
        lower: fn(Value) -> Value,
        remaining: &mut usize,
    ) -> Result<Self, &'static str> {
        let lower_name = name.to_ascii_lowercase();
        if name.is_empty()
            || name.len() > 512
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.:/".contains(&b))
            || lower_name.starts_with("sf_emit_structured_output")
            || lower_name.starts_with("mcp__responses__")
            || rules::same_name(&lower_name)
            || lower_name == CLIENT_SEARCH
            || (lower_name == "web_search"
                && (name != "web_search"
                    || schema.pointer("/properties/query/type").and_then(Value::as_str) != Some("string")
                    || !schema["required"].as_array().is_some_and(|r| r.iter().any(|v| v == "query"))))
        {
            return Err("reserved");
        }
        if schema["type"] != "object" || super::binding::contains_reference(schema, 0) {
            return Err("schema");
        }
        // A zero-argument function can omit properties. No caller field
        // is inferred from the description or the historical invocations.
        let empty = serde_json::Map::new();
        let props = match schema.get("properties") {
            None => &empty,
            Some(value) => value.as_object().ok_or("schema")?,
        };
        if props.len() > 64
            || props
                .keys()
                .any(|k| k.is_empty() || k.len() > 128 || k.chars().any(char::is_control))
        {
            return Err("budget");
        }
        if let Some(list) = schema.get("required") {
            let items = list.as_array().ok_or("schema")?;
            let mut seen = BTreeSet::new();
            for v in items {
                let key = v.as_str().ok_or("schema")?;
                if !props.contains_key(key) || !seen.insert(key) {
                    return Err("schema");
                }
            }
        }
        // Bound work before compiling. Never resolve a remote or file ref.
        // Validate against the caller's schema, even if the Kiro transport
        // normalizes nullable arrays or strips non-semantic annotations.
        let bytes = serde_json::to_vec(schema).map_err(|_| "schema")?.len();
        if bytes > MAX_SCHEMA_BYTES {
            return Err("budget");
        }
        *remaining = remaining.checked_sub(bytes).ok_or("budget")?;
        let validator = jsonschema::options()
            .offline()
            .with_pattern_options(
                jsonschema::PatternOptions::regex()
                    .size_limit(MAX_PATTERN_PROGRAM)
                    .dfa_size_limit(MAX_PATTERN_PROGRAM),
            )
            .build(schema)
            .map_err(|_| "schema")?;
        let compiled = fingerprint(lower(schema.clone()))?;
        Ok(Self {
            source: name.to_owned(),
            qualified: qualified.to_owned(),
            wire: qualified.to_owned(),
            mcp: None,
            contract: Arc::new(Contract {
                fields: props.keys().cloned().collect(),
                compiled,
                validator,
            }),
        })
    }

    pub fn alias(&self) -> Option<&'static str> {
        (self.mcp.is_none() && self.source == "web_search").then_some(CLIENT_SEARCH)
    }

    pub fn wire_alias(&self) -> Option<&str> {
        self.mcp.as_deref().or_else(|| self.alias())
    }

    pub fn target(&self) -> &str {
        self.wire_alias().unwrap_or(&self.wire)
    }

    pub fn accepts(&self, input: &Value) -> bool {
        input
            .as_object()
            .is_some_and(|args| args.keys().all(|key| self.contract.fields.contains(key)))
            && self.contract.validator.is_valid(input)
    }

    pub fn check_call(&self, name: &str, input: &Value) -> Result<bool, &'static str> {
        if self
            .wire_alias()
            .is_some_and(|reserved| reserved.eq_ignore_ascii_case(name))
        {
            return Err("history");
        }
        if self.wire == name || self.qualified == name {
            return self.accepts(input).then_some(true).ok_or("history");
        }
        if self.wire.eq_ignore_ascii_case(name) || self.qualified.eq_ignore_ascii_case(name) {
            return Err("history");
        }
        Ok(false)
    }

    pub fn check_again(&self, conversation: &Conversation) -> Result<(), &'static str> {
        let mut declarations = conversation
            .tools
            .iter()
            .filter(|t| self.wire.eq_ignore_ascii_case(&t.tool_specification.name));
        let spec = &declarations
            .next()
            .ok_or("declarations")?
            .tool_specification;
        if self.wire_alias().is_some_and(|alias| conversation.tools.iter().any(|t|
            t.tool_specification.name.eq_ignore_ascii_case(alias)))
            || spec.name != self.wire
            || declarations.next().is_some()
            || fingerprint(spec.input_schema.json.clone())? != self.contract.compiled
        {
            return Err("schema");
        }
        for turn in &conversation.history {
            let Turn::Assistant(phase) = turn else { continue };
            for part in &phase.parts {
                if let AssistantPart::Call(call) = part {
                    self.check_call(&call.name, &call.input)?;
                }
            }
        }
        Ok(())
    }
}
