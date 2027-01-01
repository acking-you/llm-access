//! Failure-only tool correlation across different catalog compositions.
//! Data from this receipt never feeds client identity, tool dispatch or
//! permissions. Never retain custom names, schema text or argument values.
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(super) struct Contract {
    signature: String,
    fields: usize,
    required: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    required_paths: Option<usize>,
}

const PATHS: [&str; 3] = ["path", "file_path", "filePath"];

pub(super) fn inspect(name: &str, schema: &Value) -> Option<Contract> {
    let props = schema.get("properties")?.as_object()?;
    if name.is_empty() || name.len() > 512 || props.len() > 64 {
        return None;
    }
    let mut keys: Vec<_> = props.keys().collect();
    keys.sort_unstable();
    let required = match schema.get("required") {
        None => &[][..],
        Some(list) => list.as_array()?.as_slice(),
    };
    if required.len() > props.len() {
        return None;
    }
    let mut required_mask = 0u64;
    for entry in required {
        let key = entry.as_str()?;
        if key.len() > 128 {
            return None;
        }
        let index = keys.binary_search_by(|s| s.as_str().cmp(key)).ok()?;
        let bit = 1u64.checked_shl(u32::try_from(index).ok()?)?;
        if required_mask & bit != 0 {
            return None;
        }
        required_mask |= bit;
    }
    let mut hash = Sha256::new();
    hash.update(b"llm-access/rejected-tool/v1");
    super::hash_field(&mut hash, name);
    hash.update(required_mask.to_le_bytes());
    for key in keys {
        if key.len() > 128 {
            return None;
        }
        super::hash_field(&mut hash, key);
        // Fixed type codes avoid fingerprinting arbitrary values and examples.
        let code: u8 = match props.get(key)?.get("type").and_then(Value::as_str) {
            Some("string") => 1,
            Some("number") => 2,
            Some("integer") => 3,
            Some("boolean") => 4,
            Some("array") => 5,
            Some("object") => 6,
            Some("null") => 7,
            _ => 0,
        };
        hash.update([code]);
    }
    let mut signature = format!("{:x}", hash.finalize());
    signature.truncate(24);
    let required_paths =
        (PATHS.iter().filter(|key| props.contains_key(**key)).count() > 1).then(|| {
            required
                .iter()
                .filter(|key| key.as_str().is_some_and(|s| PATHS.contains(&s)))
                .count()
        });
    Some(Contract {
        signature,
        fields: props.len(),
        required: required.len(),
        required_paths,
    })
}

/// Four independent, typed operations must agree. A proxy may expose the
/// same suite, so this is never returned by the positive harness detector.
pub(super) fn session_suite(tools: &[super::Tool<'_>]) -> bool {
    if tools.len() < 4 {
        return false;
    }
    let mut operations = 0u8;
    for tool in tools {
        let Some(props) = tool.properties else { continue };
        let ty = |key: &str| {
            props
                .get(key)
                .and_then(|v| v.get("type"))
                .and_then(Value::as_str)
        };
        let number = |k| matches!(ty(k), Some("integer" | "number"));
        let text = |k| ty(k) == Some("string");
        operations |= match tool.name.as_str() {
            "sessions_list"
                if ty("kinds") == Some("array")
                    && number("messageLimit")
                    && number("activeMinutes") =>
            {
                1
            },
            "sessions_history"
                if text("sessionKey")
                    && number("limit")
                    && ty("includeTools") == Some("boolean") =>
            {
                2
            },
            "sessions_send"
                if text("message") && text("sessionKey") && number("timeoutSeconds") =>
            {
                4
            },
            "sessions_spawn" if text("task") && text("agentId") && number("runTimeoutSeconds") => 8,
            _ => 0,
        };
        if operations == 15 {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::inspect;
    #[test]
    fn correlation_never_depends_on_prompts_defaults_or_field_order() {
        let schema = json!({"properties":{"private_parameter":{"type":"string","default":"private_value"},
            "file_path":{"type":"string"},"path":{"type":"string"}},"required":["path","private_parameter"]});
        let first = inspect("secret_name", &schema).expect("valid fixture");
        assert_eq!(first.required_paths, Some(1));
        assert_eq!(first.signature.len(), 24);
        assert_eq!(first.fields, 3);
        assert_eq!(first.required, 2);
        let receipt = serde_json::to_string(&first).expect("serialize");
        for private in ["secret_name", "private", "file_path"] {
            assert!(!receipt.contains(private));
        }
        let mut other = json!({"properties":{"path":{"type":"string"},"file_path":{"type":"string"},
            "private_parameter":{"type":"string","description":"unrelated"}},"required":["private_parameter","path"]});
        assert_eq!(inspect("secret_name", &other).as_ref(), Some(&first));
        assert_ne!(inspect("different", &other).as_ref(), Some(&first));
        other["properties"]["path"]["type"] = json!("number");
        assert_ne!(inspect("secret_name", &other).as_ref(), Some(&first));
        other["required"] = json!(["path", "path"]);
        assert!(inspect("secret_name", &other).is_none());
        other["required"] = json!(["missing"]);
        assert!(inspect("secret_name", &other).is_none());
    }

    #[test]
    fn session_tool_suite_only_gives_a_hint_when_all_types_and_names_agree() {
        use crate::Analysis;
        let make = |name, fields: [(&str, &str); 3]| {
            let p = fields
                .into_iter()
                .map(|(k, t)| (k.to_owned(), json!({"type":t})))
                .collect::<serde_json::Map<_, _>>();
            json!({"name":name,"input_schema":{"type":"object","properties":p}})
        };
        let mut req = json!({"model":"claude-opus-5-5","system":"unchanged","tools":[
            make("sessions_list",[("kinds","array"),("messageLimit","integer"),("activeMinutes","integer")]),
            make("sessions_history",[("sessionKey","string"),("limit","number"),("includeTools","boolean")]),
            make("sessions_send",[("sessionKey","string"),("message","string"),("timeoutSeconds","integer")]),
            make("sessions_spawn",[("task","string"),("agentId","string"),("runTimeoutSeconds","integer")]),
        ]});
        let analysis = Analysis::inspect(&req);
        assert_eq!(analysis.report.id, "unknown");
        assert_eq!(analysis.report.catalog_hint, Some("openclaw_sessions"));
        assert!(analysis.known.is_none());
        assert!(analysis.report.rewrite.is_none());
        req["tools"][2]["name"] = json!("mcp__app__sessions_send");
        assert_eq!(Analysis::inspect(&req).report.catalog_hint, None);
        req["tools"][2]["name"] = json!("sessions_send");
        req["tools"][2]["input_schema"]["properties"]["message"]["type"] = json!("array");
        assert_eq!(Analysis::inspect(&req).report.catalog_hint, None);
        req["tools"].as_array_mut().expect("tools").pop();
        assert_eq!(Analysis::inspect(&req).report.catalog_hint, None);
    }

    #[test]
    fn limits_match_the_binding_validator() {
        let mut schema = json!({"properties":{},"required":["key63"]});
        for i in 0..64 {
            schema["properties"][format!("key{i}")] = json!({});
        }
        assert!(inspect("fixture", &schema).is_some());
        schema["properties"]["extra"] = json!({});
        assert!(inspect("fixture", &schema).is_none());
    }
}
