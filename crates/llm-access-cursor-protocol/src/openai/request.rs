//! Transport-independent lowering of Responses Lite requests.

use anyhow::{Result, bail};
use serde_json::Value;

/// Map internal MCP identities back to the exact Responses function names.
pub type FunctionNames = std::collections::BTreeMap<String, String>;

/// Responses functions have client-defined schemas, not Claude Code's native
/// tool contracts. Qualify them for the existing MCP bridge so `read(path)`
/// cannot be mistaken for native `Read(file_path)`. Apply the same bijection
/// to declarations, history and tool choice; call/result ids stay unchanged.
pub fn prepare_cursor_functions(
    request: &mut crate::anthropic::schema::MessagesRequest,
    original_tool_choice: Option<&Value>,
) -> FunctionNames {
    let mut names = FunctionNames::new();
    let mut qualify = |value: &mut Value| {
        if let Some(name) = value.as_str() {
            let wire = format!("mcp__responses__{name}");
            names.insert(wire.clone(), name.to_string());
            *value = Value::String(wire);
        }
    };
    if let Some(tools) = request.extra.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            if tool.get("input_schema").is_some() {
                qualify(&mut tool["name"]);
            }
        }
    }
    for message in &mut request.messages {
        if let Some(blocks) = message.content.as_array_mut() {
            for block in blocks {
                if block["type"] == "tool_use" {
                    qualify(&mut block["name"]);
                }
            }
        }
    }
    // Only client functions are qualified. Hosted web-search choices keep
    // their server-owned identity and are never put on the MCP channel.
    if original_tool_choice.is_some_and(|choice| choice["type"] == "function")
        && let Some(choice) = request.extra.get_mut("tool_choice")
        && choice["type"] == "tool"
        && let Some(name) = choice["name"].as_str()
        && names.values().any(|client| client == name)
    {
        choice["name"] = Value::String(format!("mcp__responses__{name}"));
    }
    if original_tool_choice.is_some_and(|choice| choice == "none") {
        request.extra.insert("tools".into(), serde_json::json!([]));
    }
    names
}

/// The downstream transports do not accept `additional_tools` input items. A
/// single leading declaration can be represented exactly as top-level tools:
/// every historical message still sees the same tools. Later declarations
/// cannot be hoisted without changing their visibility, so reject those instead
/// of dropping them.
pub fn normalize_request(value: &mut Value) -> Result<bool> {
    let Some(input) = value.get("input").and_then(Value::as_array) else {
        return Ok(false);
    };
    let indices: Vec<_> = input
        .iter()
        .enumerate()
        .filter_map(|(i, item)| {
            (item.get("type").and_then(Value::as_str) == Some("additional_tools")).then_some(i)
        })
        .collect();
    if indices.is_empty() {
        return Ok(false);
    }
    if indices != [0] {
        bail!(
            "This gateway supports additional_tools only as a single leading developer \
             declaration; later tool visibility changes cannot be represented"
        );
    }
    let prefix = &input[0];
    if prefix.get("role").and_then(Value::as_str) != Some("developer") {
        bail!("additional_tools must use the developer role");
    }
    let tools = prefix
        .get("tools")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("additional_tools.tools must be an array"))?
        .clone();
    match value.get("tools") {
        None | Some(Value::Null) => {},
        Some(Value::Array(existing)) if existing.is_empty() => {},
        _ => {
            bail!("cannot mix an additional_tools prefix with nonempty or invalid top-level tools")
        },
    }
    let root = value.as_object_mut().expect("input belongs to an object");
    root.get_mut("input")
        .and_then(Value::as_array_mut)
        .expect("validated input")
        .remove(0);
    root.insert("tools".to_string(), Value::Array(tools));
    // This is a Lite-only transport setting, not the model's reasoning effort.
    if let Some(reasoning) = root.get_mut("reasoning").and_then(Value::as_object_mut) {
        reasoning.remove("context");
    }
    // In particular, retain the developer instruction item following the
    // prefix. The transport must not replace its contents.
    Ok(true)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn cursor_functions_use_exact_mcp_schemas_and_preserve_public_names_and_call_ids() {
        use crate::{
            openai,
            providers::cursor::{
                request::claude_local_mcp_tools, tool_bridge::advertised_tool_names,
            },
        };
        let body = json!({"model":"grok-4.6","tool_choice":{"type":"function","name":"read"},
            "tools":[{"type":"function","name":"read","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}],
            "input":[{"type":"function_call","call_id":"c1","name":"read","arguments":"{\"path\":\"fixture\"}"},
                {"type":"function_call_output","call_id":"c1","output":"done"}]
        });
        let mut request = openai::responses_to_messages(&body).unwrap();
        let names = prepare_cursor_functions(&mut request, body.get("tool_choice"));
        assert_eq!(names["mcp__responses__read"], "read");
        assert_eq!(request.extra["tools"][0]["input_schema"], body["tools"][0]["parameters"]);
        assert_eq!(request.extra["tool_choice"]["name"], "mcp__responses__read");
        assert_eq!(request.messages[0].content[0]["name"], "mcp__responses__read");
        assert_eq!(request.messages[0].content[0]["id"], "c1");
        assert_eq!(request.messages[1].content[0]["tool_use_id"], "c1");
        let catalog = claude_local_mcp_tools(&request).unwrap();
        assert_eq!(catalog.tools.len(), 1);
        assert_eq!(catalog.tools[0].name, "mcp__responses__read");
        let allowed = advertised_tool_names(&request).unwrap();
        assert!(!allowed.contains("Read"));
        assert!(!allowed.contains("read"));

        let response = openai::messages_json_to_responses_with_functions(
            &json!({"content":[
            {"type":"tool_use","id":"new_call","name":"mcp__responses__read","input":{"path":"fixture"}}
        ],"stop_reason":"tool_use"}),
            "response",
            "grok-4.6",
            names,
        );
        assert_eq!(response["output"][0]["name"], "read");
        assert_eq!(response["output"][0]["call_id"], "new_call");
        assert_eq!(
            serde_json::from_str::<Value>(response["output"][0]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"path":"fixture"})
        );
    }

    #[test]
    fn hosted_choice_does_not_become_client_function_and_none_disables_mcp() {
        let mut body = json!({"tools":[{"type":"function","name":"web_search","parameters":{"type":"object"}},{"type":"web_search"}], "tool_choice":{"type":"web_search"}});
        let mut request = crate::openai::responses_to_messages(&body).unwrap();
        prepare_cursor_functions(&mut request, body.get("tool_choice"));
        assert_eq!(request.extra["tool_choice"]["name"], "web_search");
        body["tool_choice"] = json!("none");
        let mut request = crate::openai::responses_to_messages(&body).unwrap();
        prepare_cursor_functions(&mut request, body.get("tool_choice"));
        assert_eq!(request.extra["tools"], json!([]));
    }

    #[test]
    fn function_name_mapping_is_bijective_for_case_and_existing_mcp_prefixes() {
        let body = json!({"tools":[
            {"type":"function","name":"read"},{"type":"function","name":"Read"},
            {"type":"function","name":"mcp__responses__read"}
        ]});
        let mut request = crate::openai::responses_to_messages(&body).unwrap();
        let names = prepare_cursor_functions(&mut request, None);
        assert_eq!(names.len(), 3);
        assert_eq!(names["mcp__responses__read"], "read");
        assert_eq!(names["mcp__responses__Read"], "Read");
        assert_eq!(names["mcp__responses__mcp__responses__read"], "mcp__responses__read");
    }

    #[test]
    fn lite_prefix_preserves_tools_instructions_and_call_history() {
        let tools = json!([{"type":"function","name":"read","parameters":{"type":"object"}}]);
        let history = json!([
            {"type":"message","role":"developer","content":[{"type":"input_text","text":"Keep these instructions."}]},
            {"role":"user","content":"Read the file"},
            {"type":"function_call","name":"read","arguments":"{}","call_id":"call_1"},
            {"type":"function_call_output","call_id":"call_1","output":"done"}
        ]);
        let mut input = vec![json!({"type":"additional_tools","role":"developer","tools":tools})];
        input.extend(history.as_array().unwrap().iter().cloned());
        let mut value = json!({"model":"grok-4.6","input":input,"stream":true,"store":false,
            "reasoning":{"context":"all_turns","effort":"high"},"include":["reasoning.encrypted_content"]});
        assert!(normalize_request(&mut value).unwrap());
        assert_eq!(value["tools"], tools);
        assert_eq!(value["input"], history);
        assert_eq!(value["reasoning"], json!({"effort":"high"}));
        assert_eq!(value["include"], json!(["reasoning.encrypted_content"]));
        assert!(!normalize_request(&mut value).unwrap());
    }

    #[test]
    fn rejects_ambiguous_or_invalid_declarations_without_mutating_request() {
        let prefix = json!({"type":"additional_tools","role":"developer","tools":[]});
        for mut value in [
            json!({"input":[{"role":"user","content":"hi"},prefix]}),
            json!({"input":[prefix,prefix]}),
            json!({"input":[prefix],"tools":[{"type":"web_search"}]}),
            json!({"input":[{"type":"additional_tools","role":"user","tools":[]}]}),
            json!({"input":[{"type":"additional_tools","role":"developer","tools":{}}]}),
        ] {
            let original = value.clone();
            assert!(normalize_request(&mut value).is_err());
            assert_eq!(value, original);
        }
    }

    #[test]
    fn standard_responses_are_unchanged_and_empty_lite_tools_preserve_choice() {
        let mut standard = json!({"input":"hi","tools":[{"type":"web_search"}],"tool_choice":"auto","reasoning":{"effort":"low"}});
        let original = standard.clone();
        assert!(!normalize_request(&mut standard).unwrap());
        assert_eq!(standard, original);
        let mut empty = json!({"input":[{"type":"additional_tools","role":"developer","tools":[]},{"role":"user","content":"hi"}],"tool_choice":"auto"});
        assert!(normalize_request(&mut empty).unwrap());
        assert_eq!(empty["tool_choice"], "auto");
    }
}
