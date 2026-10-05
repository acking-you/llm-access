//! Explicit provider capability decisions and budget-to-effort adaptation.
use serde_json::Value;

use super::request::{GrokReasoning, normalized_reasoning_effort};
use crate::anthropic::schema::MessagesRequest;

#[derive(Debug)]
pub struct UnsupportedFeature(pub String);
impl std::fmt::Display for UnsupportedFeature {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Grok Build cannot honor {}", self.0)
    }
}
impl std::error::Error for UnsupportedFeature {}
pub fn unsupported(feature: impl Into<String>) -> anyhow::Error {
    UnsupportedFeature(feature.into()).into()
}

pub fn controls(req: &MessagesRequest) -> anyhow::Result<()> {
    if let Some(value) = req
        .extra
        .get("stop_sequences")
        .filter(|value| !value.is_null())
    {
        let values = value
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("stop_sequences must be an array"))?;
        anyhow::ensure!(values.iter().all(Value::is_string), "stop_sequences must contain strings");
        if !values.is_empty() {
            return Err(unsupported("stop_sequences on the Responses transport"));
        }
    }
    if req.extra.get("top_k").is_some_and(|value| !value.is_null()) {
        return Err(unsupported("top_k"));
    }
    for field in ["mcp_servers", "container"] {
        if req
            .extra
            .get(field)
            .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
        {
            return Err(unsupported(field));
        }
    }
    Ok(())
}

pub fn reasoning(req: &MessagesRequest, model: &str) -> anyhow::Result<Option<GrokReasoning>> {
    let output = crate::providers::translate_shared::read_effort(req)?;
    let thinking = req.extra.get("thinking").filter(|v| !v.is_null());
    let mut effort = output;
    let mut summary = Some("concise".to_owned());
    if let Some(thinking) = thinking {
        let object = thinking
            .as_object()
            .ok_or_else(|| anyhow::anyhow!("thinking must be an object"))?;
        anyhow::ensure!(
            object
                .keys()
                .all(|key| ["type", "effort", "budget_tokens", "display"].contains(&key.as_str())),
            "unsupported thinking field"
        );
        match thinking["type"].as_str() {
            Some("disabled") => {
                return Err(unsupported("disabled thinking; this Grok model requires reasoning"));
            },
            Some("enabled" | "adaptive") => {},
            _ => anyhow::bail!("thinking.type must be enabled, adaptive or disabled"),
        }
        let budget_effort = thinking
            .get("budget_tokens")
            .filter(|value| !value.is_null())
            .map(|value| {
                let budget = value
                    .as_u64()
                    .filter(|budget| *budget > 0)
                    .ok_or_else(|| anyhow::anyhow!("thinking.budget_tokens must be positive"))?;
                // Use the gateway's existing Claude effort/budget tiers in
                // reverse. This carries reasoning intent, not a token cap.
                Ok::<_, anyhow::Error>(match budget {
                    1..=1024 => "low",
                    1025..=8192 => "medium",
                    8193..=24576 => "high",
                    _ => "xhigh",
                })
            })
            .transpose()?;
        if let Some(value) = thinking.get("effort").filter(|v| !v.is_null()) {
            let selected = value
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("thinking.effort must be a string"))?;
            crate::providers::translate_shared::parse_effort_str(selected)?;
            if let Some(output) = output {
                anyhow::ensure!(
                    output == selected,
                    "conflicting thinking and output_config efforts"
                );
            }
            effort = Some(selected);
        }
        // An explicit client or operator effort takes precedence over a budget.
        effort = effort.or(budget_effort);
        let display = thinking.get("display").filter(|v| !v.is_null());
        anyhow::ensure!(display.is_none_or(Value::is_string), "thinking.display must be a string");
        match display.and_then(Value::as_str) {
            // Anthropic's updates mode hides reasoning and shows only separate
            // progress blocks. Grok has no equivalent progress-block channel;
            // suppress summaries while retaining ordinary text and tool output.
            Some("omitted" | "updates") => summary = None,
            Some("summarized") | None => {},
            _ => anyhow::bail!("thinking.display must be omitted, summarized or updates"),
        }
    }
    if effort == Some("none") {
        return Err(unsupported("reasoning effort none"));
    }
    Ok((effort.is_some() || thinking.is_some()).then(|| GrokReasoning {
        effort: effort.map(|effort| normalized_reasoning_effort(model, effort).to_owned()),
        summary,
    }))
}

/// Text documents are a content representation change, not a PDF parser or a
/// network fetch. Binary documents require a provider with native support.
pub fn document_text(block: &Value) -> anyhow::Result<String> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    const MAX_DOCUMENT_BYTES: usize = 4 * 1024 * 1024;
    if block.pointer("/citations/enabled") == Some(&Value::Bool(true)) {
        return Err(unsupported("document citation coordinates"));
    }
    let source = block
        .get("source")
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow::anyhow!("document source must be an object"))?;
    let media = source
        .get("media_type")
        .and_then(Value::as_str)
        .unwrap_or("text/plain");
    if !media.starts_with("text/")
        && !matches!(media, "application/json" | "application/xml" | "application/xhtml+xml")
    {
        return Err(unsupported(format!("binary document media type {media}")));
    }
    if !matches!(source.get("type").and_then(Value::as_str), Some("text" | "base64")) {
        return Err(unsupported("non-inline text documents"));
    }
    let data = source
        .get("data")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("document source.data must be a string"))?;
    let text = match source.get("type").and_then(Value::as_str) {
        Some("text") => {
            anyhow::ensure!(data.len() <= MAX_DOCUMENT_BYTES, "document exceeds 4 MiB");
            data.to_owned()
        },
        Some("base64") => {
            anyhow::ensure!(
                data.len() <= MAX_DOCUMENT_BYTES.div_ceil(3) * 4,
                "document exceeds 4 MiB"
            );
            let bytes = STANDARD
                .decode(data)
                .map_err(|_| anyhow::anyhow!("invalid document base64"))?;
            anyhow::ensure!(bytes.len() <= MAX_DOCUMENT_BYTES, "document exceeds 4 MiB");
            String::from_utf8(bytes)
                .map_err(|_| anyhow::anyhow!("text document must contain UTF-8"))?
        },
        _ => return Err(unsupported("non-inline text documents")),
    };
    let mut context = serde_json::Map::new();
    for name in ["title", "name", "context"] {
        if let Some(value) = block.get(name).filter(|v| !v.is_null()) {
            anyhow::ensure!(value.is_string(), "document metadata must be text");
            context.insert(name.to_owned(), value.clone());
        }
    }
    Ok(if context.is_empty() {
        text
    } else {
        format!("Document metadata: {}\n{}", Value::Object(context), text)
    })
}

/// Only inspect protocol tool_result children, never application arguments.
pub fn loaded_tools(req: &MessagesRequest) -> anyhow::Result<std::collections::HashSet<String>> {
    let mut loaded = std::collections::HashSet::new();
    for message in &req.messages {
        if message.role != "user" {
            continue;
        }
        for block in message.content.as_array().into_iter().flatten() {
            if block["type"] != "tool_result" {
                continue;
            }
            for child in block["content"].as_array().into_iter().flatten() {
                if child["type"] != "tool_reference" {
                    continue;
                }
                let name = child["tool_name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow::anyhow!("invalid tool_reference name"))?;
                anyhow::ensure!(
                    req.extra
                        .get("tools")
                        .and_then(Value::as_array)
                        .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == name)),
                    "tool_reference has no tool declaration"
                );
                loaded.insert(name.to_owned());
            }
        }
    }
    Ok(loaded)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    fn request(extra: Value) -> MessagesRequest {
        let mut body = json!({"model":"grok-4.7","max_tokens":1024,"messages":[{"role":"user","content":"hello"}]});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(body).unwrap()
    }
    #[test]
    fn thinking_controls_are_explicit_and_unsupported_controls_are_classified() {
        let reason = reasoning(
            &request(json!({"thinking":{"type":"adaptive","effort":"max","display":"omitted"}})),
            "grok-4.7",
        )
        .unwrap()
        .unwrap();
        assert_eq!(serde_json::to_value(reason).unwrap(), json!({"effort":"xhigh","summary":null}));
        let reason = reasoning(&request(json!({"thinking":{"type":"enabled"}})), "grok-4.7")
            .unwrap()
            .unwrap();
        assert_eq!(serde_json::to_value(reason).unwrap(), json!({"summary":"concise"}));
        assert!(
            reasoning(&request(json!({"thinking":{"type":"disabled"}})), "grok-4.7")
                .unwrap_err()
                .is::<UnsupportedFeature>()
        );
        for extra in [json!({"top_k":8}), json!({"stop_sequences":["END"]})] {
            assert!(
                controls(&request(extra))
                    .unwrap_err()
                    .is::<UnsupportedFeature>()
            );
        }
        for extra in [
            json!({"thinking":{"type":"adaptive","display":false}}),
            json!({"thinking":{"type":"adaptive","display":"unknown"}}),
            json!({"thinking":{"type":"adaptive","effort":"low"},"output_config":{"effort":"high"}}),
        ] {
            assert!(reasoning(&request(extra), "grok-4.7").is_err());
        }
    }
    #[test]
    fn fixed_budgets_map_to_effort_without_claiming_a_token_cap() {
        for (budget, expected) in [
            (1, "low"),
            (1024, "low"),
            (1025, "medium"),
            (8192, "medium"),
            (8193, "high"),
            (24576, "high"),
            (24577, "xhigh"),
            (u64::MAX, "xhigh"),
        ] {
            let req = request(
                json!({"thinking":{"type":"enabled","budget_tokens":budget,"display":"omitted"}}),
            );
            let wire = serde_json::to_value(
                super::super::request::translate_request(&req, "grok-4.7".into()).unwrap(),
            )
            .unwrap();
            assert_eq!(wire["reasoning"], json!({"effort":expected,"summary":null}));
            assert!(wire.get("thinking").is_none());
            assert!(!wire.to_string().contains("budget_tokens"));
        }
        for explicit in [
            json!({"thinking":{"type":"enabled","budget_tokens":32768,"effort":"low"}}),
            json!({"thinking":{"type":"enabled","budget_tokens":32768},"output_config":{"effort":"low"}}),
        ] {
            assert_eq!(
                reasoning(&request(explicit), "grok-4.7")
                    .unwrap()
                    .unwrap()
                    .effort
                    .as_deref(),
                Some("low")
            );
        }
        let req = request(json!({"thinking":{"type":"enabled","budget_tokens":32768}}));
        assert_eq!(
            reasoning(&req, "grok-4.5")
                .unwrap()
                .unwrap()
                .effort
                .as_deref(),
            Some("high")
        );
        for invalid in [json!(0), json!(-1), json!(1.5), json!("8192"), json!(true)] {
            let error = reasoning(
                &request(json!({"thinking":{"type":"enabled","budget_tokens":invalid}})),
                "grok-4.7",
            )
            .unwrap_err();
            assert!(!error.is::<UnsupportedFeature>());
        }
    }
    #[test]
    fn text_documents_preserve_metadata_and_reject_binary_or_malformed_data() {
        let doc = json!({"type":"document","title":"notes","source":{"type":"base64","media_type":"text/plain","data":"aGVsbG8="}});
        let text = document_text(&doc).unwrap();
        assert!(text.contains("notes") && text.ends_with("hello"));
        assert!(
            document_text(
                &json!({"source":{"type":"base64","media_type":"application/pdf","data":"YWJj"}})
            )
            .unwrap_err()
            .is::<UnsupportedFeature>()
        );
        assert!(document_text(&json!({"source":{"type":"text"}})).is_err());
        assert!(document_text(&json!({"source":{"type":"base64","data":"bad!"}})).is_err());
    }
    #[test]
    fn client_tool_search_loads_only_referenced_declarations() {
        let mut req = request(json!({"tools":[
            {"name":"ToolSearch","input_schema":{"type":"object"}},
            {"type":"custom","name":"view","input_schema":{"type":"object"},"defer_loading":true,"strict":true,"input_examples":[{"path":"file"}],"allowed_callers":["direct"]},
            {"name":"hidden","input_schema":{"type":"object"},"defer_loading":true}
        ],"messages":[
            {"role":"assistant","content":[{"type":"tool_use","id":"search","name":"ToolSearch","input":{}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"search","content":[{"type":"tool_reference","tool_name":"view"}]}]}
        ]}));
        let wire = serde_json::to_value(
            super::super::request::translate_request(&req, "grok-4.7".into()).unwrap(),
        )
        .unwrap();
        assert_eq!(wire["tools"].as_array().unwrap().len(), 2);
        assert_eq!(wire["tools"][1]["strict"], true);
        assert!(
            wire["tools"][1]["description"]
                .as_str()
                .unwrap()
                .contains("file")
        );
        assert!(
            wire["input"][1]["output"]
                .as_str()
                .unwrap()
                .contains("view")
        );
        req.messages[1].content[0]["content"][0]["tool_name"] = json!("unknown");
        assert!(super::super::request::translate_request(&req, "grok-4.7".into()).is_err());
    }
}
