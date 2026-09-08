//! Collect the same Messages SSE used by streaming callers into a JSON reply.

use anyhow::{Context, bail};
use serde_json::{Value, json};

pub(crate) fn message_from_sse(bytes: &[u8]) -> anyhow::Result<Value> {
    let mut decoder = llm_access_support::sse::SseDecoder::new(8 * 1024 * 1024);
    let mut message = Value::Null;
    let mut blocks = Vec::new();
    let mut arguments = std::collections::BTreeMap::<usize, String>::new();
    let mut stopped = false;
    for event in decoder.push(bytes)? {
        let data: Value = serde_json::from_str(&event.data)?;
        match data["type"].as_str() {
            Some("message_start") => message = data["message"].clone(),
            Some("content_block_start") => {
                let index = data["index"].as_u64().context("Missing content index")? as usize;
                if index != blocks.len() {
                    bail!("Non-contiguous content blocks");
                }
                blocks.push(data["content_block"].clone());
            },
            Some("content_block_delta") => {
                let index = data["index"].as_u64().context("Missing content index")? as usize;
                let block = blocks
                    .get_mut(index)
                    .context("Delta without a content block")?;
                let delta = &data["delta"];
                match delta["type"].as_str() {
                    Some("text_delta" | "thinking_delta" | "signature_delta") => {
                        let field = match delta["type"].as_str() {
                            Some("thinking_delta") => "thinking",
                            Some("signature_delta") => "signature",
                            _ => "text",
                        };
                        let mut text = block[field].as_str().unwrap_or_default().to_string();
                        text.push_str(delta[field].as_str().context("Invalid text delta")?);
                        block[field] = Value::String(text);
                    },
                    Some("input_json_delta") => arguments.entry(index).or_default().push_str(
                        delta["partial_json"]
                            .as_str()
                            .context("Invalid tool delta")?,
                    ),
                    _ => {},
                }
            },
            Some("message_delta") => {
                if let Some(reason) = data.pointer("/delta/stop_reason").filter(|v| !v.is_null()) {
                    message["stop_reason"] = reason.clone();
                }
                if let Some(usage) = data["usage"].as_object() {
                    for (key, value) in usage {
                        message["usage"][key] = value.clone();
                    }
                }
            },
            Some("message_stop") => stopped = true,
            Some("error") => bail!("Messages stream failed"),
            _ => {},
        }
    }
    decoder.finish()?;
    if !stopped || message.is_null() {
        bail!("Messages stream has no terminal event");
    }
    for (index, input) in arguments {
        blocks[index]["input"] = serde_json::from_str(&input)?;
    }
    message["content"] = json!(blocks);
    Ok(message)
}
