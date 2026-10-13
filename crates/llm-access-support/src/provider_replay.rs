//! Request-carried provider provenance for opaque reasoning/checkpoints.
//! A prefix is a format discriminator, never authentication or authorization.
//! Only protocol fields are inspected; tool JSON and user text remain
//! untouched.
use anyhow::{bail, ensure, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Map, Value};

/// Grok Responses state carried through either public protocol.
pub const GROK_PREFIX: &str = "grok_reasoning_v1:";
/// Explicitly portable plaintext checkpoint format.
pub const COMPACTION_PREFIX: &str = "llm_access_compaction_v1:";
/// Maximum decoded provider item, excluding base64 expansion.
pub const MAX_ITEM_BYTES: usize = 512 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Upstream that owns an opaque replay item.
pub enum Source {
    /// Native Codex Responses.
    Codex,
    /// Native Kiro conversation history.
    Kiro,
    /// Grok Build Responses.
    Grok,
}

impl Source {
    /// Versioned wire prefix for this provider.
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Codex => "codex_reasoning_v1:",
            Self::Kiro => "kiro_reasoning_v1:",
            Self::Grok => GROK_PREFIX,
        }
    }
}

/// Encode a bounded original provider item without changing its identity.
pub fn encode(source: Source, item: &Value) -> Result<String> {
    validate_item(item)?;
    let bytes = serde_json::to_vec(item)?;
    ensure!(bytes.len() <= MAX_ITEM_BYTES, "provider replay item exceeds 512 KiB");
    Ok(format!("{}{}", source.prefix(), STANDARD.encode(bytes)))
}

/// Decode a recognized envelope once; reject malformed or oversized data.
pub fn decode(signature: &str) -> Result<Option<(Source, Value)>> {
    let Some((source, data)) = [Source::Codex, Source::Kiro, Source::Grok]
        .into_iter()
        .find_map(|source| {
            signature
                .strip_prefix(source.prefix())
                .map(|data| (source, data))
        })
    else {
        return Ok(None);
    };
    ensure!(
        data.len() <= MAX_ITEM_BYTES.div_ceil(3) * 4,
        "provider replay signature exceeds 512 KiB"
    );
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| anyhow::anyhow!("invalid provider replay signature"))?;
    ensure!(bytes.len() <= MAX_ITEM_BYTES, "provider replay item exceeds 512 KiB");
    let item: Value = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow::anyhow!("invalid provider replay item"))?;
    validate_item(&item)?;
    // Do not recursively decode attacker-controlled envelopes.
    if item["encrypted_content"].as_str().is_some_and(is_tagged) {
        bail!("nested provider replay envelope");
    }
    Ok(Some((source, item)))
}

/// Whether a value uses one of the reserved gateway provenance prefixes.
pub fn is_tagged(value: &str) -> bool {
    [Source::Codex, Source::Kiro, Source::Grok]
        .into_iter()
        .any(|source| value.starts_with(source.prefix()))
}

fn validate_item(item: &Value) -> Result<()> {
    ensure!(
        matches!(item["type"].as_str(), Some("reasoning" | "compaction" | "context_compaction")),
        "invalid provider replay item type"
    );
    ensure!(
        item["id"].as_str().is_some_and(|id| !id.is_empty()),
        "invalid provider replay item identity"
    );
    Ok(())
}

/// Plaintext remains assistant history; an opaque checkpoint cannot confer
/// system/developer authority or reconstruct missing conversation state.
pub fn plaintext(item: &Value) -> Option<Value> {
    let content: Vec<_> = ["summary", "content"]
        .into_iter()
        .flat_map(|field| item[field].as_array().into_iter().flatten())
        .filter_map(|part| part["text"].as_str())
        .filter(|text| !text.is_empty())
        .map(|text| json!({"type":"output_text","text":text}))
        .collect();
    (!content.is_empty()).then(|| json!({"type":"message","role":"assistant","content":content}))
}

fn is_antigravity_replay(value: &str) -> bool {
    ["ag_call_v1:", "ag_search_v1:", "ag_content_v1:"]
        .iter()
        .any(|prefix| value.starts_with(prefix))
}

/// Unwrap native state and lower foreign state before upstream validation.
/// Returns the count of foreign opaque items removed (including those whose
/// readable content was preserved). Untagged historical client data is intact.
pub fn adapt_responses(root: &mut Map<String, Value>, destination: Source) -> Result<usize> {
    let Some(items) = root.get_mut("input").and_then(Value::as_array_mut) else { return Ok(0) };
    let mut omitted = 0;
    let mut out = Vec::with_capacity(items.len());
    for mut item in std::mem::take(items) {
        if let Some(plain) = portable_compaction(&item)? {
            out.push(plain);
            continue;
        }
        if matches!(item["type"].as_str(), Some("reasoning" | "compaction" | "context_compaction"))
        {
            if item["encrypted_content"]
                .as_str()
                .is_some_and(is_antigravity_replay)
            {
                omitted += 1;
                if let Some(readable) = plaintext(&item) {
                    out.push(readable);
                }
                continue;
            }
            if let Some((source, native)) = item["encrypted_content"]
                .as_str()
                .map(decode)
                .transpose()?
                .flatten()
            {
                if source == destination {
                    item = native;
                } else {
                    omitted += 1;
                    let Some(readable) = plaintext(&native) else { continue };
                    item = readable;
                }
            }
        }
        out.push(item);
    }
    *items = out;
    Ok(omitted)
}

/// Keep provider-owned Messages replay state within its provider boundary.
/// Foreign opaque blocks have no portable text; callers may omit the returned
/// empty text block while preserving adjacent tool calls and results.
pub fn foreign_thinking(block: &Value, destination: Source) -> Result<Option<Value>> {
    let opaque = match block["type"].as_str() {
        Some("thinking") => block["signature"].as_str(),
        Some("redacted_thinking") => block["data"].as_str(),
        _ => return Ok(None),
    };
    // Antigravity owns these versioned tool/search replay envelopes. They are
    // not native encrypted reasoning bytes for any of the destinations here.
    if opaque.is_some_and(is_antigravity_replay) {
        return Ok(Some(json!({"type":"text", "text":block["thinking"].as_str().unwrap_or("")})));
    }
    let Some((source, native)) = opaque.map(decode).transpose()?.flatten() else {
        return Ok(None);
    };
    if source == destination {
        return Ok(None);
    }
    let text = block["thinking"]
        .as_str()
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            plaintext(&native)
                .into_iter()
                .flat_map(|value| value["content"].as_array().cloned().unwrap_or_default())
                .filter_map(|part| part["text"].as_str().map(str::to_owned))
                .collect::<Vec<_>>()
                .join("\n")
        });
    Ok(Some(json!({"type":"text","text":text})))
}

/// Tag both streamed output items and the final response snapshot identically.
pub fn tag_response(value: &mut Value, source: Source) -> Result<()> {
    fn tag(item: &mut Value, source: Source) -> Result<()> {
        if matches!(item["type"].as_str(), Some("reasoning" | "compaction" | "context_compaction"))
            && item["encrypted_content"]
                .as_str()
                .is_some_and(|s| !s.is_empty() && !is_tagged(s))
        {
            item["encrypted_content"] = Value::String(encode(source, item)?);
        }
        Ok(())
    }
    if let Some(item) = value.get_mut("item") {
        tag(item, source)?;
    }
    for item in value
        .get_mut("output")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        tag(item, source)?;
    }
    if let Some(response) = value.get_mut("response") {
        for item in response
            .get_mut("output")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            tag(item, source)?;
        }
    }
    Ok(())
}

/// Portable compaction is explicitly a plaintext summary, never a ciphertext.
/// Restoring it before native validation also makes a later Codex turn safe.
pub fn portable_compaction(item: &Value) -> Result<Option<Value>> {
    if item["type"] != "compaction" {
        return Ok(None);
    }
    let Some(payload) = item["encrypted_content"]
        .as_str()
        .and_then(|value| value.strip_prefix(COMPACTION_PREFIX))
    else {
        return Ok(None);
    };
    const MAX_SUMMARY_BYTES: usize = 4 * 1024 * 1024;
    ensure!(payload.len() <= MAX_SUMMARY_BYTES * 6, "compaction checkpoint exceeds size limit");
    let summary: String = serde_json::from_str(payload)?;
    ensure!(
        !summary.trim().is_empty() && summary.len() <= MAX_SUMMARY_BYTES,
        "invalid compaction checkpoint summary"
    );
    Ok(Some(
        json!({"type":"message","role":"user","content":[{"type":"input_text","text":format!("Continuation summary of the earlier conversation:\n{summary}")}]}),
    ))
}

/// Reject upstream-owned references when a route requires complete inline
/// history. Only protocol media parts are inspected, never tool arguments or
/// plain text.
pub fn validate_portable_history(value: &Value) -> Result<(), &'static str> {
    if ["previous_response_id", "conversation"]
        .iter()
        .any(|field| value.get(*field).is_some_and(|v| !v.is_null()))
    {
        return Err("Routing across services requires complete input history; \
                    previous_response_id and conversation belong to one upstream.");
    }
    if value.pointer("/prompt/id").is_some_and(|v| !v.is_null()) {
        return Err("Routing across services requires inline instructions instead of an upstream \
                    prompt id.");
    }
    if value["input"]
        .as_array()
        .is_some_and(|items| items.iter().any(|item| item["type"] == "item_reference"))
    {
        return Err(
            "Routing across services requires complete input items instead of item_reference."
        );
    }
    let has_file_id = value["input"].as_array().into_iter().flatten().any(|item| {
        let field = if item["type"] == "function_call_output" { "output" } else { "content" };
        item[field].as_array().into_iter().flatten().any(|part| {
            matches!(part["type"].as_str(), Some("input_file" | "input_image"))
                && part.get("file_id").is_some_and(|id| !id.is_null())
        })
    });
    if has_file_id {
        return Err("Routing across services cannot use account-bound file_id references; use \
                    inline content or a native route.");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn antigravity_replay_is_not_native_thinking_for_other_providers() {
        for destination in [Source::Codex, Source::Kiro, Source::Grok] {
            for prefix in ["ag_call_v1:", "ag_search_v1:", "ag_content_v1:"] {
                let data = format!("{prefix}opaque");
                let mut responses = json!({"input":[
                    {"type":"reasoning","encrypted_content":data,"summary":[{"type":"summary_text","text":"visible context"}]},
                    {"type":"reasoning","encrypted_content":data},
                    {"type":"function_call","arguments":{"data":data}},
                    {"role":"user","content":data}
                ]});
                assert_eq!(
                    adapt_responses(
                        responses.as_object_mut().expect("response object"),
                        destination
                    )
                    .expect("foreign Antigravity reasoning"),
                    2
                );
                assert_eq!(responses["input"].as_array().expect("input array").len(), 3);
                assert_eq!(responses["input"][0]["content"][0]["text"], "visible context");
                assert_eq!(responses["input"][1]["arguments"]["data"], data);
                assert_eq!(responses["input"][2]["content"], data);
                assert_eq!(
                    foreign_thinking(&json!({"type":"redacted_thinking","data":data}), destination)
                        .expect("valid provider replay"),
                    Some(json!({"type":"text","text":""}))
                );
                assert_eq!(
                    foreign_thinking(
                        &json!({"type":"thinking","thinking":"visible context","signature":data}),
                        destination
                    )
                    .expect("valid provider replay"),
                    Some(json!({"type":"text","text":"visible context"}))
                );
                for block in [
                    json!({"type":"text","text":data}),
                    json!({"type":"tool_use","input":{"data":data}}),
                    json!({"type":"tool_result","content":data}),
                    json!({"type":"redacted_thinking","data":"bmF0aXZlKz0="}),
                ] {
                    assert!(foreign_thinking(&block, destination)
                        .expect("valid provider replay")
                        .is_none());
                }
            }
        }
    }

    #[test]
    fn tagged_redacted_state_is_only_replayed_to_its_owner() {
        let native = json!({"type":"reasoning","id":"rs_a","summary":[{"text":"past plan"}],"encrypted_content":"cipher"});
        let data = encode(Source::Grok, &native).expect("valid provider replay");
        let block = json!({"type":"redacted_thinking","data":data});
        assert!(foreign_thinking(&block, Source::Grok)
            .expect("valid provider replay")
            .is_none());
        assert_eq!(
            foreign_thinking(&block, Source::Kiro).expect("valid provider replay"),
            Some(json!({"type":"text","text":"past plan"}))
        );
    }

    #[test]
    fn tagged_state_round_trips_only_to_its_owner() {
        let native = json!({"type":"reasoning","id":"rs_a","content":[{"type":"reasoning_text","text":"plan"}],"encrypted_content":"cipher"});
        let mut response = json!({"output":[native.clone()]});
        tag_response(&mut response, Source::Grok).expect("tag");
        let tagged = response["output"][0].clone();
        for source in [Source::Codex, Source::Kiro, Source::Grok] {
            let mut root = json!({"input":[tagged.clone(),{"type":"function_call_output","call_id":"c","output":{"encrypted_content":"application data"}}]});
            let count =
                adapt_responses(root.as_object_mut().expect("root"), source).expect("replay");
            assert_eq!(count, usize::from(source != Source::Grok));
            assert_eq!(
                root["input"][0],
                if source == Source::Grok {
                    native.clone()
                } else {
                    plaintext(&native).expect("text")
                }
            );
            assert_eq!(root["input"][1]["output"]["encrypted_content"], "application data");
        }
        assert!(decode(&format!("{GROK_PREFIX}bad!")).is_err());
        assert!(decode(&format!("{GROK_PREFIX}{}", "a".repeat(MAX_ITEM_BYTES * 2))).is_err());
        assert!(decode(&encode(Source::Grok, &tagged).expect("encode outer")).is_err());
    }
}
