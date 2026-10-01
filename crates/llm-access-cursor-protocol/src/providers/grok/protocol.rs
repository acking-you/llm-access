//! Grok Build wire rules shared by native Responses and translated Messages.
//! Source: xai-org/grok-build 2bdd1d6a, sampler/client.rs and
//! sampling-types/conversation/responses.rs under crates/codegen/xai-grok-*.

use serde_json::{Value, json};

use crate::provider::RequestContext;

/// Apply CLI defaults without overwriting explicit caller controls. Reasoning
/// replay keeps the original item order and opaque encrypted content.
pub(super) fn normalize_responses(body: &mut Value) -> anyhow::Result<bool> {
    let object = body
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("Grok request must be an object"))?;
    // Compatibility keeps native envelopes until this selected-provider boundary.
    let tagged = object
        .get("input")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                item["encrypted_content"].as_str().is_some_and(|value| {
                    llm_access_support::provider_replay::is_tagged(value)
                        || value.starts_with(llm_access_support::provider_replay::COMPACTION_PREFIX)
                })
            })
        });
    llm_access_support::provider_replay::adapt_responses(
        object,
        llm_access_support::provider_replay::Source::Grok,
    )?;
    let mut changed = tagged;
    if object.get("store").is_none_or(Value::is_null) {
        object.insert("store".into(), json!(false));
        changed = true;
    }
    if object.get("include").is_none_or(Value::is_null) {
        object.insert("include".into(), json!([]));
        changed = true;
    }
    let include = object
        .get_mut("include")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| anyhow::anyhow!("Grok include must be an array"))?;
    if !include.iter().all(Value::is_string) {
        anyhow::bail!("Grok include must contain strings");
    }
    if !include
        .iter()
        .any(|value| value == "reasoning.encrypted_content")
    {
        include.push(json!("reasoning.encrypted_content"));
        changed = true;
    }
    if object.get("reasoning").is_none_or(Value::is_null) {
        object.insert("reasoning".into(), json!({"summary":"concise"}));
        changed = true;
    }
    let reasoning = object
        .get_mut("reasoning")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| anyhow::anyhow!("Grok reasoning must be an object"))?;
    if !reasoning.contains_key("summary") {
        reasoning.insert("summary".into(), json!("concise"));
        changed = true;
    }
    if let Some(items) = object.get_mut("input").and_then(Value::as_array_mut) {
        for item in items {
            if item["type"] != "reasoning" {
                continue;
            }
            if let Some(signature) = item["encrypted_content"].as_str()
                && let Some(native) = super::translate::reasoning::decode(signature)?
            {
                *item = native;
                changed = true;
            }
            let item = item.as_object_mut().expect("reasoning item");
            changed |= item.remove("status").is_some();
            if let Some(parts) = item.get_mut("content").and_then(Value::as_array_mut) {
                for part in parts {
                    if let Some(part) = part.as_object_mut() {
                        if !part.contains_key("type") {
                            part.insert("type".into(), json!("reasoning_text"));
                            changed = true;
                        }
                    }
                }
            }
        }
    }
    Ok(changed)
}

/// Reuse existing request/session identities; no resident conversation map is
/// needed. Like the CLI, the cache key defaults to the conversation id, while
/// the model header always names the model actually selected by the gateway.
pub(super) fn request_context(
    body: &mut Value,
    model: &str,
    ctx: &RequestContext,
    headers: &mut Vec<(String, String)>,
) -> bool {
    let get = |name: &str| {
        headers
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
    };
    let request_id = get("x-grok-req-id")
        .or_else(|| ctx.client_request_id.clone())
        .filter(|value| super::passthrough_header_value_ok("x-grok-req-id", value))
        .unwrap_or_else(|| ctx.req_id.clone());
    let session = get("x-grok-session-id")
        .or_else(|| ctx.session_id.clone())
        .filter(|value| super::passthrough_header_value_ok("x-grok-session-id", value));
    let conversation = get("x-grok-conv-id")
        .or_else(|| session.clone())
        .or_else(|| {
            body.get("prompt_cache_key")
                .and_then(Value::as_str)
                .filter(|value| super::passthrough_header_value_ok("x-grok-conv-id", value))
                .map(str::to_owned)
        })
        .unwrap_or_else(|| request_id.clone());
    let session = session.unwrap_or_else(|| conversation.clone());
    let changed = body.get("prompt_cache_key").is_none_or(|value| {
        value.is_null() || value.as_str().is_some_and(|value| value.trim().is_empty())
    });
    if changed {
        body["prompt_cache_key"] = json!(conversation);
    }
    for (name, value) in [
        ("x-grok-req-id", request_id),
        ("x-grok-conv-id", conversation),
        ("x-grok-session-id", session),
        ("x-grok-model-override", model.to_owned()),
    ] {
        headers.retain(|(key, _)| !key.eq_ignore_ascii_case(name));
        headers.push((name.into(), value));
    }
    changed
}
