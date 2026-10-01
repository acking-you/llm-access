//! Carry a native Responses reasoning item through Messages' opaque signature.
//! Request-local and bounded: no conversation cache or disk state is needed.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;

pub const PREFIX: &str = "grok_reasoning_v1:";
const MAX_ITEM_BYTES: usize = 512 * 1024;

pub fn encode(item: &Value) -> anyhow::Result<String> {
    let bytes = serde_json::to_vec(item)?;
    if bytes.len() > MAX_ITEM_BYTES {
        anyhow::bail!("Grok reasoning item exceeds the replay limit");
    }
    Ok(format!("{PREFIX}{}", STANDARD.encode(bytes)))
}

pub fn decode(signature: &str) -> anyhow::Result<Option<Value>> {
    let Some(data) = signature.strip_prefix(PREFIX) else {
        return Ok(None);
    };
    if data.len() > MAX_ITEM_BYTES.div_ceil(3) * 4 {
        anyhow::bail!("Grok reasoning signature exceeds the replay limit");
    }
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| anyhow::anyhow!("invalid Grok reasoning signature"))?;
    if bytes.len() > MAX_ITEM_BYTES {
        anyhow::bail!("Grok reasoning item exceeds the replay limit");
    }
    let item: Value = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow::anyhow!("invalid Grok reasoning item"))?;
    if item["type"] != "reasoning" || item["id"].as_str().is_none_or(str::is_empty) {
        anyhow::bail!("invalid Grok reasoning item identity");
    }
    Ok(Some(item))
}
