//! Grok-owned replay state, shared with native Codex/Kiro request boundaries.
use llm_access_support::provider_replay::{self, Source};
use serde_json::Value;

pub const PREFIX: &str = provider_replay::GROK_PREFIX;

pub fn encode(item: &Value) -> anyhow::Result<String> {
    provider_replay::encode(Source::Grok, item)
}

pub fn decode(signature: &str) -> anyhow::Result<Option<Value>> {
    Ok(provider_replay::decode(signature)?
        .and_then(|(source, item)| (source == Source::Grok).then_some(item)))
}
