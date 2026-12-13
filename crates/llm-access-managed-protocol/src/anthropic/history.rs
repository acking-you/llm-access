//! Plaintext history for authenticated cross-provider Messages fallbacks.

use anyhow::Result;
use llm_access_support::provider_replay;
use serde_json::json;

use super::MessagesRequest;

/// Preserve readable foreign reasoning and the destination's native replay.
/// Call only for a trusted internal fallback, as with Responses' PlaintextOnly
/// policy. Ordinary native requests keep their original opaque signatures.
pub fn prepare_fallback_history(
    body: &mut MessagesRequest,
    native_prefixes: &[&str],
) -> Result<usize> {
    let mut omitted = 0;
    for message in &mut body.messages {
        if message.role != "assistant" {
            continue;
        }
        let Some(blocks) = message.content.as_array_mut() else { continue };
        let mut plain = Vec::with_capacity(blocks.len());
        for block in std::mem::take(blocks) {
            let opaque = match block["type"].as_str() {
                Some("thinking") => block["signature"].as_str(),
                Some("redacted_thinking") => block["data"].as_str(),
                _ => None,
            };
            let Some(opaque) = opaque.filter(|value| !value.is_empty()) else {
                plain.push(block);
                continue;
            };
            if native_prefixes
                .iter()
                .any(|prefix| opaque.starts_with(prefix))
            {
                plain.push(block);
                continue;
            }
            let native = provider_replay::decode(opaque)?.map(|(_, native)| native);
            omitted += 1;
            if let Some(text) = block["thinking"].as_str().filter(|text| !text.is_empty()) {
                plain.push(json!({"type":"text", "text":text}));
            } else if let Some(readable) = native.as_ref().and_then(provider_replay::plaintext) {
                for part in readable["content"].as_array().into_iter().flatten() {
                    if let Some(text) = part["text"].as_str() {
                        plain.push(json!({"type":"text", "text":text}));
                    }
                }
            }
        }
        *blocks = plain;
    }
    body.messages.retain(|message| {
        message.role != "assistant"
            || message
                .content
                .as_array()
                .is_none_or(|blocks| !blocks.is_empty())
    });
    Ok(omitted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_keeps_native_replay_and_tool_user_data_but_lowers_foreign_reasoning() {
        let foreign = provider_replay::encode(
            provider_replay::Source::Grok,
            &json!({
                "type":"reasoning", "id":"r1", "encrypted_content":"opaque",
                "summary":[{"type":"summary_text", "text":"readable summary"}]
            }),
        )
        .unwrap();
        let mut body: MessagesRequest = serde_json::from_value(json!({"messages":[
            {"role":"assistant", "content":[
                {"type":"thinking", "thinking":"old cursor context", "signature":"cursor-proxy"},
                {"type":"thinking", "thinking":"old native context", "signature":"opaque-native-signature"},
                {"type":"redacted_thinking", "data":foreign},
                {"type":"redacted_thinking", "data":"opaque-without-text"},
                {"type":"redacted_thinking", "data":"fixture_content:native"},
                {"type":"redacted_thinking", "data":"fixture_call:native"},
                {"type":"tool_use", "id":"c1", "name":"read", "input":{"signature":"cursor-proxy"}}
            ]},
            {"role":"user", "content":[
                {"type":"tool_result", "tool_use_id":"c1", "content":"cursor-proxy"},
                {"type":"text", "text":"opaque-native-signature"}
            ]}
        ]})).unwrap();
        let tools = body.messages[0].content[6].clone();
        let user = body.messages[1].content.clone();
        assert_eq!(
            prepare_fallback_history(&mut body, &["fixture_content:", "fixture_call:"]).unwrap(),
            4
        );
        assert_eq!(
            body.messages[0].content,
            json!([
                {"type":"text", "text":"old cursor context"},
                {"type":"text", "text":"old native context"},
                {"type":"text", "text":"readable summary"},
                {"type":"redacted_thinking", "data":"fixture_content:native"},
                {"type":"redacted_thinking", "data":"fixture_call:native"},
                tools
            ])
        );
        assert_eq!(body.messages[1].content, user);
        assert_eq!(
            prepare_fallback_history(&mut body, &["fixture_content:", "fixture_call:"]).unwrap(),
            0
        );
    }

    #[test]
    fn fallback_does_not_hide_malformed_foreign_replay() {
        let mut body: MessagesRequest = serde_json::from_value(json!({"messages":[{
            "role":"assistant", "content":[{"type":"thinking", "signature":"grok_reasoning_v1:!", "thinking":"history"}]
        }]})).unwrap();
        assert!(prepare_fallback_history(&mut body, &["fixture_content:"]).is_err());
    }
}
