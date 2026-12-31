//! A single incremental decoder per HTTP response. The protocol comes from
//! the frozen request, never from body sniffing or client-supplied headers.

use anyhow::{ensure, Result};

use crate::{canonical::Protocol, parser::decoder::EventStreamDecoder, responses, wire::Event};

/// Compare only documented aliases. Family matches or fallback preferences
/// are not evidence that a specific model answered.
pub fn same_reported_model(expected: &str, reported: &str) -> bool {
    use llm_access_kiro_wire::model::decimal_claude_alias;
    expected.eq_ignore_ascii_case(reported)
        || decimal_claude_alias(expected)
            .is_some_and(|name| decimal_claude_alias(reported).as_ref() == Some(&name))
}

/// Decode CreateResponse SSE or GenerateAssistantResponse EventStream straight
/// into the shared inference events consumed by policy, tools and accounting.
pub enum Decoder {
    /// Typed SSE decoder.
    Responses(responses::Decoder),
    /// AWS EventStream decoder.
    Generate(EventStreamDecoder),
}

impl Decoder {
    /// The input protocol must match the compiler used for this physical send.
    pub fn new(protocol: Protocol) -> Self {
        match protocol {
            Protocol::Generate => Self::Generate(EventStreamDecoder::new()),
            Protocol::Responses => Self::Responses(responses::Decoder::default()),
        }
    }

    /// Decode all complete events, retaining any incomplete suffix.
    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<Event>> {
        match self {
            Self::Responses(decoder) => decoder.push(bytes),
            Self::Generate(decoder) => {
                decoder.feed(bytes)?;
                decoder
                    .decode_iter()
                    .map(|frame| Ok(Event::from_frame(frame?)?))
                    .collect()
            },
        }
    }

    /// Decode a complete, bounded response, such as an administrative probe.
    pub fn decode(protocol: Protocol, bytes: &[u8]) -> Result<Vec<Event>> {
        let mut decoder = Self::new(protocol);
        let mut events = decoder.push(bytes)?;
        events.extend(decoder.finish()?);
        Ok(events)
    }

    /// Validate EOF and deliver the final SSE data line even without a newline.
    /// Idle recovery can only be performed by the caller's typed retry policy.
    pub fn finish(&mut self) -> Result<Vec<Event>> {
        match self {
            Self::Responses(decoder) => decoder.finish(),
            Self::Generate(decoder) => {
                ensure!(decoder.pending_bytes() == 0, "truncated Generate event stream frame");
                Ok(Vec::new())
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use llm_access_kiro_wire::parser::frame::encode_json_frame;
    use serde_json::json;

    use super::*;

    #[test]
    fn protocols_converge_on_the_same_events_at_every_split() {
        let mut native = Vec::new();
        encode_json_frame(
            &mut native,
            "event",
            ":event-type",
            "assistantResponseEvent",
            &json!({"content":"你好"}),
        );
        encode_json_frame(
            &mut native,
            "event",
            ":event-type",
            "metadataEvent",
            &json!({"stopReason":"END_TURN", "tokenUsage":{"uncachedInputTokens":3, "outputTokens":1}}),
        );
        let sse =
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"你好\"}\r\n\r\ndata: \
             {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":3,\"\
             output_tokens\":1}}}";
        for (protocol, body) in
            [(Protocol::Generate, native.as_slice()), (Protocol::Responses, sse.as_bytes())]
        {
            for at in 0..=body.len() {
                let mut decoder = Decoder::new(protocol);
                let mut events = decoder.push(&body[..at]).expect("prefix");
                events.extend(decoder.push(&body[at..]).expect("suffix"));
                events.extend(decoder.finish().expect("terminal event"));
                assert!(
                    matches!(&events[..], [Event::AssistantResponse(text), Event::Metadata(meta)]
                    if text.content == "你好" && meta.stop_reason.as_deref() == Some("END_TURN")
                    && meta.token_usage.is_some_and(|u| u.uncached_input_tokens == 3 && u.output_tokens == 1))
                );
            }
        }
        assert!(Decoder::decode(Protocol::Responses, b"data: [DONE]\n").is_err());
        assert!(Decoder::decode(Protocol::Generate, &native[..native.len() - 1]).is_err());
    }
}
