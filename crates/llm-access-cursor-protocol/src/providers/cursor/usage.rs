//! Cursor stream-event accounting.
pub use llm_access_managed_protocol::usage::{UsageProvenance, UsageProvenanceHandle};
pub fn from_events(
    events: &[super::response::CursorStreamEvent],
    estimated_input_tokens: u64,
) -> UsageProvenance {
    let mut usage = UsageProvenance {
        estimated_input_tokens,
        ..Default::default()
    };
    for event in events {
        match event {
            super::response::CursorStreamEvent::Usage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
                reasoning_tokens,
            } => usage.record(
                *input_tokens,
                *output_tokens,
                *cache_read_tokens,
                *cache_write_tokens,
                *reasoning_tokens,
            ),
            super::response::CursorStreamEvent::OutputTokenDelta {
                tokens,
            } => {
                usage.estimated_output_tokens =
                    usage.estimated_output_tokens.saturating_add(*tokens)
            },
            super::response::CursorStreamEvent::End => break,
            _ => {},
        }
    }
    usage
}
