//! Cursor stream-event accounting.
pub use llm_access_managed_protocol::usage::{UsageProvenance, UsageProvenanceHandle};
/// Request-local Cursor estimates, never used by Grok's accounting.
#[derive(Clone, Copy, Debug, Default)]
pub struct CursorUsageEstimate {
    pub input_tokens: u64,
    pub cache_hit_rate_bps: u16,
}

impl From<u64> for CursorUsageEstimate {
    fn from(input_tokens: u64) -> Self {
        Self {
            input_tokens,
            cache_hit_rate_bps: 0,
        }
    }
}

impl CursorUsageEstimate {
    pub fn provenance(self) -> UsageProvenance {
        UsageProvenance {
            estimated_input_tokens: self.input_tokens,
            cursor_cache_hit_rate_bps: Some(self.cache_hit_rate_bps),
            ..Default::default()
        }
    }
}

pub fn from_events(
    events: &[super::response::CursorStreamEvent],
    estimate: impl Into<CursorUsageEstimate>,
) -> UsageProvenance {
    let mut usage = estimate.into().provenance();
    let mut generated_bytes = 0_u64;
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
            super::response::CursorStreamEvent::TextDelta {
                text,
            }
            | super::response::CursorStreamEvent::ThinkingDelta {
                text,
            } => {
                generated_bytes = generated_bytes.saturating_add(text.len() as u64);
            },
            super::response::CursorStreamEvent::NativeTool {
                input, ..
            } => {
                generated_bytes = generated_bytes.saturating_add(input.to_string().len() as u64);
            },
            super::response::CursorStreamEvent::End => break,
            _ => {},
        }
    }
    usage.estimated_output_tokens = usage
        .estimated_output_tokens
        .max(generated_bytes.div_ceil(4));
    usage
}
