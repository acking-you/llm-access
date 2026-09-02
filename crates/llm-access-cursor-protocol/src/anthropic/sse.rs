use llm_access_support::sse::SseDecoder;
pub use llm_access_support::sse::{SseEvent, encode_sse_vec as encode_sse_event};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseParseStats {
    pub bytes_read: usize,
    pub chunk_count: usize,
    pub event_count: usize,
}

pub fn parse_sse_events(input: &[u8]) -> Vec<SseEvent> {
    parse_sse_events_with_stats(input).0
}

pub fn parse_sse_events_with_stats(input: &[u8]) -> (Vec<SseEvent>, SseParseStats) {
    let mut decoder = SseDecoder::new(input.len().max(1));
    let mut events = decoder.push(input).unwrap_or_default();
    if let Ok(Some(event)) = decoder.finish_event() {
        events.push(event);
    }
    let stats = SseParseStats {
        bytes_read: input.len(),
        chunk_count: input.split(|byte| matches!(byte, b'\n' | b'\r')).count(),
        event_count: events.len(),
    };
    (events, stats)
}
