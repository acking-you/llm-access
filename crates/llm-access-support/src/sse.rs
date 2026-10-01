//! Provider-neutral Server-Sent Event wire encoding.

use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// Provider-neutral decoded SSE event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SseEvent {
    /// Optional SSE event name.
    pub event: Option<String>,
    /// Joined `data` fields.
    pub data: String,
}

/// Incremental, bounded SSE decoder shared by streaming providers.
pub struct SseDecoder {
    frame: Vec<u8>,
    line_start: usize,
    skip_lf: bool,
    max_frame_bytes: usize,
    at_stream_start: bool,
    bom_prefix_len: usize,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self::new(1024 * 1024)
    }
}

impl SseDecoder {
    /// Create a decoder with an explicit maximum buffered frame size.
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            frame: Vec::new(),
            line_start: 0,
            skip_lf: false,
            max_frame_bytes,
            at_stream_start: true,
            bom_prefix_len: 0,
        }
    }

    /// Decode every complete frame in the next byte chunk.
    pub fn push(&mut self, input: &[u8]) -> anyhow::Result<Vec<SseEvent>> {
        let mut events = Vec::new();
        for &byte in input {
            // EventSource ignores exactly one leading UTF-8 BOM. Keep at most
            // its three bytes across chunks; a later BOM is ordinary content.
            const BOM: &[u8] = &[0xef, 0xbb, 0xbf];
            if self.at_stream_start {
                if byte == BOM[self.bom_prefix_len] {
                    self.bom_prefix_len += 1;
                    if self.bom_prefix_len == BOM.len() {
                        self.at_stream_start = false;
                    }
                    continue;
                }
                self.at_stream_start = false;
                for &pending in &BOM[..self.bom_prefix_len] {
                    self.push_byte(pending)?;
                }
            }
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\n' => self.end_line(&mut events)?,
                b'\r' => {
                    self.end_line(&mut events)?;
                    self.skip_lf = true;
                },
                _ => self.push_byte(byte)?,
            }
        }
        Ok(events)
    }

    /// Require the stream to end at an SSE frame boundary.
    pub fn finish(&self) -> anyhow::Result<()> {
        if self.at_stream_start && self.bom_prefix_len != 0 {
            anyhow::bail!("SSE stream ended with an incomplete UTF-8 BOM");
        }
        if self.frame.is_empty() {
            Ok(())
        } else {
            anyhow::bail!("SSE stream ended with an incomplete frame")
        }
    }

    /// Decode a final unterminated frame for bounded/buffered payloads.
    pub fn finish_event(&mut self) -> anyhow::Result<Option<SseEvent>> {
        if self.at_stream_start && self.bom_prefix_len != 0 {
            anyhow::bail!("SSE stream ended with an incomplete UTF-8 BOM");
        }
        if self.frame.is_empty() {
            return Ok(None);
        }
        let event = parse_frame(&self.frame)?;
        self.frame.clear();
        self.line_start = 0;
        Ok(event)
    }

    fn push_byte(&mut self, byte: u8) -> anyhow::Result<()> {
        if self.frame.len() >= self.max_frame_bytes {
            anyhow::bail!("SSE frame exceeds the size limit");
        }
        self.frame.push(byte);
        Ok(())
    }

    fn end_line(&mut self, events: &mut Vec<SseEvent>) -> anyhow::Result<()> {
        if self.frame.len() == self.line_start {
            if !self.frame.is_empty() {
                if let Some(event) = parse_frame(&self.frame)? {
                    events.push(event);
                }
            }
            self.frame.clear();
            self.line_start = 0;
            return Ok(());
        }
        self.push_byte(b'\n')?;
        self.line_start = self.frame.len();
        Ok(())
    }
}

fn parse_frame(frame: &[u8]) -> anyhow::Result<Option<SseEvent>> {
    let frame = std::str::from_utf8(frame)
        .map_err(|_| anyhow::anyhow!("SSE frame contains invalid UTF-8"))?;
    let mut event = None;
    let mut data = Vec::new();
    for line in frame.lines() {
        if line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event = Some(value.to_owned()),
            "data" => data.push(value),
            _ => {},
        }
    }
    if data.is_empty() {
        // Per the SSE dispatch algorithm, comments and field-only heartbeats
        // with no data buffer do not dispatch an event.
        return Ok(None);
    }
    Ok(Some(SseEvent {
        event,
        data: data.join("\n"),
    }))
}

/// Encode one SSE frame, preserving optional standard fields.
pub fn encode_sse_fields(
    event: Option<&str>,
    data: &str,
    id: Option<&str>,
    retry: Option<Duration>,
) -> Bytes {
    let mut encoded = String::new();
    if let Some(event) = event.filter(|event| !event.is_empty()) {
        encoded.push_str("event: ");
        encoded.push_str(event);
        encoded.push('\n');
    }
    if let Some(id) = id.filter(|id| !id.is_empty()) {
        encoded.push_str("id: ");
        encoded.push_str(id);
        encoded.push('\n');
    }
    if let Some(retry) = retry {
        encoded.push_str("retry: ");
        encoded.push_str(&retry.as_millis().to_string());
        encoded.push('\n');
    }
    for line in data.split('\n') {
        encoded.push_str("data: ");
        encoded.push_str(line);
        encoded.push('\n');
    }
    encoded.push('\n');
    Bytes::from(encoded)
}

/// Encode the common event + data form.
pub fn encode_sse(event: Option<&str>, data: &str) -> Bytes {
    encode_sse_fields(event, data, None, None)
}

/// Compatibility helper for protocol code that accumulates byte vectors.
pub fn encode_sse_vec(event: Option<&str>, data: &str) -> Vec<u8> {
    encode_sse(event, data).to_vec()
}

/// Encode a JSON payload without duplicating provider-specific framing code.
pub fn encode_json_sse(event: &str, data: &serde_json::Value) -> Bytes {
    encode_sse(Some(event), &serde_json::to_string(data).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    #[test]
    fn leading_utf8_bom_survives_every_chunk_boundary() {
        let wire = "\u{feff}data: {\"text\":\"\u{feff}inside\"}\r\n\r\n".as_bytes();
        for split in 0..=wire.len() {
            let mut decoder = super::SseDecoder::default();
            let mut events = decoder.push(&wire[..split]).expect("valid first chunk");
            events.extend(decoder.push(&wire[split..]).expect("valid second chunk"));
            decoder.finish().expect("complete SSE frame");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].data, "{\"text\":\"\u{feff}inside\"}");
        }
        let mut decoder = super::SseDecoder::default();
        decoder.push(&[0xef, 0xbb]).expect("pending BOM");
        assert!(decoder.finish().is_err());
        assert!(decoder.finish_event().is_err());
    }
    use std::time::Duration;

    use super::{SseDecoder, SseEvent, encode_sse_fields};

    #[test]
    fn encodes_multiline_data_and_optional_fields() {
        let encoded = encode_sse_fields(
            Some("message"),
            "one\ntwo",
            Some("event-1"),
            Some(Duration::from_millis(250)),
        );
        assert_eq!(
            encoded.as_ref(),
            b"event: message\nid: event-1\nretry: 250\ndata: one\ndata: two\n\n"
        );
    }

    #[test]
    fn decoder_handles_chunk_boundaries_and_crlf() {
        let input = b": note\r\nevent: delta\r\ndata: one\r\ndata: two\r\n\r\n";
        for split in 0..=input.len() {
            let mut decoder = SseDecoder::default();
            let mut events = decoder
                .push(&input[..split])
                .expect("first SSE chunk should decode");
            events.extend(
                decoder
                    .push(&input[split..])
                    .expect("second SSE chunk should decode"),
            );
            decoder.finish().expect("complete SSE input should finish");
            assert_eq!(events, vec![SseEvent {
                event: Some("delta".into()),
                data: "one\ntwo".into(),
            }]);
        }
    }

    #[test]
    fn decoder_ignores_comment_only_heartbeats() {
        let mut decoder = SseDecoder::default();
        let events = decoder
            .push(b": keepalive\n\ndata: payload\n\n")
            .expect("comment heartbeat is valid SSE");

        assert_eq!(events, vec![SseEvent {
            event: None,
            data: "payload".into(),
        }]);
        decoder.finish().expect("decoder ends at a frame boundary");
    }
}
