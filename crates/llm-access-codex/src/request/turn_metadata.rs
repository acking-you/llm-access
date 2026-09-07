//! Codex's compatibility header omits the body's unbounded tool inventory.
//!
//! ```text
//! full turn metadata ──> client_metadata["x-codex-turn-metadata"]
//!         └─ omit tool_namespaces_info ─> ASCII JSON ─> HTTP / WS header
//! ```

use std::io;

use serde::{ser::SerializeMap, Serialize, Serializer};
use serde_json::{Map, Value};

struct CompatibilityMetadata<'a>(&'a Map<String, Value>);

impl Serialize for CompatibilityMetadata<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for (key, value) in self.0 {
            // Codex keeps the unbounded tool inventory exclusively in the body.
            if key != "tool_namespaces_info" {
                map.serialize_entry(key, value)?;
            }
        }
        map.end()
    }
}

struct AsciiJsonFormatter;

impl serde_json::ser::Formatter for AsciiJsonFormatter {
    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        // serde_json still owns JSON escaping; only non-ASCII fragments need
        // extra escaping, including UTF-16 surrogate pairs for non-BMP text.
        let mut start = 0;
        for (index, ch) in fragment.char_indices() {
            if ch.is_ascii() {
                continue;
            }
            writer.write_all(&fragment.as_bytes()[start..index])?;
            for code_unit in ch.encode_utf16(&mut [0; 2]) {
                write!(writer, "\\u{code_unit:04x}")?;
            }
            start = index + ch.len_utf8();
        }
        writer.write_all(&fragment.as_bytes()[start..])
    }
}

/// Serialize the same slim, ASCII-safe turn header used by Codex core.
/// The borrowed projection never removes fields from the body metadata.
pub fn encode_codex_turn_metadata_header(turn: &Map<String, Value>) -> serde_json::Result<String> {
    let mut bytes = Vec::new();
    CompatibilityMetadata(turn)
        .serialize(&mut serde_json::Serializer::with_formatter(&mut bytes, AsciiJsonFormatter))?;
    String::from_utf8(bytes)
        .map_err(|error| serde_json::Error::io(io::Error::new(io::ErrorKind::InvalidData, error)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn header_omits_inventory_and_round_trips_unicode_without_mutating_body() {
        let body = json!({
            "thread_id": "thread",
            "tool_namespaces_info": {"huge": "x".repeat(32_000)},
            "workspaces": {"/tmp/東京": {"label": "Agentlarım 🚀\n\"\\"}},
        });
        let encoded = encode_codex_turn_metadata_header(body.as_object().expect("metadata object"))
            .expect("encode compatibility header");
        assert!(encoded.is_ascii());
        assert!(encoded.len() < 256);
        assert!(encoded.contains("\\ud83d\\ude80"));
        let header: Value = serde_json::from_str(&encoded).expect("parse ASCII header");
        assert_eq!(header["workspaces"], body["workspaces"]);
        assert_eq!(header["thread_id"], "thread");
        assert!(header.get("tool_namespaces_info").is_none());
        assert_eq!(
            body["tool_namespaces_info"]["huge"]
                .as_str()
                .expect("tool inventory string")
                .len(),
            32_000
        );
    }
}
