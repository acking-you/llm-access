//! Anthropic-shaped thinking-signature synthesis.
//!
//! Kiro exposes summarized thinking text but not Anthropic's encrypted
//! signature. This module emits a deterministic protobuf envelope matching the
//! observed Anthropic/Claude Code field layout. It is a wire-compatibility
//! value only and is never used to authenticate or inspect model output.

use base64::{engine::general_purpose::STANDARD, Engine as _};
use sha2::{Digest, Sha512};

const THINKING_SIGNATURE_DOMAIN: &[u8] =
    b"staticflow-kiro-anthropic-thinking-signature-anthropic-shape-v6\0";

/// Protobuf header field-1 value identifying the signature kind.
pub const THINKING_SIGNATURE_HEADER_KIND: u64 = 14;
/// Protobuf header field-3 value identifying the signature mode.
pub const THINKING_SIGNATURE_HEADER_MODE: u64 = 2;
/// Byte length of the header field-5 body block.
pub const THINKING_SIGNATURE_HEADER_BODY_LEN: usize = 64;
/// Byte length of the header field-8 trace block.
pub const THINKING_SIGNATURE_HEADER_TRACE_LEN: usize = 8;
/// Byte length of the inner nonce fields (2 and 3).
pub const THINKING_SIGNATURE_HEADER_NONCE_LEN: usize = 12;
/// Byte length of the inner proof field (4).
pub const THINKING_SIGNATURE_HEADER_PROOF_LEN: usize = 48;

const THINKING_SIGNATURE_BODY_SHORT_LEN: usize = 140;
const THINKING_SIGNATURE_BODY_LONG_LEN: usize = 425;
const THINKING_SIGNATURE_BODY_LONG_THRESHOLD: usize = 192;

fn encode_proto_varint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn encode_proto_key(field_number: u32, wire_type: u8, out: &mut Vec<u8>) {
    encode_proto_varint(((field_number as u64) << 3) | u64::from(wire_type), out);
}

fn proto_varint_len(mut value: usize) -> usize {
    let mut len = 1usize;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

fn proto_bytes_field_encoded_len(field_number: u32, content_len: usize) -> usize {
    proto_varint_len(((field_number as usize) << 3) | 2)
        + proto_varint_len(content_len)
        + content_len
}

fn encode_proto_varint_field(field_number: u32, value: u64, out: &mut Vec<u8>) {
    encode_proto_key(field_number, 0, out);
    encode_proto_varint(value, out);
}

fn encode_proto_bytes_field(field_number: u32, value: &[u8], out: &mut Vec<u8>) {
    encode_proto_key(field_number, 2, out);
    encode_proto_varint(value.len() as u64, out);
    out.extend_from_slice(value);
}

fn derive_deterministic_signature_bytes(
    model: &str,
    thinking: &str,
    label: &[u8],
    len: usize,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut counter = 0u32;
    while out.len() < len {
        let mut hasher = Sha512::new();
        hasher.update(THINKING_SIGNATURE_DOMAIN);
        hasher.update(label);
        hasher.update([0]);
        hasher.update(model.as_bytes());
        hasher.update([0]);
        hasher.update(thinking.as_bytes());
        hasher.update(counter.to_le_bytes());
        out.extend_from_slice(&hasher.finalize());
        counter = counter.wrapping_add(1);
    }
    out.truncate(len);
    out
}

fn signature_body_target_len(thinking: &str) -> usize {
    if thinking.len() <= THINKING_SIGNATURE_BODY_LONG_THRESHOLD {
        THINKING_SIGNATURE_BODY_SHORT_LEN
    } else {
        THINKING_SIGNATURE_BODY_LONG_LEN
    }
}

/// Build a deterministic protobuf envelope matching the field layout of recent
/// Anthropic/Claude Code signatures observed locally.
///
/// Kiro does not return an Anthropic encrypted signature, so this value is
/// synthetic and is not cryptographically valid.
pub fn synthetic_thinking_signature(model: &str, thinking: &str) -> String {
    let derive = |label: &[u8], len: usize| {
        derive_deterministic_signature_bytes(model, thinking, label, len)
    };

    let mut header = Vec::new();
    encode_proto_varint_field(1, THINKING_SIGNATURE_HEADER_KIND, &mut header);
    encode_proto_varint_field(3, THINKING_SIGNATURE_HEADER_MODE, &mut header);
    encode_proto_bytes_field(
        5,
        &derive(b"header-body", THINKING_SIGNATURE_HEADER_BODY_LEN),
        &mut header,
    );
    encode_proto_bytes_field(6, model.as_bytes(), &mut header);
    encode_proto_varint_field(7, 0, &mut header);
    encode_proto_bytes_field(
        8,
        &derive(b"header-trace", THINKING_SIGNATURE_HEADER_TRACE_LEN),
        &mut header,
    );

    let field_2 = derive(b"field-2", THINKING_SIGNATURE_HEADER_NONCE_LEN);
    let field_3 = derive(b"field-3", THINKING_SIGNATURE_HEADER_NONCE_LEN);
    let field_4 = derive(b"field-4", THINKING_SIGNATURE_HEADER_PROOF_LEN);
    let field_5 = derive(b"field-5", signature_body_target_len(thinking));
    let expected_payload_len = proto_bytes_field_encoded_len(1, header.len())
        + proto_bytes_field_encoded_len(2, field_2.len())
        + proto_bytes_field_encoded_len(3, field_3.len())
        + proto_bytes_field_encoded_len(4, field_4.len())
        + proto_bytes_field_encoded_len(5, field_5.len());

    let mut payload = Vec::with_capacity(expected_payload_len);
    encode_proto_bytes_field(1, &header, &mut payload);
    encode_proto_bytes_field(2, &field_2, &mut payload);
    encode_proto_bytes_field(3, &field_3, &mut payload);
    encode_proto_bytes_field(4, &field_4, &mut payload);
    encode_proto_bytes_field(5, &field_5, &mut payload);
    debug_assert_eq!(payload.len(), expected_payload_len);

    let mut envelope = Vec::new();
    encode_proto_bytes_field(2, &payload, &mut envelope);
    encode_proto_varint_field(3, 1, &mut envelope);
    STANDARD.encode(envelope)
}

#[cfg(test)]
mod tests {
    use base64::Engine as _;

    use super::{synthetic_thinking_signature, STANDARD};

    #[test]
    fn synthetic_signature_is_deterministic_and_anthropic_shaped() {
        let first = synthetic_thinking_signature("claude-sonnet-4-6", "thinking");
        let second = synthetic_thinking_signature("claude-sonnet-4-6", "thinking");
        assert_eq!(first, second);
        assert!(STANDARD.decode(first).is_ok());
    }

    #[test]
    fn synthetic_signature_is_bound_to_model_and_thinking() {
        let base = synthetic_thinking_signature("claude-sonnet-4-6", "thinking");
        assert_ne!(base, synthetic_thinking_signature("claude-opus-4-6", "thinking"));
        assert_ne!(base, synthetic_thinking_signature("claude-sonnet-4-6", "different"));
    }
}
