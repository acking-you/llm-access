//! Document attachment normalization: media-type canonicalization, name
//! sanitization/generation, and conversion into Kiro document blocks.

use base64::Engine as _;
use sha2::{Digest, Sha256};

use super::{
    invalid_request, normalize::push_normalization_event, ConversionError, NormalizationEvent,
};
use crate::wire::KiroDocument;

pub fn normalize_user_document_block(
    block: &serde_json::Map<String, serde_json::Value>,
    message_index: usize,
    block_index: usize,
    events: &mut Vec<NormalizationEvent>,
) -> Result<serde_json::Value, ConversionError> {
    let normalized = normalize_document_block_payload(block, message_index, block_index)?;
    if normalized != serde_json::Value::Object(block.clone()) {
        push_normalization_event(
            events,
            message_index,
            "user",
            Some(block_index),
            Some("document"),
            "rewrite_content_block",
            "document_block_normalized",
        );
    }
    Ok(normalized)
}

pub fn normalize_document_block_payload(
    block: &serde_json::Map<String, serde_json::Value>,
    message_index: usize,
    block_index: usize,
) -> Result<serde_json::Value, ConversionError> {
    let Some(source) = block.get("source").and_then(serde_json::Value::as_object) else {
        return Err(invalid_request(format!(
            "message {message_index} document block {block_index} is missing source"
        )));
    };
    let Some(source_type) = source
        .get("type")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err(invalid_request(format!(
            "message {message_index} document block {block_index} is missing source.type"
        )));
    };
    let Some(media_type) = source
        .get("media_type")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err(invalid_request(format!(
            "message {message_index} document block {block_index} is missing source.media_type"
        )));
    };
    let Some(source_data) = source
        .get("data")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
    else {
        return Err(invalid_request(format!(
            "message {message_index} document block {block_index} is missing source.data"
        )));
    };

    let normalized_media_type = canonical_document_media_type(media_type).ok_or_else(|| {
        invalid_request(format!(
            "message {message_index} document block {block_index} has unsupported \
             source.media_type `{media_type}`"
        ))
    })?;
    let normalized_data = match source_type {
        "base64" => validate_document_base64(source_data.trim(), normalized_media_type)?,
        "text" => {
            if !document_media_type_supports_text_source(normalized_media_type) {
                return Err(invalid_request(format!(
                    "message {message_index} document block {block_index} only supports \
                     source.type=`text` for plain text, markdown, html, or csv documents"
                )));
            }
            source_data.replace("\r\n", "\n").replace('\r', "\n")
        },
        _ => {
            return Err(invalid_request(format!(
                "message {message_index} document block {block_index} must use \
                 source.type=`base64` or source.type=`text`"
            )))
        },
    };
    let normalized_name = normalize_document_name(
        block.get("name").and_then(serde_json::Value::as_str),
        normalized_media_type,
        &normalized_data,
    );

    Ok(serde_json::json!({
        "type": "document",
        "name": normalized_name,
        "source": {
            "type": source_type,
            "media_type": normalized_media_type,
            "data": normalized_data,
        }
    }))
}

fn canonical_document_media_type(media_type: &str) -> Option<&'static str> {
    match media_type.trim().to_ascii_lowercase().as_str() {
        "application/pdf" => Some("application/pdf"),
        "text/csv" => Some("text/csv"),
        "application/msword" => Some("application/msword"),
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => {
            Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document")
        },
        "application/vnd.ms-excel" => Some("application/vnd.ms-excel"),
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => {
            Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
        },
        "text/html" => Some("text/html"),
        "text/plain" => Some("text/plain"),
        "text/markdown" | "text/md" | "text/x-markdown" => Some("text/markdown"),
        _ => None,
    }
}

fn document_media_type_supports_text_source(media_type: &str) -> bool {
    matches!(media_type, "text/plain" | "text/markdown" | "text/html" | "text/csv")
}

// Kiro IDE validates base64 and binary file signatures before dispatch. Text
// formats deliberately have no magic-byte requirement. This is not a full
// document parser: use exactly the signatures accepted by the IDE.
fn validate_document_base64(data: &str, media_type: &str) -> Result<String, ConversionError> {
    use base64::{
        alphabet,
        engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig},
    };

    if data.is_empty() || !data.len().is_multiple_of(4) {
        return Err(invalid_request("document data has invalid base64 length"));
    }
    // Node's Buffer accepts unused trailing bits; canonicalize the decoded
    // bytes rather than rejecting an attachment that the IDE accepts.
    let decoder = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
    );
    let bytes = decoder
        .decode(data)
        .map_err(|_| invalid_request("document data has invalid base64 characters or padding"))?;
    if bytes.is_empty() {
        return Err(invalid_request("document data is empty"));
    }
    let signature: Option<&[u8]> = match media_type {
        "application/pdf" => Some(b"%PDF"),
        "application/msword" | "application/vnd.ms-excel" => Some(&[0xd0, 0xcf, 0x11, 0xe0]),
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        | "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => {
            Some(b"PK\x03\x04")
        },
        _ => None,
    };
    if signature.is_some_and(|signature| !bytes.starts_with(signature)) {
        return Err(invalid_request(format!(
            "document content does not match declared media type `{media_type}`"
        )));
    }
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

fn document_format_from_media_type(media_type: &str) -> Option<&'static str> {
    match media_type {
        "application/pdf" => Some("pdf"),
        "text/csv" => Some("csv"),
        "application/msword" => Some("doc"),
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => Some("docx"),
        "application/vnd.ms-excel" => Some("xls"),
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => Some("xlsx"),
        "text/html" => Some("html"),
        "text/plain" => Some("txt"),
        "text/markdown" => Some("md"),
        _ => None,
    }
}

fn normalize_document_name(raw_name: Option<&str>, media_type: &str, data: &str) -> String {
    match raw_name.map(str::trim).filter(|value| !value.is_empty()) {
        Some(raw_name) => sanitize_document_name(raw_name),
        None => generate_document_name(media_type, data),
    }
}

fn sanitize_document_name(name: &str) -> String {
    let without_extension = name.rsplit_once('.').map(|(stem, _)| stem).unwrap_or(name);
    let mut sanitized = String::with_capacity(without_extension.len());
    let mut previous_dash = false;
    let mut previous_space = false;
    for ch in without_extension.chars() {
        let normalized = if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '(' | ')' | '[' | ']')
        {
            previous_dash = false;
            previous_space = false;
            Some(ch)
        } else if ch.is_ascii_whitespace() {
            if previous_space {
                None
            } else {
                previous_space = true;
                previous_dash = false;
                Some(' ')
            }
        } else if previous_dash {
            None
        } else {
            previous_dash = true;
            previous_space = false;
            Some('-')
        };
        if let Some(ch) = normalized {
            sanitized.push(ch);
        }
    }
    let trimmed = sanitized.trim();
    if trimmed.is_empty() {
        "document".to_string()
    } else {
        trimmed.chars().take(200).collect()
    }
}

pub fn generate_document_name(media_type: &str, data: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(media_type.as_bytes());
    hasher.update([0]);
    hasher.update(data.as_bytes());
    let hash_hex = format!("{:x}", hasher.finalize());
    format!("document-{}", &hash_hex[..12])
}

fn kiro_document_from_source(
    name: String,
    source: crate::anthropic::types::ImageSource,
) -> Option<KiroDocument> {
    let format = document_format_from_media_type(&source.media_type)?;
    let bytes = match source.source_type.as_str() {
        "base64" => source.data,
        "text" if document_media_type_supports_text_source(&source.media_type) => {
            base64::engine::general_purpose::STANDARD.encode(source.data.as_bytes())
        },
        _ => return None,
    };
    Some(KiroDocument::from_base64(name, format, bytes))
}

pub fn kiro_document_from_block(
    name: Option<String>,
    mut source: crate::anthropic::types::ImageSource,
) -> Result<Option<KiroDocument>, ConversionError> {
    let Some(normalized_media_type) = canonical_document_media_type(&source.media_type) else {
        return Ok(None);
    };
    let normalized_data = match source.source_type.as_str() {
        "base64" => {
            let normalized_data =
                validate_document_base64(source.data.trim(), normalized_media_type)?;
            source.data = normalized_data.clone();
            normalized_data
        },
        "text" if document_media_type_supports_text_source(normalized_media_type) => {
            let normalized_data = source.data.replace("\r\n", "\n").replace('\r', "\n");
            source.data = normalized_data.clone();
            normalized_data
        },
        _ => source.data.clone(),
    };
    let normalized_name =
        normalize_document_name(name.as_deref(), normalized_media_type, &normalized_data);
    source.media_type = normalized_media_type.to_string();
    Ok(kiro_document_from_source(normalized_name, source))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_the_ide_binary_signatures_without_requiring_full_documents() {
        for (mime, bytes) in [
            ("application/pdf", b"%PDF-1.7".as_slice()),
            ("application/msword", &[0xd0, 0xcf, 0x11, 0xe0]),
            ("application/vnd.ms-excel", &[0xd0, 0xcf, 0x11, 0xe0]),
            (
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                b"PK\x03\x04",
            ),
            ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", b"PK\x03\x04"),
        ] {
            let data = base64::engine::general_purpose::STANDARD.encode(bytes);
            assert_eq!(validate_document_base64(&data, mime).expect("valid signature"), data);
            assert!(validate_document_base64("aGVsbG8=", mime).is_err(), "{mime}");
            assert!(validate_document_base64("AA==", mime).is_err(), "{mime}");
        }
    }

    #[test]
    fn rejects_invalid_base64_but_matches_node_trailing_bits() {
        for data in ["", "YQ", "aGVs\nbG8=", "!!!!", "====", "AA=A", "AA-_", "A==="] {
            assert!(validate_document_base64(data, "text/plain").is_err(), "{data:?}");
        }
        assert_eq!(
            validate_document_base64("AB==", "text/plain").expect("Node compatible"),
            "AA=="
        );
        for mime in ["text/plain", "text/markdown", "text/html", "text/csv"] {
            assert_eq!(validate_document_base64("aGVsbG8=", mime).expect("text bytes"), "aGVsbG8=");
        }
    }

    #[test]
    fn both_normalization_and_direct_conversion_reject_mislabeled_documents() {
        let block = serde_json::json!({
            "type":"document", "name":"report.pdf",
            "source":{"type":"base64", "media_type":"application/pdf", "data":"aGVsbG8="}
        });
        let error = normalize_document_block_payload(block.as_object().expect("object"), 0, 0)
            .expect_err("invalid document");
        assert!(error.to_string().contains("does not match"));
        let source = serde_json::from_value(block["source"].clone()).expect("source");
        assert!(kiro_document_from_block(Some("report.pdf".into()), source).is_err());
    }
}
