//! Image decoding, format detection, and structural validation for Anthropic
//! image blocks before they are forwarded to the Kiro upstream.

use std::borrow::Cow;

use base64::Engine as _;

/// Decode, identify, and structurally validate an Anthropic image block.
///
/// Returns the detected format plus a canonical standard-base64 re-encoding of
/// the decoded bytes (normalizing any whitespace or URL-safe input), or
/// `Ok(None)` when the payload is not a recognized image and declares no
/// supported `media_type`. An `Err` means the payload claims to be — or looks
/// like — a supported image but failed to decode or is structurally truncated.
pub fn get_image_from_source(
    source: &crate::anthropic::types::ImageSource,
) -> Result<Option<ValidatedImageSource>, ImageDataError> {
    Ok(decode_image_source(&source.media_type, &source.data)?.map(|decoded| ValidatedImageSource {
        format: decoded.format.to_string(),
        data: base64::engine::general_purpose::STANDARD.encode(&decoded.bytes),
    }))
}

pub(crate) struct DecodedImageSource {
    pub format: &'static str,
    pub bytes: Vec<u8>,
}

/// Validate borrowed fields and retain the decoded buffer for image processing.
pub(crate) fn decode_image_source(
    media_type: &str,
    data: &str,
) -> Result<Option<DecodedImageSource>, ImageDataError> {
    let bytes = decode_base64_image_data(data)?;
    let declared_format = get_image_format(media_type);
    if let Some(format) = detect_image_format_from_bytes(&bytes)
        .or_else(|| truncated_declared_format(declared_format, &bytes))
    {
        validate_image_bytes(format, &bytes)?;
        return Ok(Some(DecodedImageSource {
            format,
            bytes,
        }));
    }
    if declared_format.is_some() {
        return Err(ImageDataError::new("base64 data does not contain supported image bytes"));
    }
    Ok(None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedImageSource {
    pub format: String,
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageDataError {
    message: String,
}

impl ImageDataError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ImageDataError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ImageDataError {}

fn decode_base64_image_data(data: &str) -> Result<Vec<u8>, ImageDataError> {
    // Standard padded input is borrowed directly. Only transport noise needs
    // an intermediate buffer; both paths share the existing decoder validation.
    let mut compact = if data.bytes().any(|byte| byte.is_ascii_whitespace()) {
        Cow::Owned(
            data.bytes()
                .filter(|byte| !byte.is_ascii_whitespace())
                .collect::<Vec<_>>(),
        )
    } else {
        Cow::Borrowed(data.as_bytes())
    };
    if compact.is_empty() {
        return Err(ImageDataError::new("image data is empty"));
    }
    if compact.len() % 4 == 1 {
        return Err(ImageDataError::new("base64 data has invalid length"));
    }
    if !compact.len().is_multiple_of(4) {
        let padded_len = compact.len().div_ceil(4) * 4;
        compact.to_mut().resize(padded_len, b'=');
    }
    base64::engine::general_purpose::STANDARD
        .decode(compact.as_ref())
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(compact.as_ref()))
        .map_err(|_| ImageDataError::new("base64 data is invalid"))
}

fn detect_image_format_from_bytes(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        return Some("jpeg");
    }
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("png");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("gif");
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        return Some("webp");
    }
    None
}

fn get_image_format(media_type: &str) -> Option<&'static str> {
    match media_type {
        "image/jpeg" => Some("jpeg"),
        "image/png" => Some("png"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        _ => None,
    }
}

/// Recover the format for a WEBP too short for magic-byte detection.
///
/// `detect_image_format_from_bytes` requires the `WEBP` fourcc at offset 8,
/// which a truncated header lacks. Treating a `RIFF`-prefixed payload declared
/// as `image/webp` as webp lets `validate_webp` surface a precise "truncated"
/// error instead of the generic "not a supported image".
fn truncated_declared_format(
    declared_format: Option<&'static str>,
    bytes: &[u8],
) -> Option<&'static str> {
    (declared_format == Some("webp") && bytes.starts_with(b"RIFF")).then_some("webp")
}

fn validate_image_bytes(format: &str, bytes: &[u8]) -> Result<(), ImageDataError> {
    match format {
        "jpeg" => validate_jpeg(bytes),
        "png" => validate_png(bytes),
        "gif" => validate_gif(bytes),
        "webp" => validate_webp(bytes),
        _ => Ok(()),
    }
}

/// Parse the JPEG marker stream through a real end-of-image marker.
///
/// Bytes after EOI are outside the JPEG codestream and are tolerated by image
/// decoders. Length-delimited segments and entropy-coded scan data must be
/// walked separately so marker-looking bytes inside metadata are not mistaken
/// for EOI.
fn validate_jpeg(bytes: &[u8]) -> Result<(), ImageDataError> {
    if !bytes.starts_with(&[0xff, 0xd8]) {
        return Err(ImageDataError::new("jpeg data is missing start-of-image marker"));
    }

    let mut offset = 2usize;
    let mut pending_marker = None;
    loop {
        let (marker, resume_scan) = match pending_marker.take() {
            Some(marker) => marker,
            None => (read_jpeg_marker(bytes, &mut offset)?, false),
        };
        match marker {
            0xd9 => return Ok(()),
            0xd8 => {
                return Err(ImageDataError::new("jpeg data contains an unexpected SOI marker"));
            },
            0x01 | 0xd0..=0xd7 => {},
            _ => {
                let segment_end = jpeg_segment_end(bytes, offset)?;
                offset = segment_end;
                if marker == 0xda || resume_scan {
                    pending_marker = Some(jpeg_marker_after_scan(bytes, &mut offset)?);
                }
            },
        }
    }
}

fn read_jpeg_marker(bytes: &[u8], offset: &mut usize) -> Result<u8, ImageDataError> {
    if *offset >= bytes.len() {
        return Err(ImageDataError::new("jpeg data is missing end-of-image marker"));
    }
    if bytes[*offset] != 0xff {
        return Err(ImageDataError::new("jpeg data contains bytes outside a marker segment"));
    }
    while bytes.get(*offset) == Some(&0xff) {
        *offset += 1;
    }
    let Some(&marker) = bytes.get(*offset) else {
        return Err(ImageDataError::new("jpeg data is missing end-of-image marker"));
    };
    *offset += 1;
    if marker == 0x00 {
        return Err(ImageDataError::new("jpeg data contains an invalid marker"));
    }
    Ok(marker)
}

fn jpeg_segment_end(bytes: &[u8], offset: usize) -> Result<usize, ImageDataError> {
    let Some(length_bytes) = bytes.get(offset..offset.saturating_add(2)) else {
        return Err(ImageDataError::new("jpeg marker segment is truncated"));
    };
    let length = u16::from_be_bytes(
        length_bytes
            .try_into()
            .expect("JPEG segment length slice is exactly two bytes"),
    ) as usize;
    if length < 2 {
        return Err(ImageDataError::new("jpeg marker segment has invalid length"));
    }
    let Some(end) = offset.checked_add(length) else {
        return Err(ImageDataError::new("jpeg marker segment length overflows"));
    };
    if end > bytes.len() {
        return Err(ImageDataError::new("jpeg marker segment is truncated"));
    }
    Ok(end)
}

fn jpeg_marker_after_scan(bytes: &[u8], offset: &mut usize) -> Result<(u8, bool), ImageDataError> {
    while *offset < bytes.len() {
        if bytes[*offset] != 0xff {
            *offset += 1;
            continue;
        }
        while bytes.get(*offset) == Some(&0xff) {
            *offset += 1;
        }
        let Some(&marker) = bytes.get(*offset) else {
            return Err(ImageDataError::new("jpeg data is missing end-of-image marker"));
        };
        *offset += 1;
        match marker {
            0x00 | 0x01 | 0xd0..=0xd7 => continue,
            // DNL may occur inside entropy-coded data; resume the same scan
            // after its length-delimited segment.
            0xdc => return Ok((marker, true)),
            _ => return Ok((marker, false)),
        }
    }
    Err(ImageDataError::new("jpeg data is missing end-of-image marker"))
}

/// Walk the PNG chunk sequence to confirm a complete `IHDR..IEND` structure and
/// reject truncated chunk streams. Trailing bytes after `IEND` are tolerated,
/// matching how image decoders and the upstream treat them.
fn validate_png(bytes: &[u8]) -> Result<(), ImageDataError> {
    const CRC: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
    let mut offset = 8usize;
    let mut saw_ihdr = false;
    let mut saw_iend = false;
    while offset + 8 <= bytes.len() {
        let length = u32::from_be_bytes(
            bytes[offset..offset + 4]
                .try_into()
                .expect("slice length is checked"),
        ) as usize;
        let chunk_type = &bytes[offset + 4..offset + 8];
        if !saw_ihdr && chunk_type != b"IHDR" {
            return Err(ImageDataError::new("png first chunk is not IHDR"));
        }
        if chunk_type == b"IHDR" {
            if length != 13 {
                return Err(ImageDataError::new("png IHDR chunk has invalid length"));
            }
            saw_ihdr = true;
        }
        let Some(chunk_end) = offset
            .checked_add(12)
            .and_then(|value| value.checked_add(length))
        else {
            return Err(ImageDataError::new("png chunk length overflows"));
        };
        if chunk_end > bytes.len() {
            return Err(ImageDataError::new(format!(
                "truncated png chunk `{}`",
                String::from_utf8_lossy(chunk_type)
            )));
        }
        // The PNG checksum covers the chunk type and payload, not its length.
        let checksum_start = chunk_end - 4;
        let actual = CRC.checksum(&bytes[offset + 4..checksum_start]);
        if bytes[checksum_start..chunk_end] != actual.to_be_bytes() {
            let name = if chunk_type.iter().all(u8::is_ascii_alphabetic) {
                std::str::from_utf8(chunk_type).unwrap_or("unknown")
            } else {
                "unknown"
            };
            return Err(ImageDataError::new(format!(
                "PNG {name} chunk CRC mismatch at byte {offset}. Re-export the image and resend it."
            )));
        }
        offset = chunk_end;
        if chunk_type == b"IEND" {
            if length != 0 {
                return Err(ImageDataError::new("png IEND chunk has invalid length"));
            }
            saw_iend = true;
            break;
        }
    }
    if !saw_ihdr {
        return Err(ImageDataError::new("png data is missing IHDR chunk"));
    }
    if !saw_iend {
        return Err(ImageDataError::new("png data is missing IEND chunk"));
    }
    Ok(())
}

/// Parse GIF blocks through the `0x3B` data-stream trailer.
///
/// The trailer terminates the GIF data stream, so bytes after it are tolerated.
/// Sub-blocks are parsed by length to avoid treating a `0x3B` payload byte as a
/// trailer.
fn validate_gif(bytes: &[u8]) -> Result<(), ImageDataError> {
    if bytes.len() < 13 {
        return Err(ImageDataError::new("gif data is truncated"));
    }
    if !bytes.starts_with(b"GIF87a") && !bytes.starts_with(b"GIF89a") {
        return Err(ImageDataError::new("gif data has an invalid header"));
    }

    let mut offset = 13usize;
    skip_gif_color_table(bytes, &mut offset, bytes[10])?;
    loop {
        let Some(&block_type) = bytes.get(offset) else {
            return Err(ImageDataError::new("gif data is missing trailer"));
        };
        offset += 1;
        match block_type {
            0x3b => return Ok(()),
            0x21 => {
                if bytes.get(offset).is_none() {
                    return Err(ImageDataError::new("gif extension is truncated"));
                }
                offset += 1;
                skip_gif_sub_blocks(bytes, &mut offset)?;
            },
            0x2c => {
                let Some(descriptor_end) = offset.checked_add(9) else {
                    return Err(ImageDataError::new("gif image descriptor length overflows"));
                };
                if descriptor_end > bytes.len() {
                    return Err(ImageDataError::new("gif image descriptor is truncated"));
                }
                let packed = bytes[offset + 8];
                offset = descriptor_end;
                skip_gif_color_table(bytes, &mut offset, packed)?;
                if bytes.get(offset).is_none() {
                    return Err(ImageDataError::new("gif image data is truncated"));
                }
                offset += 1;
                skip_gif_sub_blocks(bytes, &mut offset)?;
            },
            _ => {
                return Err(ImageDataError::new(format!(
                    "gif data contains unknown block type 0x{block_type:02x}"
                )));
            },
        }
    }
}

fn skip_gif_color_table(
    bytes: &[u8],
    offset: &mut usize,
    packed: u8,
) -> Result<(), ImageDataError> {
    if packed & 0x80 == 0 {
        return Ok(());
    }
    let entries = 1usize << ((packed & 0x07) + 1);
    let length = entries * 3;
    let Some(end) = offset.checked_add(length) else {
        return Err(ImageDataError::new("gif color table length overflows"));
    };
    if end > bytes.len() {
        return Err(ImageDataError::new("gif color table is truncated"));
    }
    *offset = end;
    Ok(())
}

fn skip_gif_sub_blocks(bytes: &[u8], offset: &mut usize) -> Result<(), ImageDataError> {
    loop {
        let Some(&length) = bytes.get(*offset) else {
            return Err(ImageDataError::new("gif sub-block stream is truncated"));
        };
        *offset += 1;
        if length == 0 {
            return Ok(());
        }
        let Some(end) = offset.checked_add(length as usize) else {
            return Err(ImageDataError::new("gif sub-block length overflows"));
        };
        if end > bytes.len() {
            return Err(ImageDataError::new("gif sub-block is truncated"));
        }
        *offset = end;
    }
}

/// Reject a WEBP whose declared RIFF size exceeds the bytes actually present.
fn validate_webp(bytes: &[u8]) -> Result<(), ImageDataError> {
    if bytes.len() < 12 {
        return Err(ImageDataError::new("webp data is truncated"));
    }
    let riff_size =
        u32::from_le_bytes(bytes[4..8].try_into().expect("slice length is checked")) as usize;
    let Some(expected_len) = riff_size.checked_add(8) else {
        return Err(ImageDataError::new("webp RIFF size overflows"));
    };
    if bytes.len() < expected_len {
        return Err(ImageDataError::new("webp data is truncated"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::anthropic::types::ImageSource;

    const SAMPLE_JPEG_BASE64: &str = "/9j/4AAQSkZJRgABAQAAAAAAAAD/2wBDAAMCAgICAgMCAgIDAwMDBAYEBAQEBAgG\
                                      BgUGCQgKCgkICQkKDA8MCgsOCwkJDRENDg8QEBEQCgwSExIQEw8QEBD/2wBDAQM\
                                      DAwQDBAgEBAgQCwkLEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE\
                                      BAQEBAQEBAQEBAQEBAQEBD/wAARCAABAAEDAREAAhEBAxEB/8QAFAABAAAAAAAA\
                                      AAAAAAAAAAAACP/EABQQAQAAAAAAAAAAAAAAAAAAAAD/xAAVAQEBAAAAAAAAAAAA\
                                      AAAAAAAHCf/EABQRAQAAAAAAAAAAAAAAAAAAAAD/2gAMAwEAAhEDEQA/ADoDFU3/\
                                      2Q==";
    const SAMPLE_PROGRESSIVE_JPEG_BASE64: &str = "/9j/4AAQSkZJRgABAQAAAAAAAAD/2wBDAAMCAgICAgMCAgIDAwMDBAYEBAQEBAgG\
                                                  BgUGCQgKCgkICQkKDA8MCgsOCwkJDRENDg8QEBEQCgwSExIQEw8QEBD/2wBDAQM\
                                                  DAwQDBAgEBAgQCwkLEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE\
                                                  BAQEBAQEBAQEBAQEBAQEBD/wgARCAACAAIDAREAAhEBAxEB/8QAFAABAAAAAAAA\
                                                  AAAAAAAAAAAAB//EABUBAQEAAAAAAAAAAAAAAAAAAAMI/9oADAMBAAIQAxAAAAED\
                                                  o0//xAAWEAADAAAAAAAAAAAAAAAAAAAAAxT/2gAIAQEAAQUCoef/xAAbEQAABwEA\
                                                  AAAAAAAAAAAAAAAAAgMFFlSS0f/aAAgBAwEBPwGRPFtTZuj/xAAbEQAABwEAAAAA\
                                                  AAAAAAAAAAAAAgMFFlST0f/aAAgBAgEBPwGMMdNLMnB//8QAFxAAAwEAAAAAAAAA\
                                                  AAAAAAAAAAMzkv/aAAgBAQAGPwK7NH//xAAVEAEBAAAAAAAAAAAAAAAAAAAA8f/a\
                                                  AAgBAQABPyGof//aAAwDAQACAAMAAAAQP//EABQRAQAAAAAAAAAAAAAAAAAAAAD/\
                                                  2gAIAQMBAT8QD//EABQRAQAAAAAAAAAAAAAAAAAAAAD/2gAIAQIBAT8QWf/EABYQ\
                                                  AAMAAAAAAAAAAAAAAAAAAADB8P/aAAgBAQABPxCzZ//Z";
    const SAMPLE_GIF_BASE64: &str = "R0lGODlhAQABAPAAAP8AAAAAACH5BAAAAAAAIf8LSW1hZ2VNYWdpY2sO\
                                     Z2FtbWE9MC40NTQ1NDUALAAAAAABAAEAAAICRAEAOw==";
    const SAMPLE_PNG_BASE64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/\
                                     x8AAwMCAO+ip1sAAAAASUVORK5CYII=";
    const SAMPLE_PNG_BYTES: &[u8] = &[
        137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 4,
        0, 0, 0, 181, 28, 12, 2, 0, 0, 0, 11, 73, 68, 65, 84, 120, 218, 99, 252, 255, 31, 0, 3, 3,
        2, 0, 239, 162, 167, 91, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
    ];

    fn source(media_type: &str, data: impl Into<String>) -> ImageSource {
        ImageSource {
            source_type: "base64".to_string(),
            media_type: media_type.to_string(),
            data: data.into(),
        }
    }

    fn encode(bytes: &[u8]) -> String {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    fn decode(data: &str) -> Vec<u8> {
        base64::engine::general_purpose::STANDARD
            .decode(data)
            .expect("valid fixture base64")
    }

    fn format_from_source(source: &ImageSource) -> Result<Option<String>, ImageDataError> {
        Ok(get_image_from_source(source)?.map(|image| image.format))
    }

    #[test]
    fn accepts_png_with_trailing_bytes_after_iend() {
        let mut bytes = SAMPLE_PNG_BYTES.to_vec();
        bytes.extend_from_slice(b"trailing");

        let format = format_from_source(&source("image/png", encode(&bytes)))
            .expect("trailing bytes should be accepted")
            .expect("format");

        assert_eq!(format, "png");
    }

    #[test]
    fn rejects_supported_media_type_without_supported_magic_bytes() {
        let err = format_from_source(&source("image/png", encode(b"not an image")))
            .expect_err("declared image without magic bytes should be rejected");

        assert!(err.to_string().contains("supported image bytes"));
    }

    #[test]
    fn accepts_jpeg_with_trailing_bytes_after_eoi() {
        let mut bytes = decode(SAMPLE_JPEG_BASE64);
        bytes.extend_from_slice(b"trailing");

        let format = format_from_source(&source("image/jpeg", encode(&bytes)))
            .expect("JPEG trailing bytes should be accepted")
            .expect("format");

        assert_eq!(format, "jpeg");
    }

    #[test]
    fn accepts_progressive_jpeg_with_multiple_scans() {
        let bytes = decode(SAMPLE_PROGRESSIVE_JPEG_BASE64);

        let format = format_from_source(&source("image/jpeg", encode(&bytes)))
            .expect("progressive JPEG should be accepted")
            .expect("format");

        assert_eq!(format, "jpeg");
    }

    #[test]
    fn rejects_jpeg_missing_eoi() {
        let mut bytes = decode(SAMPLE_JPEG_BASE64);
        assert!(bytes.ends_with(&[0xff, 0xd9]));
        bytes.truncate(bytes.len() - 2);
        let err = format_from_source(&source("image/jpeg", encode(&bytes)))
            .expect_err("JPEG without EOI should be rejected");

        assert!(err.to_string().contains("end-of-image"));
    }

    #[test]
    fn does_not_treat_jpeg_eoi_inside_segment_as_terminal() {
        let bytes = [0xff, 0xd8, 0xff, 0xe0, 0x00, 0x04, 0xff, 0xd9];
        let err = format_from_source(&source("image/jpeg", encode(&bytes)))
            .expect_err("EOI bytes inside an APP segment are not a marker");

        assert!(err.to_string().contains("end-of-image"));
    }

    #[test]
    fn accepts_gif_with_trailing_bytes_after_trailer() {
        let mut bytes = decode(SAMPLE_GIF_BASE64);
        bytes.extend_from_slice(b"trailing");

        let format = format_from_source(&source("image/gif", encode(&bytes)))
            .expect("GIF trailing bytes should be accepted")
            .expect("format");

        assert_eq!(format, "gif");
    }

    #[test]
    fn rejects_gif_missing_trailer() {
        let mut bytes = decode(SAMPLE_GIF_BASE64);
        assert_eq!(bytes.pop(), Some(0x3b));
        let err = format_from_source(&source("image/gif", encode(&bytes)))
            .expect_err("GIF without trailer should be rejected");

        assert!(err.to_string().contains("trailer"));
    }

    #[test]
    fn does_not_treat_gif_trailer_inside_sub_block_as_terminal() {
        let bytes = b"GIF89a\x01\x00\x01\x00\x00\x00\x00\x21\xfe\x01\x3b\x00";
        let err = format_from_source(&source("image/gif", encode(bytes)))
            .expect_err("trailer byte inside a comment sub-block is payload");

        assert!(err.to_string().contains("trailer"));
    }

    #[test]
    fn rejects_truncated_webp() {
        let err = format_from_source(&source("image/webp", encode(b"RIFF")))
            .expect_err("short webp should be rejected");

        assert!(err.to_string().contains("webp data is truncated"));
    }

    #[test]
    fn rejects_webp_with_oversized_riff_length() {
        let bytes = b"RIFF\x08\x00\x00\x00WEBP";
        let err = format_from_source(&source("image/webp", encode(bytes)))
            .expect_err("webp with oversized riff length should be rejected");

        assert!(err.to_string().contains("webp data is truncated"));
    }

    #[test]
    fn accepts_url_safe_base64_image_data() {
        let data = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(SAMPLE_PNG_BYTES);

        let image = get_image_from_source(&source("image/png", data))
            .expect("url-safe image data should be accepted")
            .expect("image");

        assert_eq!(image.format, "png");
        assert_eq!(image.data, SAMPLE_PNG_BASE64);
    }

    #[test]
    fn borrowed_decode_preserves_transport_normalization() {
        let standard = encode(SAMPLE_PNG_BYTES);
        let url_safe = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(SAMPLE_PNG_BYTES);
        for data in [
            standard.clone(),
            standard.trim_end_matches('=').to_string(),
            format!(" \t{}\r\n{} ", &standard[..12], &standard[12..]),
            url_safe,
        ] {
            let decoded = decode_image_source("image/jpeg", &data)
                .expect("transport variant")
                .expect("detected PNG despite incorrect declared type");
            assert_eq!(decoded.format, "png");
            assert_eq!(decoded.bytes, SAMPLE_PNG_BYTES);
            assert_eq!(
                get_image_from_source(&source("image/jpeg", data))
                    .expect("canonical wrapper")
                    .expect("image")
                    .data,
                standard
            );
        }
    }

    #[test]
    fn accepts_valid_png_fixture() {
        let format = format_from_source(&source("image/png", SAMPLE_PNG_BASE64))
            .expect("png fixture should be accepted")
            .expect("format");

        assert_eq!(format, "png");
    }
}
