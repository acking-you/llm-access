//! Deterministic image sizing shared by native Kiro and its Anthropic surface.
//!
//! Use the many-image limit from the first turn, so growing a conversation does
//! not change the bytes of its existing images and invalidate the cached
//! prefix.

use std::{
    io::Cursor,
    num::NonZeroUsize,
    sync::{Arc, LazyLock},
};

use base64::Engine as _;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader};
use lru::LruCache;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    converter::{image::decode_image_source, ConversionError},
    types::MessagesRequest,
};

pub const MAX_IMAGE_DIMENSION: u32 = 2000;
const CACHE_BYTES: usize = 32 * 1024 * 1024;
const CACHE_ENTRIES: usize = 128;
const REPORT_IMAGES: usize = 128;
const DECODE_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct ImagePreprocessingReport {
    pub version: u8,
    pub max_dimension: u32,
    pub image_count: usize,
    pub inspected_count: usize,
    pub resized_count: usize,
    pub cache_hits: usize,
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub input_max_dimension: u32,
    pub output_max_dimension: u32,
    pub resized_images: Vec<ImageResize>,
    pub details_truncated: bool,
}

impl Default for ImagePreprocessingReport {
    fn default() -> Self {
        Self {
            version: 1,
            max_dimension: MAX_IMAGE_DIMENSION,
            image_count: 0,
            inspected_count: 0,
            resized_count: 0,
            cache_hits: 0,
            input_bytes: 0,
            output_bytes: 0,
            input_max_dimension: 0,
            output_max_dimension: 0,
            resized_images: Vec::new(),
            details_truncated: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ImageResize {
    pub path: String,
    pub input_width: u32,
    pub input_height: u32,
    pub output_width: u32,
    pub output_height: u32,
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub output_media_type: String,
}

struct ProcessedImage {
    width: u32,
    height: u32,
    output_width: u32,
    output_height: u32,
    output_media_type: &'static str,
    data: Option<String>,
    input_bytes: usize,
    output_bytes: usize,
}

struct ImageCache {
    entries: LruCache<[u8; 32], Arc<ProcessedImage>>,
    bytes: usize,
}

impl ImageCache {
    fn new() -> Self {
        Self {
            entries: LruCache::new(
                NonZeroUsize::new(CACHE_ENTRIES).expect("nonzero cache capacity"),
            ),
            bytes: 0,
        }
    }

    fn insert(&mut self, key: [u8; 32], image: Arc<ProcessedImage>) {
        let size = image.data.as_ref().map_or(0, String::len);
        if size > CACHE_BYTES {
            return;
        }
        if let Some(old) = self.entries.pop(&key) {
            self.bytes -= old.data.as_ref().map_or(0, String::len);
        }
        while self.bytes + size > CACHE_BYTES || self.entries.len() >= CACHE_ENTRIES {
            if let Some((_, old)) = self.entries.pop_lru() {
                self.bytes -= old.data.as_ref().map_or(0, String::len);
            } else {
                break;
            }
        }
        self.bytes += size;
        self.entries.put(key, image);
    }
}

static CACHE: LazyLock<Mutex<ImageCache>> = LazyLock::new(|| Mutex::new(ImageCache::new()));
static PROCESSING: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(1)));

/// Keep codec work off the async request executor and bound concurrent decoded
/// image memory. Requests without image or stringified tool-result candidates
/// do not wait for the image processing slot.
pub async fn normalize_request_async(
    request: &MessagesRequest,
) -> Result<super::converter::NormalizedRequest, ConversionError> {
    if !request
        .messages
        .iter()
        .any(|message| contains_image(&message.content))
    {
        return super::converter::normalize_request(request);
    }
    let permit = Arc::clone(&PROCESSING)
        .acquire_owned()
        .await
        .expect("image semaphore is never closed");
    // Build the owned normalized request once, then move it to the worker.
    // Cloning the input here would copy all image strings again in normalization.
    let mut normalized = super::converter::normalize_request_structure(request)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        normalized.image_preprocessing = normalize_images(&mut normalized.request)?;
        Ok(normalized)
    })
    .await
    .map_err(|_| invalid("request", "image preprocessing worker failed"))?
}

fn contains_image(value: &Value) -> bool {
    if let Some(items) = value.as_array() {
        return items.iter().any(contains_image);
    }
    match value.get("type").and_then(Value::as_str) {
        Some("image") => value.pointer("/source/type").and_then(Value::as_str) == Some("base64"),
        // The existing converter recognizes stringified protocol blocks. Parse
        // potentially large tool-result strings on the blocking worker too.
        Some("tool_result") => value
            .get("content")
            .is_some_and(|content| content.is_string() || contains_image(content)),
        _ => false,
    }
}

/// Only protocol content is traversed, including the converter's recognized
/// stringified tool-result blocks. Tool arguments and arbitrary JSON stay
/// intact.
pub fn normalize_images(
    request: &mut MessagesRequest,
) -> Result<ImagePreprocessingReport, ConversionError> {
    let mut report = ImagePreprocessingReport::default();
    for (index, message) in request.messages.iter_mut().enumerate() {
        visit_content(&mut message.content, &format!("messages.{index}.content"), 0, &mut report)?;
    }
    Ok(report)
}

fn visit_content(
    value: &mut Value,
    path: &str,
    depth: usize,
    report: &mut ImagePreprocessingReport,
) -> Result<(), ConversionError> {
    if depth > 32 {
        return Err(invalid(path, "image content nesting exceeds 32 levels"));
    }
    if let Some(items) = value.as_array_mut() {
        for (index, item) in items.iter_mut().enumerate() {
            visit_content(item, &format!("{path}.{index}"), depth + 1, report)?;
        }
    } else {
        match value.get("type").and_then(Value::as_str) {
            Some("image") => {
                report.image_count += 1;
                if let Some(source) = value.get_mut("source") {
                    normalize_source(source, path, report)?;
                }
            },
            Some("tool_result") => {
                if let Some(content) = value.get_mut("content") {
                    if let Some(mut parsed) =
                        super::converter::parse_stringified_tool_result_content(Some(content))
                    {
                        let previous = report.resized_count;
                        visit_content(&mut parsed, &format!("{path}.content"), depth + 1, report)?;
                        if report.resized_count > previous {
                            *content = Value::String(parsed.to_string());
                        }
                    } else {
                        visit_content(content, &format!("{path}.content"), depth + 1, report)?;
                    }
                }
            },
            _ => {},
        }
    }
    Ok(())
}

fn invalid(path: &str, error: impl std::fmt::Display) -> ConversionError {
    ConversionError::InvalidRequest(format!("{path}.image: {error}"))
}

fn normalize_source(
    source: &mut Value,
    path: &str,
    report: &mut ImagePreprocessingReport,
) -> Result<(), ConversionError> {
    // URL fetching retains the existing route policy and SSRF checks. Native
    // dispatch resolves URLs before its final normalization pass.
    if source.get("type").and_then(Value::as_str) != Some("base64") {
        return Ok(());
    }
    let (Some(media_type), Some(data)) = (
        source.get("media_type").and_then(Value::as_str),
        source.get("data").and_then(Value::as_str),
    ) else {
        return Ok(());
    };
    // Preserve existing invalid-current / invalid-history validation behavior.
    let Ok(Some(decoded)) = decode_image_source(media_type, data) else {
        return Ok(());
    };
    let bytes = decoded.bytes;
    let key: [u8; 32] = Sha256::digest(&bytes).into();
    let cached = CACHE.lock().entries.get(&key).cloned();
    let processed = if let Some(cached) = cached {
        report.cache_hits += 1;
        cached
    } else {
        let processed = Arc::new(process_image(&bytes).map_err(|err| invalid(path, err))?);
        CACHE.lock().insert(key, Arc::clone(&processed));
        processed
    };
    report.inspected_count += 1;
    report.input_bytes += processed.input_bytes;
    report.output_bytes += processed.output_bytes;
    report.input_max_dimension = report
        .input_max_dimension
        .max(processed.width.max(processed.height));
    report.output_max_dimension = report
        .output_max_dimension
        .max(processed.output_width.max(processed.output_height));
    if let Some(data) = &processed.data {
        source["data"] = Value::String(data.clone());
        source["media_type"] = Value::String(processed.output_media_type.into());
        report.resized_count += 1;
        if report.resized_images.len() < REPORT_IMAGES {
            report.resized_images.push(ImageResize {
                path: path.to_string(),
                input_width: processed.width,
                input_height: processed.height,
                output_width: processed.output_width,
                output_height: processed.output_height,
                input_bytes: processed.input_bytes,
                output_bytes: processed.output_bytes,
                output_media_type: processed.output_media_type.into(),
            });
        } else {
            report.details_truncated = true;
        }
    }
    Ok(())
}

fn process_image(bytes: &[u8]) -> Result<ProcessedImage, image::ImageError> {
    let mut reader = ImageReader::new(Cursor::new(bytes)).with_guessed_format()?;
    let format = reader.format().expect("validated supported image format");
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(32768);
    limits.max_image_height = Some(32768);
    limits.max_alloc = Some(DECODE_BYTES);
    reader.limits(limits);
    let mut decoder = reader.into_decoder()?;
    let (width, height) = decoder.dimensions();
    let media_type = match format {
        ImageFormat::Jpeg => "image/jpeg",
        ImageFormat::Gif => "image/gif",
        ImageFormat::WebP => "image/webp",
        _ => "image/png",
    };
    let mut result = ProcessedImage {
        width,
        height,
        output_width: width,
        output_height: height,
        output_media_type: media_type,
        data: None,
        input_bytes: bytes.len(),
        output_bytes: bytes.len(),
    };
    if width <= MAX_IMAGE_DIMENSION && height <= MAX_IMAGE_DIMENSION {
        return Ok(result);
    }
    // The output-buffer bound also applies to codecs whose allocation limits
    // are only best-effort. Process one image at a time; never decode a batch.
    if decoder.total_bytes() > DECODE_BYTES {
        return Err(image::ImageError::Limits(image::error::LimitError::from_kind(
            image::error::LimitErrorKind::InsufficientMemory,
        )));
    }
    let orientation = decoder.orientation()?;
    let mut decoded = DynamicImage::from_decoder(decoder)?;
    decoded.apply_orientation(orientation);
    // Area thumbnailing avoids the large floating-point intermediate buffers of
    // convolution resize on long screenshots. No enlargement or cropping.
    let resized = decoded.thumbnail(MAX_IMAGE_DIMENSION, MAX_IMAGE_DIMENSION);
    result.output_width = resized.width();
    result.output_height = resized.height();
    let mut encoded = Vec::new();
    if format == ImageFormat::Jpeg {
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut encoded, 90)
            .encode_image(&resized.into_rgb8())?;
    } else {
        // Preserve transparency without palette quantization. As upstream does,
        // GIF/WebP decoding uses the first frame; qualifying images stay intact.
        resized.write_to(Cursor::new(&mut encoded), ImageFormat::Png)?;
        result.output_media_type = "image/png";
    }
    result.output_bytes = encoded.len();
    result.data = Some(base64::engine::general_purpose::STANDARD.encode(encoded));
    Ok(result)
}

#[cfg(test)]
mod tests;
