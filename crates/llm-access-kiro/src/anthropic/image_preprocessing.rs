//! Bounded image processing for native Kiro model limits and the direct
//! Anthropic surface's stable 2000-pixel policy.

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

#[derive(Clone, Copy)]
struct ImagePolicy {
    side: u32,
    base64_bytes: usize,
    native: bool,
}
impl ImagePolicy {
    const ANTHROPIC: Self = Self {
        side: MAX_IMAGE_DIMENSION,
        base64_bytes: usize::MAX,
        native: false,
    };
    fn kiro(model: &str, count: usize) -> Self {
        let model = model.to_ascii_lowercase();
        if [
            "deepseek-3.2",
            "glm-5",
            "minimax-m2.5",
            "qwen3-coder-next",
            "minimax-m2.1",
            "kirin-inference-glm",
        ]
        .contains(&model.as_str())
        {
            return Self {
                side: 0,
                base64_bytes: 0,
                native: true,
            };
        }
        let mut side = 8000;
        let mut base64_bytes = 5242880;
        if model.starts_with("claude-") {
            if let Some(start) = model.find(|c: char| c.is_ascii_digit()) {
                let mut version = model[start..].split(|c: char| !c.is_ascii_digit());
                let major = version
                    .next()
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(0);
                let minor = version
                    .next()
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(0);
                side = if (major, minor) >= (4, 7) { 2576 } else { 1568 };
            }
            if count > 20 {
                side = side.min(2000);
            }
        } else if model.starts_with("gpt-") {
            base64_bytes = 11582828;
        } else if model.starts_with("kimi-") {
            base64_bytes = 6730572;
        } else if model.starts_with("grok-") {
            base64_bytes = 6730572;
            side = 1568;
        } else if count > 20 {
            side = 2000;
        }
        Self {
            side,
            base64_bytes,
            native: true,
        }
    }
}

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
    pub omitted_count: usize,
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
            omitted_count: 0,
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
    normalize_request_with_policy_async(request, None).await
}

/// Fits native Kiro images to the resolved model's current IDE limits.
pub async fn normalize_kiro_request_async(
    request: &MessagesRequest,
    model: &str,
) -> Result<super::converter::NormalizedRequest, ConversionError> {
    normalize_request_with_policy_async(request, Some(model)).await
}

async fn normalize_request_with_policy_async(
    request: &MessagesRequest,
    model: Option<&str>,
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
    let model = model.map(str::to_string);
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let count = normalized
            .request
            .messages
            .iter()
            .map(|message| count_images(&message.content))
            .sum();
        let policy = model
            .as_deref()
            .map_or(ImagePolicy::ANTHROPIC, |model| ImagePolicy::kiro(model, count));
        normalized.image_preprocessing =
            normalize_images_with_policy(&mut normalized.request, policy)?;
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
        Some("image") => value.get("image_url").is_some() || value.pointer("/source/type").and_then(Value::as_str) == Some("base64"),
        Some("image_url"|"input_image")=>true,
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
    normalize_images_with_policy(request, ImagePolicy::ANTHROPIC)
}

fn count_images(value: &Value) -> usize {
    if let Some(items) = value.as_array() {
        return items.iter().map(count_images).sum();
    }
    match value["type"].as_str() {
        Some("image" | "image_url" | "input_image") => 1,
        Some("tool_result") => {
            let content = &value["content"];
            super::converter::parse_stringified_tool_result_content(Some(content))
                .map_or_else(|| count_images(content), |parsed| count_images(&parsed))
        },
        _ => 0,
    }
}

fn normalize_images_with_policy(
    request: &mut MessagesRequest,
    policy: ImagePolicy,
) -> Result<ImagePreprocessingReport, ConversionError> {
    let mut report = ImagePreprocessingReport {
        max_dimension: policy.side,
        ..Default::default()
    };
    for (index, message) in request.messages.iter_mut().enumerate() {
        visit_content(
            &mut message.content,
            &format!("messages.{index}.content"),
            0,
            &mut report,
            policy,
        )?;
    }
    Ok(report)
}

fn image_url_block(value: &Value) -> bool {
    matches!(value["type"].as_str(), Some("image_url" | "input_image"))
        || (value["type"] == "image" && value.get("image_url").is_some())
}

// Convert inline data only, never dereference an address from a tool result.
// The existing fetcher handles permitted top-level network sources separately.
fn lower_inline_image(value: &mut Value, path: &str) -> Result<(), ConversionError> {
    let field = &value["image_url"];
    let url = field
        .as_str()
        .or_else(|| field["url"].as_str())
        .ok_or_else(|| invalid(path, "missing image URL"))?;
    if value.get("source").is_some() {
        return Err(invalid(path, "conflicting image sources"));
    }
    *value = llm_access_support::inline_image::messages_image(url)
        .map_err(|error| invalid(path, error))?;
    Ok(())
}

fn visit_content(
    value: &mut Value,
    path: &str,
    depth: usize,
    report: &mut ImagePreprocessingReport,
    policy: ImagePolicy,
) -> Result<(), ConversionError> {
    if depth > 32 {
        return Err(invalid(path, "image content nesting exceeds 32 levels"));
    }
    if let Some(items) = value.as_array_mut() {
        for (index, item) in items.iter_mut().enumerate() {
            visit_content(item, &format!("{path}.{index}"), depth + 1, report, policy)?;
        }
    } else {
        if image_url_block(value) {
            lower_inline_image(value, path)?;
        }
        match value.get("type").and_then(Value::as_str) {
            Some("image") => {
                report.image_count += 1;
                if policy.side == 0 {
                    *value = serde_json::json!({"type":"text","text":"[image omitted: the selected model does not read images]"});
                    report.omitted_count += 1;
                } else if let Some(source) = value.get_mut("source") {
                    normalize_source(source, path, report, policy)?;
                }
            },
            Some("tool_result") => {
                if let Some(content) = value.get_mut("content") {
                    if let Some(mut parsed) =
                        super::converter::parse_stringified_tool_result_content(Some(content))
                    {
                        let previous = report.resized_count + report.omitted_count;
                        let inline = image_url_block(&parsed)
                            || parsed
                                .as_array()
                                .is_some_and(|parts| parts.iter().any(image_url_block));
                        visit_content(
                            &mut parsed,
                            &format!("{path}.content"),
                            depth + 1,
                            report,
                            policy,
                        )?;
                        if inline || report.resized_count + report.omitted_count > previous {
                            *content = Value::String(parsed.to_string());
                        }
                    } else {
                        visit_content(
                            content,
                            &format!("{path}.content"),
                            depth + 1,
                            report,
                            policy,
                        )?;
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
    policy: ImagePolicy,
) -> Result<(), ConversionError> {
    // URL fetching retains the existing route policy and SSRF checks. Native
    // dispatch resolves URLs before its final normalization pass.
    if source.get("type").and_then(Value::as_str) != Some("base64") {
        return Ok(());
    }
    let media_type = source
        .get("media_type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let data = source
        .get("data")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let decoded = match decode_image_source(media_type, data) {
        Ok(Some(decoded)) => decoded,
        // Standalone conversion retains its existing history/tool-result drop
        // policy.
        _ if !policy.native => return Ok(()),
        Ok(None) => {
            return Err(invalid(
                path,
                "unrecognized image format (expected PNG, JPEG, GIF or WebP)",
            ))
        },
        Err(err) => return Err(invalid(path, format_args!("invalid image data: {err}"))),
    };
    let bytes = decoded.bytes;
    let mut hasher = Sha256::new();
    hasher.update(policy.side.to_be_bytes());
    hasher.update(policy.base64_bytes.to_be_bytes());
    hasher.update(&bytes);
    let key: [u8; 32] = hasher.finalize().into();
    let cached = CACHE.lock().entries.get(&key).cloned();
    let processed = if let Some(cached) = cached {
        report.cache_hits += 1;
        cached
    } else {
        let processed = Arc::new(process_image_with_policy(&bytes, policy).map_err(|err| {
            invalid(path, format_args!("invalid {} image data: {err}", decoded.format))
        })?);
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

// The image crate's PNG reader skips the zlib Adler-32 check by default.
// Decode one row at a time so validation does not allocate a second bitmap.
fn validate_png_pixels(bytes: &[u8]) -> Result<(), png::DecodingError> {
    let mut decoder = png::Decoder::new_with_limits(Cursor::new(bytes), png::Limits {
        bytes: DECODE_BYTES as usize,
    });
    decoder.ignore_checksums(false);
    let mut reader = decoder.read_info()?;
    while reader.next_row()?.is_some() {}
    reader.finish()
}

#[cfg(test)]
fn process_image(bytes: &[u8]) -> Result<ProcessedImage, image::ImageError> {
    process_image_with_policy(bytes, ImagePolicy::ANTHROPIC)
}

fn process_image_with_policy(
    bytes: &[u8],
    policy: ImagePolicy,
) -> Result<ProcessedImage, image::ImageError> {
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
    let orientation = decoder.orientation()?;
    // Enforce the same bound for validation and resizing, even for pass-through
    // images.
    if decoder.total_bytes() > DECODE_BYTES {
        return Err(image::ImageError::Limits(image::error::LimitError::from_kind(
            image::error::LimitErrorKind::InsufficientMemory,
        )));
    }
    if format == ImageFormat::Png {
        validate_png_pixels(bytes).map_err(|err| {
            image::ImageError::Decoding(image::error::DecodingError::new(
                ImageFormat::Png.into(),
                format!("PNG pixel data (IDAT/zlib): {err}"),
            ))
        })?;
    }
    if width <= policy.side
        && height <= policy.side
        && bytes.len().div_ceil(3) * 4 <= policy.base64_bytes
        && (!policy.native
            || (orientation == image::metadata::Orientation::NoTransforms
                && format != ImageFormat::Gif))
    {
        if format != ImageFormat::Png {
            DynamicImage::from_decoder(decoder)?;
        }
        return Ok(result);
    }
    let mut decoded = DynamicImage::from_decoder(decoder)?;
    decoded.apply_orientation(orientation);
    // Area thumbnailing avoids the large floating-point intermediate buffers of
    // convolution resize on long screenshots. No enlargement or cropping.
    let mut resized = if decoded.width() > policy.side || decoded.height() > policy.side {
        decoded.thumbnail(policy.side, policy.side)
    } else {
        decoded
    };
    result.output_width = resized.width();
    result.output_height = resized.height();
    let mut encoded = Vec::new();
    if format == ImageFormat::Jpeg {
        image::codecs::jpeg::JpegEncoder::new_with_quality(
            &mut encoded,
            if policy.native { 85 } else { 90 },
        )
        .encode_image(&resized.to_rgb8())?;
    } else {
        // Preserve transparency without palette quantization. As upstream does,
        // GIF/WebP decoding uses the first frame; qualifying images stay intact.
        resized.write_to(Cursor::new(&mut encoded), ImageFormat::Png)?;
        result.output_media_type = "image/png";
    }
    while encoded.len().div_ceil(3) * 4 > policy.base64_bytes {
        // Same bounded quality ladder and 0.8 size reduction as stable KAS.
        let mut rgb = resized.to_rgb8();
        if resized.color().has_alpha() {
            for (pixel, rgba) in rgb.pixels_mut().zip(resized.to_rgba8().pixels()) {
                for channel in 0..3 {
                    pixel[channel] = ((u16::from(rgba[channel]) * u16::from(rgba[3])
                        + 255 * (255 - u16::from(rgba[3])))
                        / 255) as u8;
                }
            }
        }
        for quality in [85, 70, 55] {
            encoded.clear();
            image::codecs::jpeg::JpegEncoder::new_with_quality(&mut encoded, quality)
                .encode_image(&rgb)?;
            if encoded.len().div_ceil(3) * 4 <= policy.base64_bytes {
                break;
            }
        }
        result.output_media_type = "image/jpeg";
        if encoded.len().div_ceil(3) * 4 <= policy.base64_bytes {
            break;
        }
        let side = resized.width().max(resized.height()) * 4 / 5;
        if side < 1024 {
            return Err(image::ImageError::Limits(image::error::LimitError::from_kind(
                image::error::LimitErrorKind::InsufficientMemory,
            )));
        }
        resized = resized.thumbnail(side, side);
    }
    result.output_width = resized.width();
    result.output_height = resized.height();
    result.output_bytes = encoded.len();
    result.data = Some(base64::engine::general_purpose::STANDARD.encode(encoded));
    Ok(result)
}

#[cfg(test)]
mod tests;
