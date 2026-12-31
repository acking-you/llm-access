use serde_json::json;

use super::*;
use crate::anthropic::{converter::normalize_request, types::Message};

fn encoded_image(width: u32, height: u32, format: ImageFormat) -> Value {
    let pixels = image::RgbaImage::from_pixel(width, height, image::Rgba([20, 80, 160, 127]));
    let image = DynamicImage::ImageRgba8(pixels);
    let image =
        if format == ImageFormat::Jpeg { DynamicImage::ImageRgb8(image.to_rgb8()) } else { image };
    let mut data = Vec::new();
    image
        .write_to(Cursor::new(&mut data), format)
        .expect("fixture image");
    json!({"type":"image", "source":{"type":"base64", "media_type":format.to_mime_type(), "data":base64::engine::general_purpose::STANDARD.encode(data)}})
}

fn request(content: Value) -> MessagesRequest {
    serde_json::from_value(json!({"model":"claude-opus-4-6", "max_tokens":32, "messages":[{"role":"user", "content":content}]})).expect("fixture request")
}

fn decoded(block: &Value) -> DynamicImage {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(block["source"]["data"].as_str().expect("data"))
        .expect("base64");
    image::load_from_memory(&bytes).expect("processed image is decodable")
}

#[test]
fn inline_image_aliases_apply_only_to_matched_protocol_parts() {
    let image = encoded_image(8, 8, ImageFormat::Png);
    let url = format!(
        "data:IMAGE/PNG;charset=utf-8;base64,{}",
        image["source"]["data"].as_str().expect("image")
    );
    let alias = json!({"type":"image_url","image_url":{"url":url}});
    let inner = json!([{"type":"input_image","image_url":url}]);
    for content in [inner.clone(), json!(inner.to_string())] {
        let mut original = request(json!([alias]));
        original.messages.push(Message {
            role: "assistant".into(),
            content: json!([
                {"type":"tool_use","id":"result","name":"view","input":{"data":alias}}
            ]),
        });
        original.messages.push(Message{role:"user".into(),content:json!([
            {"type":"tool_result","tool_use_id":"orphan","content":[{"type":"image_url","image_url":"invalid"}]},
            {"type":"tool_result","tool_use_id":"result","content":content},
        ])});
        let normalized = normalize_request(&original).expect("inline media");
        assert_eq!(normalized.image_preprocessing.image_count, 2);
        assert_eq!(original.messages[0].content[0], alias);
        assert_eq!(normalized.request.messages[0].content[0], image);
        assert_eq!(normalized.request.messages[1].content[0]["input"]["data"], alias);
        let result = &normalized.request.messages[2].content[1]["content"];
        let parsed = result
            .as_str()
            .map(|s| serde_json::from_str::<Value>(s).expect("blocks"));
        assert_eq!(parsed.as_ref().unwrap_or(result)[0], image);
    }
}

#[test]
fn malformed_inline_sources_do_not_become_plain_text_or_remote_fetches() {
    for url in [
        "data:image/png;notbase64,YQ==",
        "data:text/html;base64,YQ==",
        "https://example.test/private",
        "data:image/png;base64,",
    ] {
        let mut req = request(json!([{"type":"image_url","image_url":url}]));
        assert!(normalize_images(&mut req).is_err());
    }
}

#[test]
fn preserves_small_images_byte_for_byte_and_only_resizes_above_the_boundary() {
    let small = encoded_image(2000, 10, ImageFormat::Png);
    let large = encoded_image(2001, 10, ImageFormat::Png);
    let mut req = request(json!([small, large]));
    let report = normalize_images(&mut req).expect("preprocess");
    assert_eq!(req.messages[0].content[0], small);
    assert_eq!(report.resized_count, 1);
    assert_eq!(decoded(&req.messages[0].content[1]).width(), 2000);
    assert_eq!(report.output_max_dimension, 2000);
}

#[test]
fn covers_supported_formats_preserves_aspect_and_transparency() {
    for format in [ImageFormat::Png, ImageFormat::Jpeg, ImageFormat::Gif, ImageFormat::WebP] {
        let mut req = request(json!([encoded_image(2048, 1024, format)]));
        let report = normalize_images(&mut req).expect("preprocess");
        assert_eq!(report.resized_count, 1, "{format:?}");
        let output = decoded(&req.messages[0].content[0]);
        assert_eq!((output.width(), output.height()), (2000, 1000));
        if matches!(format, ImageFormat::Png | ImageFormat::WebP) {
            assert_eq!(output.to_rgba8().get_pixel(0, 0)[3], 127);
        }
        assert_eq!(
            req.messages[0].content[0]["source"]["media_type"],
            if format == ImageFormat::Jpeg { "image/jpeg" } else { "image/png" }
        );
    }
}

#[test]
fn growing_past_twenty_images_keeps_existing_prefix_and_is_idempotent() {
    let block = encoded_image(2050, 1025, ImageFormat::Png);
    let mut first = request(json!([block]));
    let first_report = normalize_images(&mut first).expect("initial image");
    assert_eq!(first_report.resized_count, 1);
    let mut next = request(json!([block]));
    for _ in 0..20 {
        next.messages.push(Message {
            role: "assistant".into(),
            content: json!("ok"),
        });
        next.messages.push(Message {
            role: "user".into(),
            content: json!([block]),
        });
    }
    let report = normalize_images(&mut next).expect("21 images");
    assert_eq!(report.image_count, 21);
    assert_eq!(report.resized_count, 21);
    assert!(report.cache_hits >= 20);
    for message in next
        .messages
        .iter()
        .filter(|message| message.role == "user")
    {
        assert_eq!(message.content, first.messages[0].content);
    }
    let before = serde_json::to_value(&next).expect("JSON");
    let again = normalize_images(&mut next).expect("repeated normalization");
    assert_eq!(again.resized_count, 0);
    assert_eq!(serde_json::to_value(&next).expect("JSON"), before);
}

#[test]
fn shared_preflight_handles_history_and_tool_images_without_rewriting_application_data() {
    let block = encoded_image(2020, 1010, ImageFormat::Png);
    let mut req = request(json!([block]));
    req.messages.push(Message { role:"assistant".into(), content:json!([{"type":"tool_use","id":"toolu_1","name":"screenshot","input":{"data":block}}]) });
    req.messages.push(Message { role:"user".into(), content:json!([
        {"type":"tool_result","tool_use_id":"toolu_1","content":[{"type":"text","text":block.to_string()}, block]},
        {"type":"text","text":"Inspect both images"}
    ]) });
    let normalized = normalize_request(&req).expect("shared preflight");
    assert_eq!(normalized.image_preprocessing.resized_count, 2);
    assert_eq!(normalized.request.messages[1].content[0]["input"]["data"], block);
    assert_eq!(normalized.request.messages[2].content[0]["content"][0]["text"], block.to_string());
    let native = crate::anthropic::converter::convert_normalized_request_with_resolved_session(
        normalized,
        true,
        crate::anthropic::converter::resolve_conversation_id_from_metadata(None),
    )
    .expect("Kiro wire conversion");
    let wire = serde_json::to_value(native.conversation_state).expect("wire JSON");
    let current = &wire["currentMessage"]["userInputMessage"]["images"];
    assert_eq!(current.as_array().expect("current images").len(), 1);
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(current[0]["source"]["bytes"].as_str().expect("image bytes"))
        .expect("base64");
    assert_eq!(
        image::load_from_memory(&bytes)
            .expect("native image")
            .width(),
        2000
    );
    assert!(wire["history"]
        .as_array()
        .expect("history")
        .iter()
        .any(|entry| entry["userInputMessage"]["images"]
            .as_array()
            .is_some_and(|images| !images.is_empty())));
    let direct =
        crate::anthropic::preflight::preprocess_messages_request(&req).expect("direct preflight");
    assert_eq!(direct.image_preprocessing.resized_count, 2);
    assert_eq!(decoded(&direct.request.messages[0].content[0]).width(), 2000);
}

#[test]
fn oversized_dimensions_fail_locally_with_content_path() {
    let mut block = encoded_image(1, 1, ImageFormat::Png);
    let mut bytes = base64::engine::general_purpose::STANDARD
        .decode(block["source"]["data"].as_str().expect("data"))
        .expect("base64");
    bytes[16..20].copy_from_slice(&40000u32.to_be_bytes());
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC).checksum(&bytes[12..29]);
    bytes[29..33].copy_from_slice(&crc.to_be_bytes());
    block["source"]["data"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
    let err = normalize_images(&mut request(json!([block]))).expect_err("decoder resource limits");
    assert!(err.to_string().contains("messages.0.content.0.image"));
}

#[test]
fn stringified_tool_images_follow_existing_parser_without_rewriting_arbitrary_json() {
    let large = encoded_image(2020, 1010, ImageFormat::Png);
    let small = encoded_image(10, 5, ImageFormat::Png);
    let arbitrary = json!({"result":"application data","image":large}).to_string();
    let small_text = format!("  {}  ", json!([small]));
    let mut req = request(json!([
        {"type":"tool_result","tool_use_id":"a","content":json!([large]).to_string()},
        {"type":"tool_result","tool_use_id":"b","content":arbitrary},
        {"type":"tool_result","tool_use_id":"c","content":small_text}
    ]));
    let report = normalize_images(&mut req).expect("normalize recognized tool images");
    assert_eq!(report.image_count, 2);
    assert_eq!(report.resized_count, 1);
    let parsed: Value = serde_json::from_str(
        req.messages[0].content[0]["content"]
            .as_str()
            .expect("string stays string"),
    )
    .expect("JSON");
    assert_eq!(decoded(&parsed[0]).width(), 2000);
    assert_eq!(req.messages[0].content[1]["content"], arbitrary);
    assert_eq!(req.messages[0].content[2]["content"], small_text);
}

#[test]
fn resize_cache_is_bounded_by_encoded_bytes_and_entry_count() {
    let mut cache = ImageCache::new();
    let make = |size| {
        Arc::new(ProcessedImage {
            width: 1,
            height: 1,
            output_width: 1,
            output_height: 1,
            output_media_type: "image/png",
            data: Some("a".repeat(size)),
            input_bytes: size,
            output_bytes: size,
        })
    };
    cache.insert([1; 32], make(CACHE_BYTES));
    cache.insert([2; 32], make(1));
    assert_eq!(cache.bytes, 1);
    assert!(cache.entries.get(&[1; 32]).is_none());
    cache.insert([3; 32], make(CACHE_BYTES + 1));
    assert_eq!(cache.bytes, 1);
    for index in 0..=CACHE_ENTRIES {
        cache.insert(Sha256::digest(index.to_le_bytes()).into(), make(1));
    }
    assert_eq!(cache.entries.len(), CACHE_ENTRIES);
    assert!(cache.bytes <= CACHE_BYTES);
}

#[test]
fn jpeg_orientation_is_applied_before_deterministic_resize() {
    let mut block = encoded_image(2048, 1024, ImageFormat::Jpeg);
    let original = base64::engine::general_purpose::STANDARD
        .decode(block["source"]["data"].as_str().expect("data"))
        .expect("base64");
    let exif = b"Exif\0\0II\x2a\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0\x06\0\0\0\0\0\0\0";
    let mut bytes = vec![0xff, 0xd8, 0xff, 0xe1];
    bytes.extend_from_slice(&((exif.len() + 2) as u16).to_be_bytes());
    bytes.extend_from_slice(exif);
    bytes.extend_from_slice(&original[2..]);
    let first = process_image(&bytes).expect("oriented image");
    let second = process_image(&bytes).expect("independent transformation");
    assert_eq!((first.output_width, first.output_height), (1000, 2000));
    assert_eq!(first.data, second.data);
    block["source"]["data"] = json!(first.data.expect("resized data"));
    let report = normalize_images(&mut request(json!([block]))).expect("replay");
    assert_eq!(report.resized_count, 0);
}

#[tokio::test]
async fn async_preflight_matches_sync_and_preserves_original_payload() {
    let mut req = request(json!([
        {"type":"text","text":"  "},
        encoded_image(2020, 1010, ImageFormat::Png)
    ]));
    req.messages.insert(0, Message {
        role: "developer".into(),
        content: json!("Inspect the screenshot."),
    });
    let before = serde_json::to_value(&req).expect("original JSON");
    let synchronous = normalize_request(&req).expect("sync preflight");
    let asynchronous = normalize_request_async(&req)
        .await
        .expect("async preflight");
    assert_eq!(
        serde_json::to_value(&asynchronous.request).expect("async JSON"),
        serde_json::to_value(&synchronous.request).expect("sync JSON")
    );
    assert_eq!(asynchronous.image_preprocessing.resized_count, 1);
    assert_eq!(asynchronous.normalization_events.len(), synchronous.normalization_events.len());
    assert_eq!(serde_json::to_value(&req).expect("retained original"), before);
}

#[tokio::test]
async fn native_model_limits_are_distinct_and_cache_does_not_cross_policies() {
    let image = encoded_image(3000, 30, ImageFormat::Png);
    let request = request(json!([image]));
    for (model, side) in [("claude-opus-5.5", 2576), ("claude-sonnet-4.6", 1568), ("gpt-5.4", 3000)]
    {
        let normalized = normalize_kiro_request_async(&request, model)
            .await
            .expect("valid fixture");
        assert_eq!(decoded(&normalized.request.messages[0].content[0]).width(), side);
    }
    let mut many = request.clone();
    many.messages[0].content = json!(vec![image; 21]);
    let normalized = normalize_kiro_request_async(&many, "claude-opus-5.5")
        .await
        .expect("valid fixture");
    assert_eq!(decoded(&normalized.request.messages[0].content[0]).width(), 2000);
    let normalized = normalize_kiro_request_async(&request, "deepseek-3.2")
        .await
        .expect("valid fixture");
    assert_eq!(normalized.request.messages[0].content[0]["type"], "text");
    assert!(normalized.request.messages[0].content[0]["text"]
        .as_str()
        .expect("valid fixture")
        .contains("does not read images"));
}

#[test]
fn native_image_byte_cap_is_enforced_after_encoding() {
    let mut image = encoded_image(256, 256, ImageFormat::Png);
    let mut bytes = base64::engine::general_purpose::STANDARD
        .decode(image["source"]["data"].as_str().expect("valid fixture"))
        .expect("valid fixture");
    bytes.extend(vec![0; 5000]);
    image["source"]["data"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
    assert!(
        image["source"]["data"]
            .as_str()
            .expect("valid fixture")
            .len()
            > 4000
    );
    let mut request = request(json!([image]));
    let policy = ImagePolicy {
        side: 8000,
        base64_bytes: 4000,
        native: true,
    };
    normalize_images_with_policy(&mut request, policy).expect("valid fixture");
    let source = &request.messages[0].content[0]["source"];
    assert!(source["data"].as_str().expect("valid fixture").len() <= 4000);
    assert_eq!(decoded(&request.messages[0].content[0]).width(), 256);
}

#[tokio::test]
async fn native_validation_checks_png_pixels_even_with_valid_chunk_checksums() {
    let mut block = encoded_image(1, 1, ImageFormat::Png);
    let encoding = base64::engine::general_purpose::STANDARD;
    let mut bytes = encoding
        .decode(block["source"]["data"].as_str().expect("data"))
        .expect("base64");
    // Corrupt only the zlib Adler-32, then fix the enclosing IDAT checksum.
    let idat = bytes.windows(4).position(|w| w == b"IDAT").expect("IDAT");
    let size = u32::from_be_bytes(bytes[idat - 4..idat].try_into().expect("length")) as usize;
    let end = idat + 4 + size;
    bytes[end - 1] ^= 1;
    let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC).checksum(&bytes[idat..end]);
    bytes[end..end + 4].copy_from_slice(&crc.to_be_bytes());
    block["source"]["data"] = json!(encoding.encode(bytes));
    let mut req = request(json!([{"type":"text","text":"Inspect"}, block]));
    let error = normalize_kiro_request_async(&req, "claude-opus-4-6")
        .await
        .expect_err("bad Adler-32")
        .to_string();
    assert!(error.contains("messages.0.content.1.image") && error.contains("IDAT/zlib"), "{error}");

    req.messages[0].content =
        json!([{"type":"tool_result","tool_use_id":"shot","content":[block]}]);
    let error = normalize_images(&mut req)
        .expect_err("bad nested image")
        .to_string();
    assert!(error.contains("messages.0.content.0.content.0.image"), "{error}");
}

#[test]
fn pass_through_jpeg_requires_decodable_pixels() {
    let mut block = encoded_image(1, 1, ImageFormat::Jpeg);
    let encoding = base64::engine::general_purpose::STANDARD;
    let mut bytes = encoding
        .decode(block["source"]["data"].as_str().expect("data"))
        .expect("base64");
    // Preserve the frame dimensions and segment boundaries, but reference
    // a quantization table that the encoder did not supply.
    let frame = bytes
        .windows(2)
        .position(|w| w == [0xff, 0xc0])
        .expect("SOF0");
    bytes[frame + 12] = 3;
    block["source"]["data"] = json!(encoding.encode(bytes));
    let error = normalize_images(&mut request(json!([block])))
        .expect_err("missing JPEG table")
        .to_string();
    assert!(
        error.contains("messages.0.content.0.image")
            && error.contains("jpeg")
            && error.contains("quantization table"),
        "{error}"
    );
}
