//! Borrowed views keep measured media transport bytes out of text counting.

use std::io::Cursor;

use base64::Engine as _;
use serde::Serialize;

use super::{
    json_tokens,
    pdf::{DocumentView, Documents},
    sol, Size,
};
use crate::{
    request_limits::input_content_chars,
    token::count_tokens,
    wire::{ConversationState, KiroImage, Message, UserInputMessage, UserInputMessageContext},
};

pub(super) struct Counter {
    sol: bool,
    images: Option<(u64, Vec<u64>)>,
    documents: Documents,
}

impl Counter {
    pub(super) fn new(state: &ConversationState, model: &str) -> Result<Self, String> {
        // Other native model families retain their existing estimate until their
        // own vision-token contracts are implemented.
        let Some(limits) = ImageBudget::for_model(model) else {
            return Ok(Self {
                sol: sol::applies(model),
                images: None,
                documents: Documents::default(),
            });
        };
        let current = image_tokens(&state.current_message.user_input_message.images, limits)?;
        let history = state
            .history
            .iter()
            .map(|message| match message {
                Message::User(message) => image_tokens(&message.user_input_message.images, limits),
                Message::Assistant(_) => Ok(0),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            sol: sol::applies(model),
            images: Some((current, history)),
            documents: Documents::measure(state),
        })
    }

    pub(super) fn measure(&self, state: &ConversationState, system_prompt: Option<&str>) -> Size {
        let mut tokens = system_prompt.map_or(0, |text| {
            if self.sol {
                sol::text_tokens(text)
            } else {
                count_tokens(text)
            }
        });
        tokens = tokens.saturating_add(self.current(&state.current_message.user_input_message));
        for (index, message) in state.history.iter().enumerate() {
            tokens = tokens.saturating_add(self.history(index, message));
        }
        Size {
            estimated_input_tokens: tokens,
            pdf: self.documents.total(),
            estimated_image_tokens: self.images.as_ref().map_or(0, |(current, history)| {
                history
                    .iter()
                    .fold(*current, |sum, count| sum.saturating_add(*count))
            }),
            input_content_chars: input_content_chars(state, system_prompt),
        }
    }

    pub(super) fn json_tokens(&self, value: &impl Serialize) -> u64 {
        if self.sol {
            sol::text_tokens(&serde_json::to_string(value).expect("native wire JSON serialization"))
        } else {
            json_tokens(value)
        }
    }

    fn current(&self, message: &UserInputMessage) -> u64 {
        let Some((tokens, _)) = &self.images else { return self.json_tokens(message) };
        let pdf = self.documents.row(None);
        if message.images.is_empty() && pdf.is_none() {
            return self.json_tokens(message);
        }
        self.json_tokens(&UserView {
            content: &message.content,
            model_id: &message.model_id,
            origin: message.origin.as_deref(),
            user_input_message_context: Some(&message.user_input_message_context),
            documents: DocumentView::views(&message.documents, pdf),
            images: image_views(&message.images),
        })
        .saturating_add(*tokens)
        .saturating_add(pdf.map_or(0, |row| row.tokens))
    }

    pub(super) fn history(&self, index: usize, message: &Message) -> u64 {
        let (Some((_, counts)), Message::User(history)) = (&self.images, message) else {
            return self.json_tokens(message);
        };
        let user = &history.user_input_message;
        let pdf = self.documents.row(Some(index));
        if user.images.is_empty() && pdf.is_none() {
            return self.json_tokens(message);
        }
        let context = &user.user_input_message_context;
        let empty_context = context.editor_state.is_none()
            && context.env_state.is_none()
            && context.additional_context.is_empty()
            && context.tools.is_empty()
            && context.tool_results.is_empty();
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct HistoryView<'a> {
            user_input_message: UserView<'a>,
        }
        self.json_tokens(&HistoryView {
            user_input_message: UserView {
                content: &user.content,
                model_id: &user.model_id,
                origin: user.origin.as_deref(),
                user_input_message_context: (!empty_context).then_some(context),
                documents: DocumentView::views(&user.documents, pdf),
                images: image_views(&user.images),
            },
        })
        .saturating_add(counts[index])
        .saturating_add(pdf.map_or(0, |row| row.tokens))
    }
}

// Match the non-image wire fields, including optional history context. The
// borrowed view neither clones Base64 strings nor changes the forwarded input.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserView<'a> {
    content: &'a str,
    model_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_input_message_context: Option<&'a UserInputMessageContext>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    documents: Vec<DocumentView<'a>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    images: Vec<ImageView<'a>>,
}

#[derive(Serialize)]
struct ImageView<'a> {
    format: &'a str,
    source: MediaSourceView,
}
#[derive(Serialize)]
pub(super) struct MediaSourceView {
    pub(super) bytes: &'static str,
}

fn image_views(images: &[KiroImage]) -> Vec<ImageView<'_>> {
    images
        .iter()
        .map(|image| ImageView {
            format: &image.format,
            source: MediaSourceView {
                bytes: "",
            },
        })
        .collect()
}

fn claude_limits(model: &str) -> Option<(u32, u64)> {
    let model = model.to_ascii_lowercase();
    if !model.starts_with("claude-") {
        return None;
    }
    let version = model
        .find(|c: char| c.is_ascii_digit())
        .map(|start| {
            let mut parts = model[start..].split(|c: char| !c.is_ascii_digit());
            (
                parts
                    .next()
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(0),
                parts
                    .next()
                    .and_then(|v| v.parse::<u32>().ok())
                    .unwrap_or(0),
            )
        })
        .unwrap_or((0, 0));
    Some(if version >= (4, 7) { (2576, 4784) } else { (1568, 1568) })
}

#[derive(Clone, Copy)]
enum ImageBudget {
    Claude((u32, u64)),
    Gpt56,
}

impl ImageBudget {
    fn for_model(model: &str) -> Option<Self> {
        match model.to_ascii_lowercase().as_str() {
            "gpt-5.6-sol" | "gpt-5-6-sol" | "gpt-5.6-terra" | "gpt-5.6-luna" => Some(Self::Gpt56),
            _ => claude_limits(model).map(Self::Claude),
        }
    }

    fn estimate(self, width: u32, height: u32) -> Option<u64> {
        match self {
            Self::Claude(limits) => Some(visual_tokens(width, height, limits)),
            Self::Gpt56 => {
                // Kiro sends normalized images without a detail override.
                // GPT-5.6 auto uses original detail, 32px patches, and rounds
                // the 1.2 multiplier up per image. Do not count transport
                // bytes. https://developers.openai.com/api/docs/guides/images-vision
                let patches = u64::from(width.div_ceil(32)) * u64::from(height.div_ceil(32));
                (patches <= 30_000).then(|| (patches * 6).div_ceil(5))
            },
        }
    }
}

fn image_tokens(images: &[KiroImage], limits: ImageBudget) -> Result<u64, String> {
    let mut total = 0u64;
    for (index, image) in images.iter().enumerate() {
        let dimensions = || -> Result<(u32, u32), Box<dyn std::error::Error>> {
            let bytes = base64::engine::general_purpose::STANDARD.decode(&image.source.bytes)?;
            // Read dimensions only; never allocate a decoded pixel buffer here.
            let mut reader = image::ImageReader::new(Cursor::new(bytes)).with_guessed_format()?;
            let mut limits = image::Limits::default();
            limits.max_image_width = Some(32768);
            limits.max_image_height = Some(32768);
            limits.max_alloc = Some(128 * 1024 * 1024);
            reader.limits(limits);
            Ok(reader.into_dimensions()?)
        };
        let (width, height) = dimensions()
            .map_err(|error| format!("cannot measure native image {index}: {error}"))?;
        if width == 0 || height == 0 {
            return Err(format!("cannot measure native image {index}: zero image dimension"));
        }
        let cost = limits.estimate(width, height).ok_or_else(|| {
            format!("cannot measure native image {index}: exceeds the GPT-5.6 limit of 30000 patches")
        })?;
        total = total.saturating_add(cost);
    }
    Ok(total)
}

// https://platform.claude.com/docs/en/build-with-claude/vision-coordinates
// Count 28px patches after the model's aspect-preserving edge/token resize.
fn visual_tokens(width: u32, height: u32, (edge, budget): (u32, u64)) -> u64 {
    let patches = |w: u32, h: u32| u64::from(w.div_ceil(28)) * u64::from(h.div_ceil(28));
    let fits = |w: u32, h: u32| {
        w.div_ceil(28) <= edge / 28 && h.div_ceil(28) <= edge / 28 && patches(w, h) <= budget
    };
    if fits(width, height) {
        return patches(width, height);
    }
    let (long, short) = (width.max(height), width.min(height));
    let short_at = |long_edge: u32| {
        (f64::from(long_edge) * f64::from(short) / f64::from(long))
            .round_ties_even()
            .max(1.0) as u32
    };
    let (mut lo, mut hi) = (1, long);
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if fits(mid, short_at(mid)) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    patches(lo, short_at(lo))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        budget_compaction::{compact, Budget},
        wire::{HistoryUserMessage, KiroDocument, ToolResult},
    };

    fn png(width: u32, height: u32, padding: usize) -> KiroImage {
        let mut bytes = Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(width, height)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .expect("fixture PNG");
        let mut bytes = bytes.into_inner();
        // Legal trailing transport bytes change encoding size, not visual input.
        bytes.resize(bytes.len() + padding, 0);
        KiroImage::from_base64("png", base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    fn pdf(pages: u32, total: usize) -> KiroDocument {
        let mut bytes = format!("%PDF-1.7\n<</Type /Pages/Count {pages}>>\n").into_bytes();
        for _ in 0..pages {
            bytes.extend_from_slice(b"<</Type/Page>>\n");
        }
        let mut word = 1_u32;
        while bytes.len() < total - 6 {
            word = word.wrapping_mul(1664525).wrapping_add(1013904223);
            bytes.push((word >> 24) as u8);
        }
        bytes.extend_from_slice(b"\n%%EOF");
        KiroDocument::from_base64(
            "attachment",
            "pdf",
            base64::engine::general_purpose::STANDARD.encode(bytes),
        )
    }

    #[test]
    fn sol_budget_keeps_current_pdf_and_does_not_tokenize_its_transport_encoding() {
        let mut state = ConversationState::new("pdf");
        let current = &mut state.current_message.user_input_message;
        current.content = "Read the attachment.".into();
        current.documents.push(pdf(4, 337_202));
        assert!(sol::text_tokens(&current.documents[0].source.bytes) > sol::SHORT_CONTEXT);
        let before = serde_json::to_vec(&state).expect("original");
        let mut budget = Budget {
            input_tokens: sol::SHORT_CONTEXT,
            content_chars: 1_000_000,
        };
        let report = compact(&mut state, None, budget, "gpt-5.6-sol").expect("measure");
        let media = report.before.pdf.expect("counted");
        assert_eq!((media.documents, media.bytes, media.pages), (1, 337_202, 4));
        assert_eq!(media.estimated_tokens, 168_601);
        assert_eq!(report.outcome, "within_budget");
        assert!(report.after.estimated_input_tokens < 169_000);
        budget.input_tokens = media.estimated_tokens - 1;
        let rejected = compact(&mut state, None, budget, "gpt-5.6-sol").expect("budget");
        assert_eq!(rejected.outcome, "cannot_fit");
        assert_eq!(before, serde_json::to_vec(&state).expect("unchanged"));
    }

    #[test]
    fn budget_combines_valid_pdfs_images_and_unmeasured_documents_in_both_directions() {
        let mut state = ConversationState::new("pdf-mixed");
        let mut history = HistoryUserMessage::new("before", "claude-opus-5.5");
        history.user_input_message.documents.push(pdf(2, 3500));
        state.history.push(Message::User(history));
        let current = &mut state.current_message.user_input_message;
        current
            .documents
            .push(KiroDocument::from_base64("plain", "txt", "ZmlsZQ=="));
        current.documents.push(pdf(3, 3900));
        current.images.push(png(280, 280, 10));
        let model = "claude-opus-5.5";
        let report = Counter::new(&state, model)
            .expect("media")
            .measure(&state, None);
        assert_eq!(report.estimated_image_tokens, 100);
        let media = report.pdf.expect("measured");
        assert_eq!((media.documents, media.pages, media.estimated_tokens), (2, 5, 20480));
        let current = &mut state.current_message.user_input_message;
        current.documents[1].source.bytes.clear();
        current.images[0].source.bytes.clear();
        let Message::User(first) = &mut state.history[0] else { panic!("history") };
        first.user_input_message.documents[0].source.bytes.clear();
        assert_eq!(
            report.estimated_input_tokens,
            json_tokens(current) + json_tokens(&state.history[0]) + 20480 + 100
        );
    }

    #[test]
    fn uncertain_pdf_trees_still_count_the_full_attachment() {
        for tree in [
            "",
            "/Type /Pages /Count 2 /Type/Page",
            "/Type/Pages/Count 1/Type/Page/ObjStm",
            "/Type /Pages /Count 1/Type/Page/Encrypt",
            "/Type/Pages/Count 99999999999999999999999/Type/Page",
        ] {
            let mut state = ConversationState::new("opaque");
            let current = &mut state.current_message.user_input_message;
            let bytes = format!("%PDF-1.7\n{tree}\n%%EOF");
            current.documents.push(KiroDocument::from_base64(
                "doc",
                "pdf",
                base64::engine::general_purpose::STANDARD.encode(bytes),
            ));
            let expected = json_tokens(current);
            let measured = Counter::new(&state, "claude-opus-5.5")
                .expect("counter")
                .measure(&state, None);
            assert_eq!(measured.estimated_input_tokens, expected);
            assert!(measured.pdf.is_none());
        }
    }

    #[test]
    fn published_claude_patch_and_resize_examples() {
        for (width, height, standard, high) in [
            (200, 200, 64, 64),
            (1000, 1000, 1296, 1296),
            (1092, 1092, 1521, 1521),
            (1920, 1080, 1560, 2691),
            (2000, 1500, 1564, 3888),
            (3840, 2160, 1560, 4784),
            (1672, 941, 1560, 2040),
        ] {
            assert_eq!(visual_tokens(width, height, (1568, 1568)), standard);
            assert_eq!(visual_tokens(width, height, (2576, 4784)), high);
            assert_eq!(visual_tokens(height, width, (2576, 4784)), high);
        }
        assert_eq!(claude_limits("claude-opus-5.5"), Some((2576, 4784)));
        assert_eq!(claude_limits("claude-4-7-opus"), Some((2576, 4784)));
        assert_eq!(claude_limits("claude-sonnet-4-6"), Some((1568, 1568)));
        assert_eq!(claude_limits("gpt-5.4"), None);
    }

    #[test]
    fn image_size_is_independent_of_base64_size_and_payload_is_unchanged() {
        let mut state = ConversationState::new("image-regression");
        state.current_message.user_input_message.content = "Compare the two images.".into();
        state.current_message.user_input_message.images = vec![png(1672, 941, 1_400_000); 2];
        let original = serde_json::to_vec(&state).expect("original");
        assert!(json_tokens(&state.current_message.user_input_message) > 779_999);
        let report = compact(
            &mut state,
            None,
            Budget {
                input_tokens: 779_999,
                content_chars: 1_000_000,
            },
            "claude-opus-5.5",
        )
        .expect("compaction");
        assert_eq!(report.outcome, "within_budget");
        assert_eq!(report.before.estimated_image_tokens, 4080);
        assert!(report.before.estimated_input_tokens < 5000);
        assert!(report.stages.is_empty());
        assert_eq!(serde_json::to_vec(&state).expect("after"), original);
        let previous = report.before.estimated_input_tokens;
        state.current_message.user_input_message.images = vec![png(1672, 941, 0); 2];
        let counter = Counter::new(&state, "claude-opus-5.5").expect("counter");
        assert_eq!(counter.measure(&state, None).estimated_input_tokens, previous);
    }

    #[test]
    fn sol_window_counts_current_and_historical_images_once_without_changing_the_wire() {
        let mut state = ConversationState::new("sol-window");
        let mut history = HistoryUserMessage::new("Keep these images.", "gpt-5.6-sol");
        let mut images = Vec::new();
        for i in 0..10 {
            // Reproduce the observed transport volume with synthetic files.
            let mut data = base64::engine::general_purpose::STANDARD
                .decode(png(320, 192, 0).source.bytes)
                .expect("PNG");
            data.resize(if i == 9 { 787_807 } else { 787_801 }, 0);
            images.push(KiroImage::from_base64(
                "png",
                base64::engine::general_purpose::STANDARD.encode(data),
            ));
        }
        state.current_message.user_input_message.images = images.split_off(7);
        history.user_input_message.images = images;
        state.history.push(Message::User(history));
        state.current_message.user_input_message.content = "a".repeat(16_042);
        let original = serde_json::to_vec(&state).expect("wire");
        let budget = Budget {
            input_tokens: 779_999,
            content_chars: 1_000_000,
        };
        let report = compact(&mut state, None, budget, "gpt-5.6-sol").expect("measurement");
        assert_eq!(report.outcome, "within_budget");
        assert_eq!(report.after.estimated_image_tokens, 720);
        assert!(report.after.estimated_input_tokens < 10_000);
        assert!(report.stages.is_empty());
        assert_eq!(serde_json::to_vec(&state).expect("unchanged"), original);
        for model in ["gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna"] {
            let estimator = ImageBudget::for_model(model).expect("supported GPT family");
            assert_eq!(estimator.estimate(32, 32), Some(2));
            assert_eq!(estimator.estimate(33, 33), Some(5));
            assert_eq!(estimator.estimate(3200, 9600), Some(36_000));
            assert_eq!(estimator.estimate(3201, 9600), None);
        }
        state.current_message.user_input_message.content = "x".repeat(4_000_000);
        let report = compact(&mut state, None, budget, "gpt-5.6-sol").expect("large text");
        assert_eq!(report.outcome, "cannot_fit");
    }

    #[test]
    fn history_image_cost_survives_tool_exchange_compaction() {
        let mut state = super::super::tests::fixture("current result");
        let mut history = HistoryUserMessage::new("Keep this image.", "claude-opus-5.5");
        history.user_input_message.images = vec![png(1000, 1000, 100_000)];
        history
            .user_input_message
            .user_input_message_context
            .tool_results = vec![ToolResult::success("completed", "x".repeat(50_000))];
        let mut assistant = crate::wire::HistoryAssistantMessage::new("old call");
        assistant.assistant_response_message.tool_uses =
            Some(vec![crate::wire::ToolUseEntry::new("completed", "read_file")
                .with_input(serde_json::json!({"data":"x".repeat(50_000)}))]);
        state.history.insert(0, Message::Assistant(assistant));
        state.history.insert(1, Message::User(history));
        let report = compact(
            &mut state,
            None,
            Budget {
                input_tokens: 3000,
                content_chars: 1_000_000,
            },
            "claude-opus-5.5",
        )
        .expect("compaction");
        assert_eq!(report.outcome, "compacted");
        assert_eq!(report.after.estimated_image_tokens, 1296);
        assert!(report
            .stages
            .iter()
            .any(|stage| stage.removed_exchanges == 1));
        assert_eq!(
            report.after.estimated_input_tokens,
            Counter::new(&state, "claude-opus-5.5")
                .expect("counter")
                .measure(&state, None)
                .estimated_input_tokens
        );
        let report = compact(
            &mut state,
            None,
            Budget {
                input_tokens: 1000,
                content_chars: 1_000_000,
            },
            "claude-opus-5.5",
        )
        .expect("compaction");
        assert_eq!(report.outcome, "cannot_fit", "images still consume the budget");
        assert_eq!(report.after.estimated_image_tokens, 1296);
    }

    #[test]
    fn non_claude_estimates_and_large_text_are_not_discounted() {
        let mut state = ConversationState::new("text-budget");
        state.current_message.user_input_message.images = vec![png(28, 28, 100_000)];
        let count = Counter::new(&state, "gpt-5.4")
            .expect("counter")
            .measure(&state, None);
        assert_eq!(
            count.estimated_input_tokens,
            json_tokens(&state.current_message.user_input_message)
        );
        state.current_message.user_input_message.content = "x".repeat(4_000_000);
        let report = compact(
            &mut state,
            None,
            Budget {
                input_tokens: 779_999,
                content_chars: 1_000_000,
            },
            "claude-opus-5.5",
        )
        .expect("compaction");
        assert_eq!(report.outcome, "cannot_fit");
        assert!(report.after.estimated_input_tokens > 1_000_000);
    }

    #[test]
    fn malformed_image_is_an_explicit_error_before_compaction() {
        let mut state = ConversationState::new("invalid-image");
        state.current_message.user_input_message.images =
            vec![KiroImage::from_base64("png", "bad")];
        let original = serde_json::to_vec(&state).expect("original");
        let error = compact(
            &mut state,
            None,
            Budget {
                input_tokens: 779_999,
                content_chars: 1_000_000,
            },
            "claude-opus-5.5",
        )
        .expect_err("invalid image");
        assert!(error.contains("cannot measure native image 0"));
        assert_eq!(serde_json::to_vec(&state).expect("after"), original);
    }

    #[test]
    fn supported_image_formats_use_dimensions_without_decoding_pixels() {
        for format in [
            image::ImageFormat::Png,
            image::ImageFormat::Jpeg,
            image::ImageFormat::Gif,
            image::ImageFormat::WebP,
        ] {
            let mut bytes = Cursor::new(Vec::new());
            image::DynamicImage::new_rgb8(280, 140)
                .write_to(&mut bytes, format)
                .expect("encoded image");
            let image = KiroImage::from_base64(
                format.extensions_str()[0],
                base64::engine::general_purpose::STANDARD.encode(bytes.into_inner()),
            );
            assert_eq!(image_tokens(&[image], ImageBudget::Claude((2576, 4784))).expect("image count"), 50);
        }
    }

    #[test]
    fn converted_nested_tool_images_and_all_other_user_fields_are_counted() {
        use crate::anthropic::converter::{
            convert_normalized_request_with_resolved_session, normalize_request,
            resolve_conversation_id_from_metadata,
        };
        let image = png(280, 140, 100_000);
        let block = serde_json::json!({"type":"image","source":{
            "type":"base64","media_type":"image/png","data":image.source.bytes}});
        let request = serde_json::from_value(serde_json::json!({
            "model":"claude-opus-5", "max_tokens":32,
            "tools":[{"name":"read_file","description":"read","input_schema":{"type":"object"}}],
            "messages":[{"role":"user","content":[block]},
                {"role":"assistant","content":[{"type":"tool_use","id":"call","name":"read_file","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call","content":[block]}]}]
        })).expect("Messages request");
        let conversion = convert_normalized_request_with_resolved_session(
            normalize_request(&request).expect("normalize"),
            true,
            resolve_conversation_id_from_metadata(None),
        )
        .expect("convert");
        let mut state = conversion.conversation_state;
        let user = &mut state.current_message.user_input_message;
        user.documents
            .push(KiroDocument::from_base64("document", "pdf", "x".repeat(9000)));
        user.user_input_message_context.editor_state =
            Some(serde_json::json!({"text":"e".repeat(9000)}));
        user.user_input_message_context.env_state =
            Some(serde_json::json!({"text":"v".repeat(9000)}));
        let count = Counter::new(&state, "claude-opus-5.5")
            .expect("counter")
            .measure(&state, None);
        assert_eq!(
            count.estimated_image_tokens, 100,
            "current tool result and historical user image"
        );
        // Compare every non-media field to the original wire serialization.
        for image in &mut state.current_message.user_input_message.images {
            image.source.bytes.clear();
        }
        for message in &mut state.history {
            if let Message::User(message) = message {
                for image in &mut message.user_input_message.images {
                    image.source.bytes.clear();
                }
            }
        }
        let text = json_tokens(&state.current_message.user_input_message)
            + state.history.iter().map(json_tokens).sum::<u64>();
        assert_eq!(count.estimated_input_tokens, text + 100);
    }
}
