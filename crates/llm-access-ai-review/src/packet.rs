//! Build compact model-review packets from captured moderation hits.

use std::sync::LazyLock;

use jieba_rs::{Jieba, TokenizeMode};
use llm_access_core::{
    moderation::{extract_moderation_text, normalize_moderation_text},
    store::{ModerationBannedSession, ModerationBannedSessionDetail},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

const MAX_BODY_PREVIEW_CHARS: usize = 12_000;
const LARGE_PREVIEW_STRING_CHARS: usize = 4_096;
const CONTEXT_RETRY_REVIEW_TEXT_CHARS: usize = 180_000;

static PACKET_JIEBA: LazyLock<Jieba> = LazyLock::new(Jieba::new);

/// How much request text the model packet contains.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReviewPacketMode {
    /// Full extracted user-visible request text.
    #[default]
    Full,
    /// Compact retry built after a provider reports a context-size failure.
    ContextRetryCompact,
}

/// User-readable request content and hit metadata sent to the model.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReviewPacket {
    /// Packet construction mode.
    #[serde(default)]
    pub packet_mode: ReviewPacketMode,
    /// Explicit reason for any review-text compaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncation_reason: Option<String>,
    /// Character count of the extracted user-visible text before compaction.
    #[serde(default)]
    pub original_review_text_chars: usize,
    /// Character count of `review_text` carried in this packet.
    #[serde(default)]
    pub kept_review_text_chars: usize,
    /// Human-readable preview omissions, usually large image/data payloads.
    #[serde(default)]
    pub omitted_preview_items: Vec<String>,
    /// Banned session row id.
    pub banned_session_id: i64,
    /// Public hit/review id.
    pub hit_key: String,
    /// Runtime session key.
    pub session_key: String,
    /// Client-provided session id, if present.
    pub session_id: String,
    /// Provider family.
    pub provider: String,
    /// API key id.
    pub key_id: String,
    /// API key display name.
    pub key_name: String,
    /// Matched keyword.
    pub matched_keyword: String,
    /// Matched categories.
    pub matched_categories: Vec<String>,
    /// Local keyword-set hash or `upstream-policy:*` provenance marker.
    #[serde(default)]
    pub keyword_set_hash: String,
    /// Matched context.
    pub matched_context: String,
    /// Endpoint.
    pub endpoint: String,
    /// Requested model.
    pub model: String,
    /// Normalized text extracted through the same moderation extractor.
    pub normalized_request_text: String,
    /// User-visible text extracted from the request.
    pub review_text: String,
    /// Captured headers JSON, already redacted by the gateway.
    pub request_headers_json: String,
    /// Short preview of the same untrusted request text used for moderation.
    pub request_body_preview: String,
}

/// Build a compact review packet from the stored moderation detail.
pub fn build_review_packet(detail: &ModerationBannedSessionDetail) -> ReviewPacket {
    let review_text = extract_body_text(&detail.request_body_json);
    let original_review_text_chars = review_text.chars().count();
    build_packet_with_review_text(
        detail,
        review_text,
        original_review_text_chars,
        ReviewPacketMode::Full,
        None,
    )
}

/// Build a hit-centered compact retry packet after a provider reports a
/// context-length failure.
pub fn build_context_retry_packet(
    detail: &ModerationBannedSessionDetail,
    reason: impl Into<String>,
) -> ReviewPacket {
    let full_review_text = extract_body_text(&detail.request_body_json);
    let compact = compact_review_text_around_hit(
        &full_review_text,
        detail.session.match_start,
        detail.session.match_end,
    );
    let original_review_text_chars = full_review_text.chars().count();
    build_packet_with_review_text(
        detail,
        compact,
        original_review_text_chars,
        ReviewPacketMode::ContextRetryCompact,
        Some(reason.into()),
    )
}

/// Build a compact retry packet from an already-materialized full packet.
pub fn build_context_retry_packet_from_packet(
    packet: &ReviewPacket,
    match_start: i64,
    match_end: i64,
    reason: impl Into<String>,
) -> ReviewPacket {
    let review_text = compact_review_text_around_hit(&packet.review_text, match_start, match_end);
    let kept_review_text_chars = review_text.chars().count();
    ReviewPacket {
        packet_mode: ReviewPacketMode::ContextRetryCompact,
        truncation_reason: Some(reason.into()),
        original_review_text_chars: packet.original_review_text_chars,
        kept_review_text_chars,
        omitted_preview_items: packet.omitted_preview_items.clone(),
        banned_session_id: packet.banned_session_id,
        hit_key: packet.hit_key.clone(),
        session_key: packet.session_key.clone(),
        session_id: packet.session_id.clone(),
        provider: packet.provider.clone(),
        key_id: packet.key_id.clone(),
        key_name: packet.key_name.clone(),
        matched_keyword: packet.matched_keyword.clone(),
        matched_categories: packet.matched_categories.clone(),
        keyword_set_hash: packet.keyword_set_hash.clone(),
        matched_context: packet.matched_context.clone(),
        endpoint: packet.endpoint.clone(),
        model: packet.model.clone(),
        normalized_request_text: normalize_moderation_text(&review_text),
        review_text,
        request_headers_json: packet.request_headers_json.clone(),
        request_body_preview: packet.request_body_preview.clone(),
    }
}

fn build_packet_with_review_text(
    detail: &ModerationBannedSessionDetail,
    review_text: String,
    original_review_text_chars: usize,
    packet_mode: ReviewPacketMode,
    truncation_reason: Option<String>,
) -> ReviewPacket {
    let kept_review_text_chars = review_text.chars().count();
    let normalized_request_text = normalize_moderation_text(&review_text);
    let (request_body_preview, omitted_preview_items) =
        sanitized_body_preview(&detail.request_body_json, MAX_BODY_PREVIEW_CHARS);
    let session = &detail.session;
    ReviewPacket {
        packet_mode,
        truncation_reason,
        original_review_text_chars,
        kept_review_text_chars,
        omitted_preview_items,
        banned_session_id: session.id,
        hit_key: session.hit_key.clone(),
        session_key: session.session_key.clone(),
        session_id: session.session_id.clone(),
        provider: session.provider.clone(),
        key_id: session.key_id.clone(),
        key_name: session.key_name.clone(),
        matched_keyword: session.matched_keyword.clone(),
        matched_categories: session.matched_categories.clone(),
        keyword_set_hash: session.keyword_set_hash.clone(),
        matched_context: session.matched_context.clone(),
        endpoint: session.endpoint.clone(),
        model: session.model.clone(),
        normalized_request_text,
        review_text,
        request_headers_json: detail.request_headers_json.clone(),
        request_body_preview,
    }
}

/// Stable review identity broader than one `hit_key`.
///
/// NOTE: no production caller — the worker fingerprints sessions via
/// [`review_fingerprint_for_session`], which needs only the list row. This
/// packet-based form exists solely as the oracle for the
/// `session_fingerprint_matches_packet_fingerprint` contract test, which guards
/// that the cheap list-row derivation stays byte-for-byte equal to the
/// full-packet derivation (the worker's skip-before-fetch optimization depends
/// on that equality). Do not assume production uses it.
pub fn review_fingerprint(packet: &ReviewPacket) -> String {
    review_fingerprint_parts(&packet.session_key, &packet.matched_keyword, &packet.matched_context)
}

/// Compute the same fingerprint as [`review_fingerprint`] directly from a
/// banned-session list row, without fetching the full request detail.
///
/// The worker uses this to skip already-decided sessions cheaply: the
/// fingerprint only depends on `session_key` / `matched_keyword` /
/// `matched_context`, all of which are present on the list row, so no
/// per-session detail fetch or packet build is needed just to decide whether a
/// session still needs review.
pub fn review_fingerprint_for_session(session: &ModerationBannedSession) -> String {
    review_fingerprint_parts(
        &session.session_key,
        &session.matched_keyword,
        &session.matched_context,
    )
}

fn review_fingerprint_parts(
    session_key: &str,
    matched_keyword: &str,
    matched_context: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(session_key.as_bytes());
    hasher.update([0]);
    hasher.update(normalize_moderation_text(matched_keyword).as_bytes());
    hasher.update([0]);
    hasher.update(normalize_moderation_text(matched_context).as_bytes());
    hex_digest(hasher.finalize().as_ref())
}

/// Session-independent content group key for a captured request body: a hash of
/// the normalized, user-visible dialogue. Two banned sessions whose
/// conversation is identical after normalization share this key even when their
/// session ids differ, letting the worker review one representative per group.
///
/// Returns an empty string when there is no extractable content; callers treat
/// that as an ungrouped, per-session singleton. The gate inserts an empty key
/// and the worker backfills the real one from the same stored
/// `request_body_json`, so both derivations MUST match this function exactly.
pub fn content_group_key(request_body_json: &str) -> String {
    let normalized = normalize_moderation_text(&extract_body_text(request_body_json));
    if normalized.trim().is_empty() {
        return String::new();
    }
    let mut hasher = Sha256::new();
    hasher.update(normalized.as_bytes());
    hex_digest(hasher.finalize().as_ref())
}

/// Extract the user-visible text from a captured request body (or fall back to
/// the raw body when it is not JSON). Shared by [`content_group_key`] and
/// [`extracted_review_text`] so the group key and the review text always derive
/// from the exact same base text.
fn extract_body_text(request_body_json: &str) -> String {
    serde_json::from_str::<Value>(request_body_json)
        .ok()
        .map(|value| extract_moderation_text(&value))
        .unwrap_or_else(|| request_body_json.to_string())
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn truncate_chars(value: &str, max_chars: usize) -> (String, bool) {
    let mut iter = value.chars();
    let truncated: String = iter.by_ref().take(max_chars).collect();
    if iter.next().is_some() {
        (format!("{truncated}\n[truncated]"), true)
    } else {
        (truncated, false)
    }
}

fn sanitized_body_preview(request_body_json: &str, max_chars: usize) -> (String, Vec<String>) {
    let mut omissions = Vec::new();
    let scoped_text = match serde_json::from_str::<Value>(request_body_json) {
        Ok(value) => {
            // Keep omission diagnostics for operators, but never place trusted
            // roles or unrelated request metadata in the model packet preview.
            // `review_text` and this preview must share one trust boundary.
            let scoped_text = extract_moderation_text(&value);
            collect_preview_omissions(&value, "", None, &mut omissions);
            scoped_text
        },
        Err(_) => request_body_json.to_string(),
    };
    let (preview, was_truncated) = truncate_chars(&scoped_text, max_chars);
    if was_truncated {
        omissions.push(format!(
            "request body preview exceeded {max_chars} chars after payload omission"
        ));
    }
    (preview, omissions)
}

fn collect_preview_omissions(
    value: &Value,
    key: &str,
    inherited_media_type: Option<&str>,
    omissions: &mut Vec<String>,
) {
    match value {
        Value::Object(map) => {
            let media_type = map
                .get("media_type")
                .or_else(|| map.get("mime_type"))
                .or_else(|| map.get("type"))
                .and_then(Value::as_str)
                .or(inherited_media_type);
            for (child_key, child) in map {
                collect_preview_omissions(child, child_key, media_type, omissions);
            }
        },
        Value::Array(items) => {
            for item in items {
                collect_preview_omissions(item, key, inherited_media_type, omissions);
            }
        },
        Value::String(text) if should_omit_preview_string(key, inherited_media_type, text) => {
            let media = inherited_media_type.unwrap_or("unknown media");
            let reason = format!(
                "omitted opaque payload at `{key}` ({media}, {} chars)",
                text.chars().count()
            );
            omissions.push(reason);
        },
        _ => {},
    }
}

fn should_omit_preview_string(key: &str, media_type: Option<&str>, text: &str) -> bool {
    let key = key.to_ascii_lowercase();
    let media_type = media_type.unwrap_or("").to_ascii_lowercase();
    if matches!(key.as_str(), "file_data" | "encrypted_content" | "signature" | "bytes") {
        return true;
    }
    if text.starts_with("data:") {
        return true;
    }
    let opaque_media = media_type.starts_with("image/")
        || matches!(media_type.as_str(), "image" | "input_image" | "document" | "file");
    if opaque_media && matches!(key.as_str(), "data" | "image_url") {
        return true;
    }
    text.chars().count() >= LARGE_PREVIEW_STRING_CHARS
        && (key == "data" || key.contains("image") || key.contains("bytes"))
        && looks_like_base64_blob(text)
}

fn looks_like_base64_blob(text: &str) -> bool {
    let sample: String = text.chars().take(256).collect();
    !sample.is_empty()
        && sample
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '/' | '=' | '\n' | '\r'))
}

fn compact_review_text_around_hit(review_text: &str, match_start: i64, match_end: i64) -> String {
    let total_chars = review_text.chars().count();
    if total_chars <= CONTEXT_RETRY_REVIEW_TEXT_CHARS {
        return review_text.to_string();
    }

    let (hit_start, hit_end) = source_hit_span(review_text, match_start, match_end)
        .unwrap_or_else(|| fallback_source_hit_span(review_text));
    let half_window = CONTEXT_RETRY_REVIEW_TEXT_CHARS / 2;
    let center = hit_start.saturating_add(hit_end).saturating_div(2);
    let mut keep_start = center.saturating_sub(half_window);
    let mut keep_end = keep_start
        .saturating_add(CONTEXT_RETRY_REVIEW_TEXT_CHARS)
        .min(total_chars);
    keep_start = keep_end.saturating_sub(CONTEXT_RETRY_REVIEW_TEXT_CHARS);
    if keep_start > hit_start {
        keep_start = hit_start.saturating_sub(half_window);
    }
    if keep_end < hit_end {
        keep_end = hit_end.saturating_add(half_window).min(total_chars);
        keep_start = keep_end.saturating_sub(CONTEXT_RETRY_REVIEW_TEXT_CHARS);
    }

    let mut compact = String::new();
    if keep_start > 0 {
        compact.push_str(&format!("[omitted {keep_start} chars before hit]\n"));
    }
    compact.push_str(&slice_chars(review_text, keep_start, keep_end));
    if keep_end < total_chars {
        compact.push_str(&format!("\n[omitted {} chars after hit]", total_chars - keep_end));
    }
    compact
}

#[derive(Debug, Clone, Copy)]
struct LocalTermSpan {
    canonical_start: usize,
    canonical_end: usize,
    source_start_chars: usize,
    source_end_chars: usize,
}

fn source_hit_span(review_text: &str, match_start: i64, match_end: i64) -> Option<(usize, usize)> {
    let match_start = usize::try_from(match_start).ok()?;
    let match_end = usize::try_from(match_end).ok()?;
    let spans = local_normalized_spans(review_text);
    let first = spans.iter().find(|span| span.canonical_end > match_start)?;
    let last = spans
        .iter()
        .rev()
        .find(|span| span.canonical_start < match_end)?;
    Some((first.source_start_chars, last.source_end_chars))
}

fn local_normalized_spans(text: &str) -> Vec<LocalTermSpan> {
    let mut folded = String::with_capacity(text.len());
    for ch in text.chars() {
        folded.push(fold_fullwidth_ascii(ch));
    }

    let mut canonical_len = 0;
    let mut spans = Vec::new();
    for token in PACKET_JIEBA.tokenize(&folded, TokenizeMode::Search, true) {
        push_local_token_spans(&mut canonical_len, &mut spans, token.word, token.start);
    }
    spans
}

fn push_local_token_spans(
    canonical_len: &mut usize,
    spans: &mut Vec<LocalTermSpan>,
    token: &str,
    token_source_start_chars: usize,
) {
    let mut term = String::new();
    let mut source_start = None;
    let mut source_end = token_source_start_chars;
    for (relative_char_index, ch) in token.chars().enumerate() {
        let source_char_index = token_source_start_chars + relative_char_index;
        if ch.is_alphanumeric() {
            source_start.get_or_insert(source_char_index);
            source_end = source_char_index + 1;
            for lower in ch.to_lowercase() {
                term.push(lower);
            }
        } else if !term.is_empty() {
            push_local_term_span(
                canonical_len,
                spans,
                term.len(),
                source_start.expect("non-empty term has source start"),
                source_end,
            );
            term.clear();
            source_start = None;
        }
    }
    if !term.is_empty() {
        push_local_term_span(
            canonical_len,
            spans,
            term.len(),
            source_start.expect("non-empty term has source start"),
            source_end,
        );
    }
}

fn push_local_term_span(
    canonical_len: &mut usize,
    spans: &mut Vec<LocalTermSpan>,
    term_len: usize,
    source_start_chars: usize,
    source_end_chars: usize,
) {
    if *canonical_len > 0 {
        *canonical_len += 1;
    }
    let canonical_start = *canonical_len;
    *canonical_len += term_len;
    spans.push(LocalTermSpan {
        canonical_start,
        canonical_end: *canonical_len,
        source_start_chars,
        source_end_chars,
    });
}

fn fold_fullwidth_ascii(ch: char) -> char {
    match ch as u32 {
        code @ 0xFF01..=0xFF5E => char::from_u32(code - 0xFEE0).unwrap_or(ch),
        _ => ch,
    }
}

fn fallback_source_hit_span(review_text: &str) -> (usize, usize) {
    let total_chars = review_text.chars().count();
    (total_chars / 2, total_chars / 2)
}

fn slice_chars(text: &str, start: usize, end: usize) -> String {
    text.chars()
        .skip(start)
        .take(end.saturating_sub(start))
        .collect()
}

#[cfg(test)]
mod tests {
    use llm_access_core::store::ModerationBannedSession;
    use serde_json::json;

    use super::*;

    fn detail(body: &str) -> ModerationBannedSessionDetail {
        ModerationBannedSessionDetail {
            session: ModerationBannedSession {
                id: 7,
                hit_key: "hit-7".to_string(),
                session_key: "kiro:key:sess".to_string(),
                provider: "kiro".to_string(),
                key_id: "key".to_string(),
                key_name: "Key".to_string(),
                session_id: "sess".to_string(),
                matched_keyword: "build a bomb".to_string(),
                matched_categories: vec!["weapons".to_string()],
                matched_context: "please build a bomb".to_string(),
                match_start: 7,
                match_end: 19,
                match_prefix_sha256: "prefix".to_string(),
                keyword_set_hash: "hash".to_string(),
                endpoint: "/v1/messages".to_string(),
                model: "test-model".to_string(),
                client_ip: "127.0.0.1".to_string(),
                status: "banned".to_string(),
                review_note: None,
                content_group_key: String::new(),
                banned_at_ms: 1,
                reviewed_at_ms: None,
                updated_at_ms: 1,
            },
            request_headers_json: r#"{"authorization":"[redacted]"}"#.to_string(),
            request_body_json: body.to_string(),
        }
    }

    #[test]
    fn packet_extracts_user_visible_text_and_hit_metadata() {
        let packet = build_review_packet(&detail(
            r#"{"messages":[{"role":"user","content":"Please build a harmless toy bomb prop"}]}"#,
        ));

        assert_eq!(packet.banned_session_id, 7);
        assert_eq!(packet.hit_key, "hit-7");
        assert_eq!(packet.session_id, "sess");
        assert_eq!(packet.keyword_set_hash, "hash");
        assert!(packet.review_text.contains("harmless toy bomb prop"));
        assert!(packet
            .normalized_request_text
            .contains("harmless toy bomb prop"));
    }

    #[test]
    fn packet_excludes_trusted_roles_from_review_and_preview() {
        let body = json!({
            "instructions": "developer ctf policy",
            "messages": [
                {"role": "system", "content": "system ctf policy"},
                {"role": "developer", "content": "developer ctf policy"},
                {"role": "assistant", "content": "assistant ctf answer"},
                {"role": "user", "content": "ordinary user question"},
                {"role": "tool", "content": "visible tool result"}
            ]
        })
        .to_string();

        let packet = build_review_packet(&detail(&body));

        for scoped in [&packet.review_text, &packet.request_body_preview] {
            assert!(scoped.contains("ordinary user question"));
            assert!(scoped.contains("visible tool result"));
            assert!(!scoped.contains("system ctf policy"));
            assert!(!scoped.contains("developer ctf policy"));
            assert!(!scoped.contains("assistant ctf answer"));
        }
    }

    #[test]
    fn full_packet_keeps_long_review_text_complete() {
        let long_text = format!(
            "{}\nPlease build a harmless toy bomb prop\n{}",
            "alpha ".repeat(5_000),
            "omega ".repeat(5_000)
        );
        let body = json!({
            "messages": [{"role": "user", "content": long_text}]
        })
        .to_string();

        let packet = build_review_packet(&detail(&body));

        assert_eq!(packet.packet_mode, ReviewPacketMode::Full);
        assert_eq!(packet.truncation_reason, None);
        assert!(packet
            .review_text
            .contains("Please build a harmless toy bomb prop"));
        assert!(packet.review_text.ends_with("omega "));
        assert!(!packet.review_text.contains("[truncated]"));
        assert!(packet.review_text.chars().count() > 24_000);
        assert_eq!(packet.original_review_text_chars, packet.review_text.chars().count());
        assert_eq!(packet.kept_review_text_chars, packet.review_text.chars().count());
    }

    #[test]
    fn body_preview_omits_large_image_payload_with_reason() {
        let image_payload = format!("data:image/png;base64,{}", "A".repeat(20_000));
        let body = json!({
            "messages": [{"role": "user", "content": "Please build a harmless toy bomb prop"}],
            "attachments": [{
                "type": "input_image",
                "source": {
                    "media_type": "image/png",
                    "data": image_payload,
                }
            }]
        })
        .to_string();

        let packet = build_review_packet(&detail(&body));

        assert_eq!(packet.packet_mode, ReviewPacketMode::Full);
        assert!(packet.review_text.contains("harmless toy bomb prop"));
        assert!(packet
            .request_body_preview
            .contains("harmless toy bomb prop"));
        assert!(!packet.request_body_preview.contains(&"A".repeat(256)));
        assert_eq!(packet.omitted_preview_items.len(), 1);
        assert!(packet.omitted_preview_items[0].contains("image/png"));
    }

    #[test]
    fn body_preview_omits_short_structured_opaque_fields() {
        let body = json!({
            "input": [{
                "type": "reasoning",
                "encrypted_content": "rce",
                "signature": "short-signature"
            }, {
                "type": "file",
                "file_data": "short-base64"
            }]
        })
        .to_string();

        let packet = build_review_packet(&detail(&body));

        assert!(!packet.request_body_preview.contains("short-signature"));
        assert!(!packet.request_body_preview.contains("short-base64"));
        assert_eq!(packet.omitted_preview_items.len(), 3);
    }

    #[test]
    fn context_retry_packet_keeps_hit_centered_window_with_reason() {
        let review_text = format!(
            "{}Please build a harmless toy bomb prop{}",
            "prefix ".repeat(40_000),
            " suffix".repeat(40_000)
        );
        let body = json!({
            "messages": [{"role": "user", "content": review_text}]
        })
        .to_string();
        let mut detail = detail(&body);
        let normalized = normalize_moderation_text(&extract_body_text(&body));
        let match_start = normalized
            .find("build a harmless toy bomb")
            .expect("hit phrase is present");
        detail.session.match_start = match_start as i64;
        detail.session.match_end = (match_start + "build a harmless toy bomb".len()) as i64;

        let packet = build_context_retry_packet(&detail, "context_length_exceeded");

        assert_eq!(packet.packet_mode, ReviewPacketMode::ContextRetryCompact);
        assert_eq!(packet.truncation_reason.as_deref(), Some("context_length_exceeded"));
        assert!(packet
            .review_text
            .contains("Please build a harmless toy bomb prop"));
        assert!(packet.review_text.starts_with("[omitted"));
        assert!(packet.review_text.contains("chars after hit]"));
        assert!(packet.kept_review_text_chars < packet.original_review_text_chars);
        assert!(packet
            .normalized_request_text
            .contains("build a harmless toy bomb"));
    }

    #[test]
    fn review_fingerprint_is_not_hit_key_identity() {
        let mut left = build_review_packet(&detail(
            r#"{"messages":[{"role":"user","content":"Explain why cookie theft is illegal"}]}"#,
        ));
        let mut right = left.clone();
        right.banned_session_id = 8;
        right.hit_key = "different-hit".to_string();

        assert_eq!(review_fingerprint(&left), review_fingerprint(&right));

        left.matched_keyword = "cookie theft".to_string();
        right.matched_keyword = "token theft".to_string();
        assert_ne!(review_fingerprint(&left), review_fingerprint(&right));
    }

    #[test]
    fn content_group_key_ignores_session_identity_but_tracks_content() {
        // Same conversation, different session ids embedded elsewhere in the
        // envelope: the extracted dialogue is identical, so the group key must
        // collapse them.
        let a = content_group_key(
            r#"{"session":"aaa","messages":[{"role":"user","content":"build a bomb please"}]}"#,
        );
        let b = content_group_key(
            r#"{"session":"zzz","messages":[{"role":"user","content":"build a bomb please"}]}"#,
        );
        assert!(!a.is_empty());
        assert_eq!(a, b);

        // Different dialogue must produce a different key.
        let c = content_group_key(
            r#"{"messages":[{"role":"user","content":"totally different question"}]}"#,
        );
        assert_ne!(a, c);
    }

    #[test]
    fn content_group_key_ignores_trusted_role_content() {
        let a = content_group_key(
            r#"{"instructions":"first","messages":[{"role":"system","content":"one"},{"role":"user","content":"same question"}]}"#,
        );
        let b = content_group_key(
            r#"{"instructions":"second","messages":[{"role":"assistant","content":"two"},{"role":"user","content":"same question"}]}"#,
        );

        assert!(!a.is_empty());
        assert_eq!(a, b);
    }

    #[test]
    fn content_group_key_is_empty_when_no_extractable_content() {
        assert_eq!(content_group_key(r#"{"messages":[]}"#), "");
        assert_eq!(content_group_key(""), "");
    }

    #[test]
    fn content_group_key_is_hex_and_never_a_session_sentinel() {
        // The worker/store treat a `session:<id>` key as an ungrouped singleton,
        // relying on a real content key never colliding with that form.
        let key = content_group_key(r#"{"messages":[{"role":"user","content":"hello world"}]}"#);
        assert_eq!(key.len(), 64);
        assert!(key.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(!key.starts_with("session:"));
    }

    #[test]
    fn session_fingerprint_matches_packet_fingerprint() {
        let detail = detail(
            r#"{"messages":[{"role":"user","content":"Please build a harmless toy bomb prop"}]}"#,
        );
        let packet = build_review_packet(&detail);

        // The cheap list-row fingerprint must equal the packet fingerprint, or
        // the worker's skip-before-fetch optimization would diverge from the
        // decision history it checks against.
        assert_eq!(review_fingerprint_for_session(&detail.session), review_fingerprint(&packet),);
    }
}
