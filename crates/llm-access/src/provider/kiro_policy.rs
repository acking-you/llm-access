//! Model refusals are turn outcomes. Persistent bans belong to the moderation
//! gate.

pub(super) mod alternates;
pub(super) mod protection;

use std::{collections::HashSet, sync::Arc};

use llm_access_kiro::wire::MetadataEvent;
use parking_lot::Mutex;
use serde_json::{json, Value};

use super::{
    kiro_error::rebrand_kiro_for_user, usage_meta::capture_error_message, ProviderUsageMetadata,
};

pub(super) const KIRO_TURN_REFUSED: &str = "AWS Bedrock refused the model turn";

#[derive(Clone)]
pub(super) struct KiroTurnRefused;

// Only native attempts that are safe to reissue can advance the fallback graph
// on a refusal. A local permission error never sets this marker.
pub(super) struct KiroRefusalAttempt {
    pub id: String,
    pub attempts: Arc<Mutex<HashSet<String>>>,
}

pub(super) fn mark_kiro_turn_refused(
    meta: &mut ProviderUsageMetadata,
    attempt: Option<&KiroRefusalAttempt>,
) {
    meta.capture_error_class("kiro_upstream_refusal");
    capture_error_message(meta, KIRO_TURN_REFUSED);
    if let Some(attempt) = attempt {
        attempt.attempts.lock().insert(attempt.id.clone());
    }
}

pub(super) fn kiro_diagnostic_id(value: &str) -> Option<&str> {
    (!value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte)))
    .then_some(value)
}

fn refusal_preview(text: &str) -> String {
    // Refusal descriptions are free-form. Keep a short operator-only preview
    // with links, addresses and common credential values removed.
    let mut previous_secret_label = false;
    let preview = text[..text.floor_char_boundary(4096)]
        .split_whitespace()
        .map(|word| {
            let lower = word.to_ascii_lowercase();
            let trimmed = lower.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
            let redact = previous_secret_label
                || lower.contains("://")
                || lower.contains('@')
                || lower.contains("data:")
                || lower.contains("api_key=")
                || lower.contains("token=")
                || lower.contains("secret=")
                || lower.contains("password=")
                || lower.starts_with("sfk_")
                || lower.starts_with("sk-")
                || (word.is_ascii() && word.len() > 48);
            previous_secret_label =
                matches!(trimmed, "bearer" | "password" | "secret" | "token" | "api_key");
            if redact {
                "[redacted]"
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    let preview = rebrand_kiro_for_user(&preview);
    preview[..preview.floor_char_boundary(512)].to_owned()
}

/// Keep observations within the provider attempt, including a refused model
/// followed by a successful same-account model fallback.
pub(super) fn capture_kiro_refusal(
    meta: &mut ProviderUsageMetadata,
    metadata: &MetadataEvent,
    model: &str,
    downstream_started: bool,
) {
    let responses = metadata
        .stop_details
        .as_ref()
        .and_then(|details| details.responses_refusal.as_ref());
    let refusal = metadata.refusal();
    let refusal = refusal.as_ref();
    if responses.is_none() && refusal.is_none() {
        return;
    }
    let upstream_stop_reason = metadata.stop_reason.as_deref().and_then(kiro_diagnostic_id);
    let evidence = json!({
        "model": kiro_diagnostic_id(model),
        "upstream_request_id": meta.kiro_upstream_request_id,
        "response_id": responses.and_then(|value| value.response_id.as_deref()).and_then(kiro_diagnostic_id),
        "terminal_event": responses.and_then(|value| kiro_diagnostic_id(&value.terminal_event)),
        "incomplete_reason": responses.and_then(|value| value.incomplete_reason.as_deref()).and_then(kiro_diagnostic_id),
        "upstream_stop_reason": upstream_stop_reason,
        "category": refusal.and_then(|value| value.category.as_deref()).and_then(kiro_diagnostic_id),
        "message": responses.and_then(|value| value.text.as_deref())
            .or_else(|| refusal.and_then(|value| value.explanation.as_deref()))
            .map(refusal_preview).filter(|value| !value.is_empty()),
        "recommended_model": refusal.and_then(|value| value.recommended_model.as_deref()).and_then(kiro_diagnostic_id),
        "downstream_started": downstream_started,
        "upstream_refused": refusal.is_some(),
    });
    let mut diagnostics = meta
        .routing_diagnostics_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let events = diagnostics
        .as_object_mut()
        .expect("diagnostics object")
        .entry("kiro_refusals")
        .or_insert_with(|| json!([]))
        .as_array_mut()
        .expect("gateway-owned refusal diagnostics");
    if events.last() != Some(&evidence) && events.len() < 8 {
        events.push(evidence);
    }
    meta.routing_diagnostics_json = Some(diagnostics.to_string());
}
