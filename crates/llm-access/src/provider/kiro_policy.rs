//! Commit upstream-refusal bans only after the owning request has failed.

use std::{collections::BTreeMap, sync::Arc};

use llm_access_core::{
    moderation::normalize_moderation_text,
    store::{AuthenticatedKey, NewModerationBannedSession},
};
use llm_access_kiro::wire::RefusalDetails;
use parking_lot::Mutex;

use super::{kiro_error::rebrand_kiro_for_user, util::now_millis, ProviderUsageMetadata};
use crate::moderation::{
    derived_moderation_session_key, moderation_body_text, moderation_hit_key_parts,
    moderation_match_prefix_sha256, moderation_session_key, ModerationGate, ModerationPrecheck,
    MODERATION_PROVIDER_KIRO,
};

const KIRO_UPSTREAM_REFUSAL_POLICY_HASH_PREFIX: &str = "upstream-kiro-refusal-v1:";

#[derive(Default)]
pub(super) struct KiroRefusals {
    attempts: Mutex<BTreeMap<String, Option<PendingRefusal>>>,
}

struct PendingRefusal {
    gate: Arc<ModerationGate>,
    record: NewModerationBannedSession,
}

impl KiroRefusals {
    pub fn contains(&self, attempt_id: &str) -> bool {
        self.attempts.lock().contains_key(attempt_id)
    }

    /// Success and cancellation discard refusal evidence without banning.
    /// A failed request commits the evidence before its terminal error leaves
    /// the gateway, so a subsequent request sees the ban immediately.
    pub fn finish(&self, status: u16) -> Vec<String> {
        let attempts = std::mem::take(&mut *self.attempts.lock());
        if !(400..=599).contains(&status) || status == 499 {
            return Vec::new();
        }
        let mut committed = BTreeMap::new();
        for mut pending in attempts.into_values().flatten() {
            if committed.contains_key(&pending.record.session_key) {
                continue;
            }
            committed.insert(pending.record.session_key.clone(), pending.record.hit_key.clone());
            pending.record.banned_at_ms = now_millis();
            pending.gate.note_blocked_request();
            pending.gate.ban_session(pending.record);
        }
        committed.into_values().collect()
    }
}

pub(super) struct KiroRefusalAttempt {
    pub id: String,
    pub refusals: Arc<KiroRefusals>,
}

pub(super) struct KiroRefusalRecord<'a> {
    pub key: &'a AuthenticatedKey,
    pub session_id: Option<&'a str>,
    pub endpoint: &'a str,
    pub model: &'a str,
    pub meta: &'a mut ProviderUsageMetadata,
    pub request_body: &'a [u8],
    pub refusal: &'a RefusalDetails,
    pub attempt: Option<&'a KiroRefusalAttempt>,
}

pub(super) fn record_kiro_upstream_refusal(
    gate: &Arc<ModerationGate>,
    record: KiroRefusalRecord<'_>,
) -> Option<String> {
    let KiroRefusalRecord {
        key,
        session_id,
        endpoint,
        model,
        meta,
        request_body,
        refusal,
        attempt,
    } = record;
    if !gate.recording_enabled() {
        // Routing does not depend on whether moderation captures are enabled.
        if let Some(attempt) = attempt {
            attempt
                .refusals
                .attempts
                .lock()
                .insert(attempt.id.clone(), None);
        }
        return None;
    }
    let session_id = session_id.map(str::trim).filter(|value| !value.is_empty());
    let session_key = session_id
        .map(|session_id| moderation_session_key(MODERATION_PROVIDER_KIRO, &key.key_id, session_id))
        .unwrap_or_else(|| {
            derived_moderation_session_key(MODERATION_PROVIDER_KIRO, &key.key_id, request_body)
        });
    if let ModerationPrecheck::Blocked {
        review_id,
    } = gate.precheck(Some(&session_key))
    {
        meta.mark_session_blocked();
        return Some(review_id);
    }

    let category = refusal
        .category
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("refusal");
    let matched_keyword = normalize_moderation_text(&format!("upstream {category}"));
    let request_text = normalize_moderation_text(&moderation_body_text(request_body));
    let (normalized_text, match_start) = if request_text.is_empty() {
        (matched_keyword.clone(), 0)
    } else {
        let match_start = request_text.len() + 1;
        (format!("{request_text} {matched_keyword}"), match_start)
    };
    let match_end = match_start + matched_keyword.len();
    let hit_key = moderation_hit_key_parts(
        &session_key,
        &normalized_text,
        &matched_keyword,
        match_start,
        match_end,
    );
    let explanation = rebrand_kiro_for_user(
        refusal
            .explanation
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("AWS Bedrock refused the request"),
    );
    let recommended_model = refusal
        .recommended_model
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("");

    let record = NewModerationBannedSession {
        review_confirmed: false,
        hit_key: hit_key.clone(),
        session_key,
        provider: MODERATION_PROVIDER_KIRO.to_string(),
        key_id: key.key_id.clone(),
        key_name: key.key_name.clone(),
        session_id: session_id.unwrap_or_default().to_string(),
        matched_keyword,
        matched_categories: vec![category.to_string()],
        matched_context: format!(
            "AWS Bedrock refusal: {explanation}; recommended_model={recommended_model}"
        ),
        match_start: match_start.min(i64::MAX as usize) as i64,
        match_end: match_end.min(i64::MAX as usize) as i64,
        match_prefix_sha256: moderation_match_prefix_sha256(&normalized_text, match_start),
        keyword_set_hash: format!("{KIRO_UPSTREAM_REFUSAL_POLICY_HASH_PREFIX}{category}"),
        endpoint: endpoint.to_string(),
        model: model.to_string(),
        client_ip: meta.client_ip.clone(),
        request_headers_json: meta.request_headers_json.clone(),
        request_body_json: moderation_body_text(request_body),
        banned_at_ms: now_millis(),
    };
    if let Some(attempt) = attempt {
        attempt.refusals.attempts.lock().insert(
            attempt.id.clone(),
            Some(PendingRefusal {
                gate: gate.clone(),
                record,
            }),
        );
    } else {
        gate.note_blocked_request();
        gate.ban_session(record);
        meta.mark_session_blocked();
    }
    Some(hit_key)
}

pub(super) fn kiro_refusal_message(refusal: &RefusalDetails, review_id: Option<&str>) -> String {
    let mut message = refusal
        .explanation
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("AWS Bedrock refused the request")
        .to_string();
    if let Some(model) = refusal
        .recommended_model
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        message.push_str(&format!(" Recommended model: {model}."));
    }
    if let Some(review_id) = review_id {
        message.push_str(&format!(" Moderation review id: {review_id}."));
    }
    rebrand_kiro_for_user(&message)
}
