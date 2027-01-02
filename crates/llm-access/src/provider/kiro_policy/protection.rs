//! Local protection is independent of moderation. Neither a keyword hit, a
//! plain-text model answer nor a gateway 403 can enter this path.
use std::{
    collections::HashSet,
    io::{self, Write},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use llm_access_core::store::{AuthenticatedKey, ProviderKiroRoute};
use llm_access_kiro::{
    anthropic::{
        converter::{current_user_message_range, ResolvedConversationId, SessionIdSource},
        types::MessagesRequest,
    },
    scheduler::refusals::{Book, History, Hold, Reason, Sample, WINDOW_MS},
    wire::MetadataEvent,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::provider::{
    kiro_session_affinity::scoped_hash, request_usage, usage_meta::merge_routing_diagnostics_json,
    util::now_millis, ProviderUsageMetadata,
};

// Only the immediately preceding assistant batch can authorize client results.
// No pending, duplicate, unknown or server tool IDs are replayable.
pub(in crate::provider) fn transferable(payload: &MessagesRequest) -> bool {
    let Ok(range) = current_user_message_range(&payload.messages) else { return false };
    let mut results = HashSet::new();
    for msg in &payload.messages[range.clone()] {
        for block in msg.content.as_array().into_iter().flatten() {
            match block["type"].as_str() {
                Some("tool_result") => {
                    let Some(id) = block["tool_use_id"]
                        .as_str()
                        .filter(|id| !id.trim().is_empty())
                    else {
                        return false;
                    };
                    if !results.insert(id) || block.get("content").is_none_or(Value::is_null) {
                        return false;
                    }
                },
                Some("text" | "image" | "document") => {},
                Some(t) if t.ends_with("_tool_result") || t == "tool_use" => return false,
                _ => {},
            }
        }
    }
    let Some(assistant) = range
        .start
        .checked_sub(1)
        .and_then(|i| payload.messages.get(i))
        .filter(|m| m.role == "assistant")
    else {
        return results.is_empty();
    };
    for block in assistant.content.as_array().into_iter().flatten() {
        match block["type"].as_str() {
            Some("tool_use") => {
                let Some(id) = block["id"].as_str() else { return false };
                if !results.remove(id)
                    || block["name"].as_str().is_none_or(|s| s.is_empty())
                    || !block["input"].is_object()
                {
                    return false;
                }
            },
            Some("server_tool_use") => return false,
            _ => {},
        }
    }
    results.is_empty()
}

struct Fingerprint(Sha256);
impl Write for Fingerprint {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub(in crate::provider) struct Turn {
    history: History,
    key_name: String,
    usage_id: Option<String>,
    current: &'static str,
    results: usize,
    errors: usize,
    eligible: bool,
    observed: AtomicBool,
}

impl Turn {
    /// Stream each message into one digest. Snapshot only lengths at which
    /// this owner already has a refusal. Model aliases, transport metadata,
    /// account selection and automatic compaction are not part of the key.
    pub(in crate::provider) fn prepare(
        book: &Book,
        key: &AuthenticatedKey,
        session: &ResolvedConversationId,
        payload: &MessagesRequest,
        eligible: bool,
    ) -> anyhow::Result<(Arc<Self>, Option<Hold>)> {
        let scope = match &session.session_tracking.source {
            SessionIdSource::GeneratedFallback(_) | SessionIdSource::RecoveredAnchor(_) => "",
            _ => session.conversation_id.as_str(),
        };
        let owner = scoped_hash(&["kiro-refusal-v1", &key.key_id, scope]);
        let mut checkpoints = book
            .prefix_lengths(&owner, payload.messages.len())
            .into_iter()
            .peekable();
        let mut fingerprint = Fingerprint(Sha256::new());
        fingerprint.0.update(owner.as_bytes());
        let mut hit = None;
        for (index, message) in payload.messages.iter().enumerate() {
            // Exclude only transient cache controls and provider signatures,
            // never tool inputs, IDs, results, roles, or error flags.
            serde_json::to_writer(&mut fingerprint, &message.role)?;
            if let Some(blocks) = message.content.as_array() {
                fingerprint.0.update(b"[");
                for block in blocks {
                    if let Some(object) = block.as_object() {
                        fingerprint.0.update(b"{");
                        for (key, value) in object {
                            if key == "cache_control"
                                || (key == "signature" && block["type"] == "thinking")
                            {
                                continue;
                            }
                            serde_json::to_writer(&mut fingerprint, key)?;
                            fingerprint.0.update(b":");
                            serde_json::to_writer(&mut fingerprint, value)?;
                            fingerprint.0.update(b",");
                        }
                        fingerprint.0.update(b"}");
                    } else {
                        serde_json::to_writer(&mut fingerprint, block)?;
                    }
                    fingerprint.0.update(b",");
                }
                fingerprint.0.update(b"]");
            } else {
                serde_json::to_writer(&mut fingerprint, &message.content)?;
            }
            fingerprint.0.update(b"\n");
            if checkpoints.next_if_eq(&(index + 1)).is_some()
                && (index != 0 || !scope.is_empty())
                && hit.is_none()
            {
                hit = book.history(&History {
                    owner: owner.clone(),
                    length: index + 1,
                    digest: format!("{:x}", fingerprint.0.clone().finalize()),
                });
            }
        }
        let history = History {
            owner,
            length: payload.messages.len(),
            digest: format!("{:x}", fingerprint.0.finalize()),
        };
        let hit = hit.or_else(|| book.history(&history));
        let (mut results, mut errors, mut text) = (0, 0, false);
        if let Ok(range) = current_user_message_range(&payload.messages) {
            for m in &payload.messages[range] {
                text |= m.content.as_str().is_some_and(|v| !v.trim().is_empty());
                for block in m.content.as_array().into_iter().flatten() {
                    if block["type"] == "tool_result" {
                        results += 1;
                        errors += usize::from(block["is_error"] == true);
                    }
                    text |= block["type"] == "text";
                }
            }
        }
        let current = match (results > 0, text) {
            (true, true) => "mixed",
            (true, false) => "tool_result",
            (false, true) => "text",
            _ => "other",
        };
        Ok((
            Arc::new(Self {
                history,
                key_name: key.key_name.clone(),
                usage_id: request_usage::Receipts::capture().map(|r| r.owner),
                current,
                results,
                errors,
                eligible,
                observed: false.into(),
            }),
            hit,
        ))
    }

    pub(in crate::provider) fn active(&self, book: &Book) -> bool {
        book.history(&self.history).is_some()
    }
}

fn classify(metadata: &MetadataEvent) -> Option<Reason> {
    let refusal = metadata.refusal()?;
    let explanation = metadata
        .stop_details
        .as_ref()
        .and_then(|d| d.responses_refusal.as_ref())
        .and_then(|r| r.text.as_deref())
        .or(refusal.explanation.as_deref())
        .unwrap_or_default();
    let message = explanation[..explanation.floor_char_boundary(1024)]
        .trim()
        .to_ascii_lowercase();
    Some(if message.contains("temporarily restricted due to excessive content refusals") {
        Reason::ExcessiveRefusals
    } else if message.contains("access to this model is restricted") {
        Reason::ModelRestricted
    } else if message.contains("selected model cannot continue this conversation") {
        Reason::Conversation
    } else {
        Reason::ContentFilter
    })
}

/// Keep just a short private sample of user prose, never system messages,
/// reasoning, files, tool input/output or credential-like material.
fn preview(body: &[u8]) -> Option<String> {
    let payload: MessagesRequest = serde_json::from_slice(body).ok()?;
    let mut words = payload
        .messages
        .iter()
        .rev()
        .filter(|m| m.role == "user")
        .take(8)
        .filter_map(|m| {
            m.content.as_str().or_else(|| {
                m.content.as_array()?.iter().rev().find_map(|b| {
                    if b["type"] == "text" {
                        b["text"].as_str()
                    } else {
                        None
                    }
                })
            })
        });
    let raw = words
        .find(|s| !s.trim().is_empty() && !s.trim_start().starts_with('<'))?
        .trim();
    let text = &raw[..raw.floor_char_boundary(768)];
    let lower = text.to_ascii_lowercase();
    if [
        "password",
        "passwd",
        "key=",
        "api_key",
        "api-key",
        "token",
        "secret",
        "credential",
        "bearer",
        "cookie",
        "private key",
        "authorization",
        "sk-",
        "sfk_",
        "密钥",
        "密码",
        "口令",
        "令牌",
        "```",
        "<system",
        "data:",
        "ssh-",
    ]
    .iter()
    .any(|w| lower.contains(w))
    {
        return None;
    }
    Some(
        text.split_whitespace()
            .take(90)
            .map(|word| {
                if word.contains(['@', '/', '\\'])
                    || word.as_bytes().windows(20).any(|s| {
                        s.iter()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(*c, b'_' | b'-'))
                    })
                    || word
                        .as_bytes()
                        .windows(8)
                        .any(|s| s.iter().all(u8::is_ascii_digit))
                {
                    "[已隐去]"
                } else {
                    word
                }
            })
            .collect::<Vec<_>>()
            .join(" "),
    )
}

pub(in crate::provider) async fn observe(
    book: &Book,
    meta: &mut ProviderUsageMetadata,
    route: &ProviderKiroRoute,
    model: &str,
    metadata: &MetadataEvent,
    started: bool,
    body: Option<&[u8]>,
) {
    if !book.enabled {
        return;
    }
    let Some(reason) = classify(metadata) else { return };
    let turn = meta.kiro_refusal_turn.as_deref();
    if turn.is_some_and(|t| t.observed.swap(true, Ordering::AcqRel)) {
        return;
    }
    let now = now_millis();
    let sample = Sample {
        reason,
        account_name: route.account_name.clone(),
        model: super::kiro_diagnostic_id(model)
            .unwrap_or("unknown")
            .to_owned(),
        key_name: turn.map(|t| t.key_name.clone()),
        usage_id: turn
            .and_then(|t| t.usage_id.clone())
            .or_else(|| request_usage::Receipts::capture().map(|r| r.owner)),
        observed_at_ms: now,
        until_ms: now + WINDOW_MS,
        scope: if meta.kiro_classifier_request { "decision" } else { "inference" }.into(),
        messages: turn.map_or(0, |t| t.history.length),
        input_kind: turn.map_or("internal", |t| t.current).into(),
        tool_results: turn.map_or(0, |t| t.results),
        tool_errors: turn.map_or(0, |t| t.errors),
        history_tag: turn.map(|t| t.history.digest.chars().take(16).collect()),
        downstream_started: started,
        fallback_eligible: !started && turn.is_some_and(|t| t.eligible),
    };
    let saved = book
        .record(&route.routing_identity, turn.map(|t| t.history.clone()), sample.clone())
        .await;
    let excerpt = body
        .filter(|_| turn.is_some() && !meta.kiro_classifier_request)
        .and_then(preview);
    merge_routing_diagnostics_json(
        meta,
        &json!({"kiro_refusal_guard":{
            "sample":sample,"saved":saved,"user_excerpt":excerpt,"window_ms":WINDOW_MS,
            "action":"account_cooldown"
        }})
        .to_string(),
    );
}
