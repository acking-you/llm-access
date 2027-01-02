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
        types::{Message, MessagesRequest},
    },
    scheduler::refusals::{Book, History, Hold, Reason, Sample},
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

pub(in crate::provider) struct HistoryHit {
    pub(in crate::provider) hold: Hold,
    pub(in crate::provider) matched: usize,
    pub(in crate::provider) source: &'static str,
}

impl Fingerprint {
    fn message(&mut self, message: &Message, legacy: bool) -> serde_json::Result<()> {
        serde_json::to_writer(&mut *self, &message.role)?;
        let content = &message.content;
        if let Some(text) = llm_access_handoff::plain_text(content).filter(|_| !legacy) {
            serde_json::to_writer(&mut *self, text)?;
        } else if let Some(blocks) = content.as_array() {
            self.0.update(b"[");
            for block in blocks {
                if let Some(object) = block.as_object() {
                    self.0.update(b"{");
                    for (key, value) in object {
                        if (key == "cache_control"
                            && (legacy || llm_access_handoff::ephemeral_marker(value)))
                            || (key == "signature" && block["type"] == "thinking")
                        {
                            continue;
                        }
                        serde_json::to_writer(&mut *self, key)?;
                        self.0.update(b":");
                        serde_json::to_writer(&mut *self, value)?;
                        self.0.update(b",");
                    }
                    self.0.update(b"}");
                } else {
                    serde_json::to_writer(&mut *self, block)?;
                }
                self.0.update(b",");
            }
            self.0.update(b"]");
        } else {
            serde_json::to_writer(&mut *self, content)?;
        }
        self.0.update(b"\n");
        Ok(())
    }

    fn history(&self, owner: &str, length: usize) -> History {
        History {
            owner: owner.to_owned(),
            length,
            digest: format!("{:x}", self.0.clone().finalize()),
        }
    }
}

/// Prefer the immutable pre-pruning history. A later screenshot can displace
/// several older ones. The post-pruning body is only a compatibility lookup
/// for older holds and for a text-only turn before the first image arrived.
fn match_history(
    book: &Book,
    owner: String,
    scoped: bool,
    messages: &[Message],
) -> serde_json::Result<(History, Option<HistoryHit>)> {
    let total = messages.len();
    let checkpoints: Vec<_> = book
        .prefix_lengths(&owner, total.saturating_add(1))
        .into_iter()
        .filter(|&n| scoped || n != 1 || n == total)
        .collect();
    let original = |n| {
        let proof = request_usage::original_prefix(total, n)?;
        let mut digest = Sha256::new();
        digest.update(b"kiro-refusal-images-v1\0");
        digest.update(owner.as_bytes());
        digest.update(proof);
        Some(History {
            owner: owner.clone(),
            length: n,
            digest: format!("{:x}", digest.finalize()),
        })
    };
    let full = original(total);
    if let Some(history) = full.as_ref() {
        for &n in &checkpoints {
            if let Some(hold) = original(n).and_then(|h| book.history(&h)) {
                return Ok((
                    history.clone(),
                    Some(HistoryHit {
                        hold,
                        matched: n,
                        source: "original_images",
                    }),
                ));
            }
        }
        if checkpoints.is_empty() {
            return Ok((history.clone(), None));
        }
    }
    let end = if full.is_some() { checkpoints.last().copied().unwrap_or_default() } else { total };
    let mut fingerprint = Fingerprint(Sha256::new());
    fingerprint.0.update(owner.as_bytes());
    let mut hit = None;
    for (i, message) in messages.iter().take(end).enumerate() {
        fingerprint.message(message, false)?;
        let n = i + 1;
        if hit.is_none() && (n == total || checkpoints.binary_search(&n).is_ok()) {
            hit = book
                .history(&fingerprint.history(&owner, n))
                .map(|hold| HistoryHit {
                    hold,
                    matched: n,
                    source: "normalized",
                });
        }
    }
    // Only during an active protection window, check the previous wire
    // encoding too. Never refresh a hold or store two copies of a message.
    if hit.is_none() && !checkpoints.is_empty() {
        let mut old = Fingerprint(Sha256::new());
        old.0.update(owner.as_bytes());
        for (i, message) in messages
            .iter()
            .take(*checkpoints.last().unwrap_or(&0))
            .enumerate()
        {
            old.message(message, true)?;
            let n = i + 1;
            if checkpoints.binary_search(&n).is_ok() {
                if let Some(hold) = book.history(&old.history(&owner, n)) {
                    hit = Some(HistoryHit {
                        hold,
                        matched: n,
                        source: "legacy",
                    });
                    break;
                }
            }
        }
    }
    Ok((full.unwrap_or_else(|| fingerprint.history(&owner, total)), hit))
}

#[derive(Debug)]
pub(in crate::provider) struct Turn {
    history: History,
    scoped: bool,
    shape: request_usage::RefusalShape,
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
    ) -> anyhow::Result<(Arc<Self>, Option<HistoryHit>)> {
        let scope = match &session.session_tracking.source {
            SessionIdSource::GeneratedFallback(_) | SessionIdSource::RecoveredAnchor(_) => "",
            _ => session.conversation_id.as_str(),
        };
        let owner = scoped_hash(&["kiro-refusal-v1", &key.key_id, scope]);
        let (history, hit) = match_history(book, owner, !scope.is_empty(), &payload.messages)?;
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
                scoped: !scope.is_empty(),
                shape: request_usage::refusal_shape(),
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
    let responses = metadata
        .stop_details
        .as_ref()
        .and_then(|d| d.responses_refusal.as_ref())
        .and_then(|r| r.text.as_deref());
    // Both protocols can supply details for one refusal. An empty or generic
    // detail must not shadow a more specific upstream restriction.
    let mut reason = Reason::ContentFilter;
    for explanation in [responses, refusal.explanation.as_deref()]
        .into_iter()
        .flatten()
    {
        let message = explanation[..explanation.floor_char_boundary(1024)]
            .split_ascii_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_lowercase();
        if message.contains("temporarily restricted due to excessive content refusals") {
            return Some(Reason::ExcessiveRefusals);
        }
        if message.contains("access to this model is restricted") {
            reason = Reason::ModelRestricted;
        } else if reason == Reason::ContentFilter
            && message.contains("selected model cannot continue this conversation")
        {
            reason = Reason::Conversation;
        }
    }
    Some(reason)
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
        until_ms: now.saturating_add(reason.window_ms()),
        scope: if meta.kiro_classifier_request { "decision" } else { "inference" }.into(),
        messages: turn.map_or(0, |t| t.history.length),
        input_kind: turn.map_or("internal", |t| t.current).into(),
        tool_results: turn.map_or(0, |t| t.results),
        tool_errors: turn.map_or(0, |t| t.errors),
        history_tag: turn.map(|t| t.history.digest.chars().take(16).collect()),
        session_tag: turn
            .filter(|t| t.scoped)
            .map(|t| t.history.owner.chars().take(16).collect()),
        tool_signature: turn.and_then(|t| t.shape.tool_signature.clone()),
        tool_count: turn.and_then(|t| t.shape.tool_count),
        input_images: turn.and_then(|t| t.shape.input_images),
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
            "sample":sample,"saved":saved,"user_excerpt":excerpt,"window_ms":reason.window_ms(),
            "action":"account_cooldown"
        }})
        .to_string(),
    );
}

#[cfg(test)]
mod tests {
    use llm_access_kiro::scheduler::KiroRequestScheduler;

    use super::*;
    use crate::provider::request_usage::{RequestUsage, CURRENT};

    async fn record(book: &Book, h: History) {
        let t = now_millis();
        let sample = Sample {
            reason: Reason::Conversation,
            account_name: "one".into(),
            model: "test".into(),
            key_name: None,
            usage_id: Some("test-usage".into()),
            observed_at_ms: t,
            until_ms: t + Reason::Conversation.window_ms(),
            scope: "inference".into(),
            messages: h.length,
            input_kind: "text".into(),
            tool_results: 0,
            tool_errors: 0,
            downstream_started: false,
            fallback_eligible: true,
            history_tag: None,
            session_tag: None,
            tool_signature: None,
            tool_count: None,
            input_images: None,
        };
        assert!(book.record("account", Some(h), sample).await);
    }
    fn refusal(explanation: &str) -> MetadataEvent {
        serde_json::from_value(json!({
            "stopReason":"REFUSAL",
            "stopDetails":{"refusal":{"category":"content_filter","explanation":explanation}}
        }))
        .expect("structured refusal")
    }

    #[tokio::test]
    async fn excessive_refusal_protects_all_routes_for_a_day_and_reports_the_deadline() {
        let root = tempfile::tempdir().expect("isolated refusal book");
        let path = root.path().canonicalize().expect("private directory");
        let scheduler = KiroRequestScheduler::new();
        scheduler.refusals.open(path.clone()).await.expect("book");
        let route = crate::provider::tests::static_kiro_route();
        let id = &route.routing_identity;
        let mut meta = ProviderUsageMetadata::synthetic_request("POST", "/test");
        let text = "Your access to this model has been temporarily restricted due to excessive \
                    content refusals.";
        observe(&scheduler.refusals, &mut meta, &route, "test", &refusal(text), false, None).await;
        let diagnostics: Value =
            serde_json::from_str(meta.routing_diagnostics_json.as_deref().expect("guard"))
                .expect("diagnostics");
        let guard = &diagnostics["kiro_refusal_guard"];
        assert_eq!(guard["window_ms"], 86_400_000);
        assert_eq!(guard["sample"]["reason"], "excessive_refusals");
        let before = scheduler.refusals.account(id).expect("hold");
        assert_eq!(guard["sample"]["until_ms"], before.until_ms);
        // A later generic refusal on another in-flight request cannot shorten
        // it.
        let mut other = ProviderUsageMetadata::synthetic_request("POST", "/test");
        observe(
            &scheduler.refusals,
            &mut other,
            &route,
            "other",
            &refusal("content filtered"),
            true,
            None,
        )
        .await;
        let restored = KiroRequestScheduler::new();
        restored.refusals.open(path).await.expect("reopen");
        for s in [scheduler, restored] {
            let h = s.refusals.account(id).expect("active");
            assert_eq!(h.until_ms, before.until_ms);
            assert!(h.remaining().as_secs() > 23 * 3600);
            assert!(s
                .try_acquire_for_session(id, 5, 0, std::time::Instant::now(), None)
                .is_err());
            assert!(s
                .try_acquire_for_session(id, 5, 0, std::time::Instant::now(), Some("another"))
                .is_err());
            assert!(s
                .try_acquire_for_session("independent", 5, 0, std::time::Instant::now(), None)
                .is_ok());
            let page = s.refusals.page().await.expect("snapshot");
            assert_eq!(
                (page.active_accounts, page.active_excessive_accounts, page.total),
                (1, 1, 2)
            );
            assert_eq!(page.excessive_refusals_window_ms, 86_400_000);
            for sample in page.samples {
                assert_eq!(sample.until_ms - sample.observed_at_ms, sample.reason.window_ms());
            }
        }
    }

    #[tokio::test]
    async fn excessive_refusal_migrates_only_the_remaining_day_once() {
        let root = tempfile::tempdir().expect("isolated refusal book");
        let path = root.path().canonicalize().expect("private directory");
        let book = KiroRequestScheduler::new().refusals.clone();
        book.open(path.clone()).await.expect("open");
        let now = now_millis();
        let hour = Reason::Conversation.window_ms();
        let key = History {
            owner: "principal".into(),
            length: 3,
            digest: "history".into(),
        };
        // Seed the previous wire format, including an already expired one-hour
        // hold.
        for (id, age, reason) in [
            ("recent", 2, Reason::ExcessiveRefusals),
            ("old", 25, Reason::ExcessiveRefusals),
            ("generic", 2, Reason::ModelRestricted),
        ] {
            let seen = now - age * hour;
            let sample: Sample = serde_json::from_value(json!({
                "reason":reason, "account_name":id, "model":"test", "observed_at_ms":seen,
                "until_ms":seen + hour, "scope":"inference","messages":3,"input_kind":"text",
                "tool_results":0,"tool_errors":0,"downstream_started":false,"fallback_eligible":true
            }))
            .expect("legacy sample");
            assert!(
                book.record(id, (id == "recent").then(|| key.clone()), sample)
                    .await
            );
        }
        drop(book);
        for _ in 0..2 {
            let restored = KiroRequestScheduler::new().refusals.clone();
            restored.open(path.clone()).await.expect("restore");
            let hold = restored.account("recent").expect("migrated cooldown");
            assert_eq!(hold.until_ms, now + 22 * hour);
            assert!(hold.remaining().as_secs() > 21 * 3600);
            assert_eq!(restored.history(&key).expect("history").until_ms, hold.until_ms);
            assert!(restored.account("old").is_none());
            assert!(restored.account("generic").is_none());
            let page = restored.page().await.expect("snapshot");
            assert_eq!((page.total, page.active_accounts, page.active_histories), (3, 1, 1));
            let row = page
                .samples
                .iter()
                .find(|s| s.account_name == "recent")
                .expect("sample");
            assert_eq!(row.until_ms, hold.until_ms);
        }
    }

    #[test]
    fn excessive_refusal_requires_an_explicit_upstream_signal() {
        for explanation in [
            "content filtered",
            "access to this model is restricted",
            "The selected model cannot continue this conversation",
        ] {
            assert_eq!(classify(&refusal(explanation)).map(Reason::window_ms), Some(3_600_000));
        }
        let x = "Temporarily restricted due to excessive  content refusals.";
        for (generate, responses) in [("refused", x), (x, "access to this model is restricted")] {
            let metadata: MetadataEvent = serde_json::from_value(json!({"stopDetails":{
                "refusal":{"explanation":generate},
                "responsesRefusal":{"terminalEvent":"response.incomplete","text":responses}
            }}))
            .expect("response metadata");
            assert_eq!(classify(&metadata), Some(Reason::ExcessiveRefusals));
        }
        let unverified: MetadataEvent =
            serde_json::from_value(json!({"stopReason":"end_turn","stopDetails":{
                "responsesRefusal":{"terminalEvent":"response.completed","text":x}
            }}))
            .expect("not a refusal");
        assert_eq!(classify(&unverified), None);
    }

    fn match_turn(
        book: &Book,
        v: &Value,
        owner: &str,
        scoped: bool,
    ) -> (History, Option<HistoryHit>) {
        let msgs: Vec<Message> = serde_json::from_value(v["messages"].clone()).expect("messages");
        match_history(book, owner.into(), scoped, &msgs).expect("hash")
    }
    fn context() -> Arc<RequestUsage> {
        RequestUsage::new(axum::http::Method::POST, axum::http::Uri::from_static("/v1/messages"))
    }
    #[tokio::test]
    async fn refusal_prefix_survives_a_rolling_window_restart_and_text_block_changes() {
        let temp = tempfile::tempdir().expect("isolated db");
        let book = KiroRequestScheduler::new().refusals.clone();
        book.open(
            temp.path()
                .canonicalize()
                .expect("real temporary directory"),
        )
        .await
        .expect("open");
        let image = json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"original"}});
        let mut early = vec![json!({"type":"text","text":"compare"})];
        early.extend(vec![image.clone(); 10]);
        let mut body = json!({"messages":[{"role":"user","content":early},
            {"role":"assistant","content":"ready"},
            {"role":"user","content":[{"type":"text","text":"same","cache_control":{"type":"ephemeral"}}]}]});
        CURRENT
            .scope(context(), async {
                request_usage::remember_image_history(
                    llm_access_handoff::ImageHistory::capture(&body).expect("capture"),
                );
                let (h, hit) = match_turn(&book, &body, "owner", true);
                assert!(hit.is_none());
                record(&book, h).await;
            })
            .await;
        drop(book);
        let book = KiroRequestScheduler::new().refusals.clone();
        book.open(
            temp.path()
                .canonicalize()
                .expect("real temporary directory"),
        )
        .await
        .expect("reopen");
        body["messages"][2]["content"] = json!("same");
        body["messages"].as_array_mut().expect("messages").extend([
            json!({"role":"assistant","content":[{"type":"tool_use","name":"view","id":"t","input":{}}]}),
            json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[image]}]}),
            json!({"role":"assistant","content":"reply"}),
            json!({"role":"user","content":"next"}),
        ]);
        for changed in [true, false] {
            let mut copy = body.clone();
            if changed {
                copy["messages"][0]["content"][1]["source"]["data"] = json!("different");
            }
            CURRENT
                .scope(context(), async {
                    let report = llm_access_kiro::anthropic::image_pruning::prune_with_original(
                        &mut copy,
                        500,
                        100000,
                        |raw| {
                            request_usage::remember_image_history(
                                llm_access_handoff::ImageHistory::capture(raw).expect("capture"),
                            )
                        },
                    );
                    assert_eq!(report.removed_images, 1);
                    assert!(match_turn(&book, &copy, "other", true).1.is_none());
                    let (_, hit) = match_turn(&book, &copy, "owner", true);
                    assert_eq!(
                        hit.map(|h| (h.matched, h.source)),
                        (!changed).then_some((3, "original_images"))
                    );
                })
                .await;
        }
        assert!(book.account("account").is_some());
    }
    #[tokio::test]
    async fn refusal_prefix_keeps_arguments_results_and_anonymous_openings_isolated() {
        let temp = tempfile::tempdir().expect("isolated db");
        let book = KiroRequestScheduler::new().refusals.clone();
        book.open(
            temp.path()
                .canonicalize()
                .expect("real temporary directory"),
        )
        .await
        .expect("open");
        let mut body = json!({"messages":[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral"}}]}]});
        record(&book, match_turn(&book, &body, "owner", false).0).await;
        body["messages"][0]["content"] = json!("hello");
        assert!(match_turn(&book, &body, "owner", false).1.is_some());
        body["messages"].as_array_mut().expect("messages").extend([
            json!({"role":"assistant","content":[{"type":"tool_use","id":"t","name":"search","input":{"cache_control":"data"}}]}),
            json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"ready"}]}),
        ]);
        let (h, prior) = match_turn(&book, &body, "owner", false);
        assert!(prior.is_none());
        record(&book, h).await;
        body["messages"][2]["content"][0]["cache_control"] = json!({"type":"ephemeral","ttl":"5m"});
        assert_eq!(
            match_turn(&book, &body, "owner", false).1.map(|h| h.source),
            Some("normalized")
        );
        for (p, v) in [
            ("/messages/1/content/0/input/cache_control", json!("changed")),
            ("/messages/2/content/0/content", json!("changed")),
            ("/messages/2/content/0/tool_use_id", json!("other")),
        ] {
            let mut wire = body.clone();
            *wire.pointer_mut(p).expect("path") = v;
            assert!(match_turn(&book, &wire, "owner", false).1.is_none());
        }
    }
}
