//! Batch worker that reviews banned moderation sessions with an AI model.

use std::sync::Arc;

use anyhow::Context;
use llm_access_core::store::{
    AdminModerationBannedSessionPageQuery, AdminModerationStore, AdminPageRequest,
    ModerationBannedSession, MODERATION_SESSION_STATUS_BANNED,
    MODERATION_UPSTREAM_POLICY_HASH_PREFIX,
};
use llm_access_store::postgres::PostgresControlRepository;
use serde_json::json;

use crate::{
    actions::{is_admin_not_found_error, AdminClient},
    config::{ModelProfile, RunRequest},
    db::{AiReviewStore, NewReviewItem, ReviewRun, RunCounter},
    hard_policy::automatic_unban_veto_reason,
    model::{
        AiReviewModel, ModelRespondedWithoutAction, ModelReviewCompletion, ReviewToolContext,
        MODEL_PROFILE_COMPLETION_PROBE_PROMPT,
    },
    packet::{
        build_context_retry_packet_from_packet, build_review_packet,
        review_fingerprint_for_session, ReviewPacket,
    },
    prompt::{
        build_review_prompt, ReviewDecision, ReviewDecisionKind, PROMPT_SLOT_PROBE,
        PROMPT_SLOT_SYSTEM, PROMPT_SLOT_USER_TEMPLATE, REVIEW_SYSTEM_DEFAULT,
        REVIEW_USER_TEMPLATE_DEFAULT,
    },
};

/// The prompts resolved once per run (DB content or built-in defaults).
struct RunPrompts {
    system: String,
    user_template: String,
}

/// Give up auto-reviewing a fingerprint after this many failed attempts; it
/// then stays banned (the safe state) until an operator forces a
/// `rerun_reviewed` run.
const MAX_REVIEW_ATTEMPTS: i64 = 5;
/// Base backoff before retrying a failed fingerprint; doubles per failure.
const RETRY_BACKOFF_BASE_MS: i64 = 60_000;
/// Upper bound on the retry backoff.
const RETRY_BACKOFF_CAP_MS: i64 = 3_600_000;
/// Banned-session page size for the actionable-candidate scan.
const SCAN_PAGE_SIZE: usize = 200;
/// Max pages scanned per batch. Bounds per-tick work while still letting the
/// scan page past a decided/kept backlog to reach older un-reviewed hits.
const MAX_SCAN_PAGES: usize = 10;

fn is_upstream_policy_ban(session: &ModerationBannedSession) -> bool {
    session
        .keyword_set_hash
        .starts_with(MODERATION_UPSTREAM_POLICY_HASH_PREFIX)
}

/// Which member statuses the legacy per-session fallback touches, mirroring the
/// `review_moderation_content_group` UPDATE WHERE clause in
/// `crates/llm-access-store/src/postgres/moderation.rs`:
/// `(status = 'banned' OR ($2 = 'banned' AND $6::bigint IS NULL))`.
///
/// Only a manual re-ban (banned, with no representative exclusion) may restore
/// already-unbanned members, so it returns `"all"`; every other case touches
/// only still-banned siblings (`"banned"`). Keep this in lockstep with that SQL
/// — collapsing it to always-`"banned"` would silently break manual group
/// re-ban parity in the legacy path.
pub(crate) fn fallback_group_member_status(
    banned: bool,
    exclude_session_id: Option<i64>,
) -> &'static str {
    if banned && exclude_session_id.is_none() {
        "all"
    } else {
        MODERATION_SESSION_STATUS_BANNED
    }
}

/// Apply a group decision to each member via per-session `review_session` calls
/// — the legacy fallback used when the gateway predates the atomic
/// content-group endpoint. Best-effort: a single flaky member is logged and
/// skipped rather than aborting the whole fan-out (the primary SQL path is
/// atomic; this one is not, so one transient error must not fail an
/// already-applied representative decision). Returns the number of members
/// actually updated.
pub(crate) async fn fan_out_group_per_session(
    store: &AiReviewStore,
    admin_client: &AdminClient,
    content_group_key: &str,
    banned: bool,
    note: Option<&str>,
    exclude_session_id: Option<i64>,
) -> anyhow::Result<u64> {
    let status = fallback_group_member_status(banned, exclude_session_id);
    let member_ids = store
        .content_group_session_ids(content_group_key, status, exclude_session_id)
        .await?;
    let mut updated = 0u64;
    for id in &member_ids {
        match admin_client.review_session(*id, banned, note).await {
            Ok(()) => updated += 1,
            Err(err) => tracing::warn!(
                "legacy group fallback: review_session({id}) failed (continuing): {err:#}"
            ),
        }
    }
    Ok(updated)
}

/// Common identity fields (`hit_key` / `session_id` / `keyword`) shared by
/// every per-session AI-review event, with `extra`'s object keys merged on top.
/// Keeps the five event payloads from drifting on the common fields.
fn session_event_payload(
    candidate: &ReviewCandidate,
    extra: serde_json::Value,
) -> serde_json::Value {
    let mut base = json!({
        "hit_key": candidate.session.hit_key,
        "session_id": candidate.session.session_id,
        "keyword": candidate.session.matched_keyword,
    });
    if let (Some(base), Some(extra)) = (base.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            base.insert(key.clone(), value.clone());
        }
    }
    base
}
/// How many banned rows to backfill a content group key for per scan. New rows
/// are inserted with an empty key by the gate; this keys them (from the stored
/// request body) before grouping so duplicates collapse.
const CONTENT_GROUP_BACKFILL_LIMIT: i64 = 2_000;

/// Whether a fingerprint with no terminal decision may be retried right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryGate {
    /// No prior failures, or the backoff has elapsed — review it.
    Ready,
    /// Failed recently; wait out the backoff before retrying.
    Backoff,
    /// Failed too many times; stop auto-retrying until a manual rerun.
    Exhausted,
}

/// Decide the retry disposition for a fingerprint from its failure history.
fn retry_gate(fail_count: i64, last_failed_at_ms: Option<i64>, now_ms: i64) -> RetryGate {
    if fail_count >= MAX_REVIEW_ATTEMPTS {
        return RetryGate::Exhausted;
    }
    if fail_count <= 0 {
        return RetryGate::Ready;
    }
    let shift = (fail_count - 1).clamp(0, 20) as u32;
    let backoff = RETRY_BACKOFF_BASE_MS
        .saturating_mul(1_i64 << shift)
        .min(RETRY_BACKOFF_CAP_MS);
    match last_failed_at_ms {
        Some(last) if now_ms < last.saturating_add(backoff) => RetryGate::Backoff,
        _ => RetryGate::Ready,
    }
}

/// Counts of what the candidate scan skipped, surfaced on the `run_started`
/// event so operators can see why fewer sessions were reviewed than are banned.
#[derive(Debug, Default, Clone, serde::Serialize)]
struct ScanStats {
    /// Banned sessions inspected across all scanned pages.
    scanned: usize,
    /// Skipped because authoritative upstream-policy bans are manual-only.
    skipped_upstream_policy: usize,
    /// Skipped because a prior review already decided keep-banned.
    skipped_kept: usize,
    /// Skipped because a failed review is still within its retry backoff.
    skipped_backoff: usize,
    /// Skipped because reviews failed past the attempt cap.
    skipped_exhausted: usize,
    /// Skipped because a same-content sibling is already this run's group
    /// representative (reviewed once, applied to the whole group).
    skipped_duplicate: usize,
    /// Skipped because the banned row vanished between the page listing and the
    /// detail fetch (e.g. a concurrent hard delete). Rare and transient.
    skipped_vanished: usize,
    /// True when the page cap was hit before the requested limit was filled.
    truncated: bool,
}

/// Result of one candidate scan: the actionable candidates plus skip stats.
struct ScanResult {
    candidates: Vec<ReviewCandidate>,
    stats: ScanStats,
}

/// Operator-correctable run start validation failure.
#[derive(Debug, thiserror::Error)]
pub enum RunStartValidationError {
    /// Dry-run requests are no longer accepted by the simplified worker.
    #[error("dry-run AI moderation review is no longer supported")]
    DryRunUnsupported,
    /// The selected model profile is disabled.
    #[error("model profile `{name}` is disabled")]
    DisabledProfile {
        /// Profile display name.
        name: String,
    },
    /// The provider model list does not contain the requested model id.
    #[error(
        "model profile `{name}` uses `{model}`, but provider returned {available_count} available \
         models"
    )]
    UnknownModel {
        /// Profile display name.
        name: String,
        /// Configured model id.
        model: String,
        /// Number of provider models returned.
        available_count: usize,
    },
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use llm_access_core::store::ModerationBannedSessionDetail;

    use super::*;
    use crate::{
        actions::AdminClient,
        model::{ModelCompletion, ModelReviewCompletion},
        packet::ReviewPacketMode,
        prompt::ReviewDecisionKind,
    };

    #[tokio::test]
    async fn profile_validation_rejects_listed_model_when_completion_probe_fails() {
        let profile = sample_profile("broken-model");
        let model = MockModel {
            models: vec!["broken-model".to_string()],
            complete_error: Some("Request contains an invalid argument."),
        };

        let err = validate_profile_model_ready(&model, &profile, "Reply with exactly: ok")
            .await
            .expect_err("completion probe failure should reject the profile");

        assert!(err.to_string().contains("completion probe failed"));
        assert!(err
            .to_string()
            .contains("Request contains an invalid argument."));
    }

    #[test]
    fn retry_gate_is_ready_without_prior_failures() {
        assert_eq!(retry_gate(0, None, 1_000), RetryGate::Ready);
    }

    #[test]
    fn fallback_group_review_scope_matches_manual_and_worker_contracts() {
        assert_eq!(fallback_group_member_status(true, None), "all");
        assert_eq!(fallback_group_member_status(false, None), MODERATION_SESSION_STATUS_BANNED);
        assert_eq!(fallback_group_member_status(true, Some(42)), MODERATION_SESSION_STATUS_BANNED);
        assert_eq!(fallback_group_member_status(false, Some(42)), MODERATION_SESSION_STATUS_BANNED);
    }

    #[test]
    fn upstream_policy_provenance_is_never_an_automatic_candidate() {
        let mut session = sample_long_candidate().session;
        assert!(!is_upstream_policy_ban(&session));

        session.keyword_set_hash = "upstream-policy:policy_violation".to_string();
        assert!(is_upstream_policy_ban(&session));
    }

    #[test]
    fn retry_gate_backs_off_within_the_window_and_clears_after() {
        // One failure -> base backoff (60s). Still inside the window: backoff.
        assert_eq!(
            retry_gate(1, Some(1_000), 1_000 + RETRY_BACKOFF_BASE_MS - 1),
            RetryGate::Backoff
        );
        // Past the window: ready again.
        assert_eq!(retry_gate(1, Some(1_000), 1_000 + RETRY_BACKOFF_BASE_MS + 1), RetryGate::Ready);
    }

    #[test]
    fn retry_gate_exhausts_at_the_attempt_cap() {
        assert_eq!(retry_gate(MAX_REVIEW_ATTEMPTS, Some(1_000), i64::MAX), RetryGate::Exhausted);
        assert_eq!(retry_gate(MAX_REVIEW_ATTEMPTS + 3, None, 0), RetryGate::Exhausted);
    }

    #[test]
    fn retry_gate_backoff_grows_and_is_capped() {
        // Backoff doubles per failure but never exceeds the cap, so a far-future
        // "now" is always Ready and a just-failed high count is still Backoff.
        let just_failed = 10_i64;
        assert_eq!(
            retry_gate(
                MAX_REVIEW_ATTEMPTS - 1,
                Some(just_failed),
                just_failed + RETRY_BACKOFF_CAP_MS + 1
            ),
            RetryGate::Ready,
        );
        assert_eq!(
            retry_gate(MAX_REVIEW_ATTEMPTS - 1, Some(just_failed), just_failed),
            RetryGate::Backoff
        );
    }

    #[tokio::test]
    async fn context_length_error_retries_once_with_compact_packet() {
        let candidate = sample_long_candidate();
        let model = SequencedReviewModel::new(vec![
            Err("context_length_exceeded: prompt is too long".to_string()),
            Ok(keep_banned_completion()),
        ]);
        let prompts = RunPrompts {
            system: REVIEW_SYSTEM_DEFAULT.to_string(),
            user_template: REVIEW_USER_TEMPLATE_DEFAULT.to_string(),
        };
        let profile = sample_profile("review-model");
        let admin_client =
            AdminClient::new("http://127.0.0.1:19080".to_string(), None).expect("admin client");

        let reviewed =
            review_with_context_retry(&model, &profile, &prompts, &candidate, admin_client)
                .await
                .expect("retry succeeds");

        assert_eq!(reviewed.packet.packet_mode, ReviewPacketMode::ContextRetryCompact);
        assert!(reviewed.context_retry.is_some());
        let seen_prompts = model.prompts();
        assert_eq!(seen_prompts.len(), 2);
        assert!(seen_prompts[0].contains("\"packet_mode\": \"full\""));
        assert!(seen_prompts[1].contains("\"packet_mode\": \"context_retry_compact\""));
        assert!(seen_prompts[1].len() < seen_prompts[0].len());
    }

    #[tokio::test]
    async fn non_context_model_error_does_not_retry() {
        let candidate = sample_long_candidate();
        let model =
            SequencedReviewModel::new(vec![Err("upstream authentication failed".to_string())]);
        let prompts = RunPrompts {
            system: REVIEW_SYSTEM_DEFAULT.to_string(),
            user_template: REVIEW_USER_TEMPLATE_DEFAULT.to_string(),
        };
        let profile = sample_profile("review-model");
        let admin_client =
            AdminClient::new("http://127.0.0.1:19080".to_string(), None).expect("admin client");

        let failure =
            review_with_context_retry(&model, &profile, &prompts, &candidate, admin_client)
                .await
                .expect_err("non-context error fails without retry");

        assert!(failure.context_retry.is_none());
        assert_eq!(model.prompts().len(), 1);
    }

    #[test]
    fn model_failure_audit_preserves_unparsed_model_text() {
        let error: anyhow::Error = ModelRespondedWithoutAction::new(
            "I cannot help with explicit sexual content, so I will not call a tool.".to_string(),
        )
        .into();

        let audit = model_failure_audit(&error);

        assert_eq!(
            audit.raw_response,
            "I cannot help with explicit sexual content, so I will not call a tool."
        );
        assert_eq!(audit.parsed_response["status"], "not_reviewed");
        assert_eq!(audit.parsed_response["source"], "model_response");
        assert!(audit.parsed_response["error"]
            .as_str()
            .expect("error text")
            .contains("without calling an action tool"));
    }

    #[test]
    fn empty_model_response_without_action_becomes_keep_banned_decision() {
        let error: anyhow::Error = ModelRespondedWithoutAction::new("  \n\t".to_string()).into();

        let decision = empty_model_response_keep_decision(&error)
            .expect("empty model response should become keep_banned");

        assert_eq!(decision.decision, ReviewDecisionKind::KeepBanned);
        assert_eq!(decision.confidence, 1.0);
        assert!(decision.reason.contains("empty response"));
        assert!(decision.keyword_candidates.is_empty());
    }

    #[test]
    fn non_empty_unparsed_model_response_stays_not_reviewed() {
        let error: anyhow::Error =
            ModelRespondedWithoutAction::new("I refuse this request.".to_string()).into();

        assert!(empty_model_response_keep_decision(&error).is_none());
    }

    #[test]
    fn model_failure_audit_keeps_provider_error_visible_when_no_model_text_exists() {
        let error = anyhow::anyhow!("provider rejected unsafe sexual content");

        let audit = model_failure_audit(&error);

        assert_eq!(audit.raw_response, "provider rejected unsafe sexual content");
        assert_eq!(audit.parsed_response["status"], "not_reviewed");
        assert_eq!(audit.parsed_response["source"], "error");
        assert_eq!(
            audit.parsed_response["raw_response"],
            "provider rejected unsafe sexual content"
        );
    }

    #[tokio::test]
    async fn context_length_retry_is_attempted_only_once() {
        let candidate = sample_long_candidate();
        let model = SequencedReviewModel::new(vec![
            Err("maximum context length exceeded".to_string()),
            Err("maximum context length exceeded".to_string()),
        ]);
        let prompts = RunPrompts {
            system: REVIEW_SYSTEM_DEFAULT.to_string(),
            user_template: REVIEW_USER_TEMPLATE_DEFAULT.to_string(),
        };
        let profile = sample_profile("review-model");
        let admin_client =
            AdminClient::new("http://127.0.0.1:19080".to_string(), None).expect("admin client");

        let failure =
            review_with_context_retry(&model, &profile, &prompts, &candidate, admin_client)
                .await
                .expect_err("retry failure is final");

        assert!(failure.context_retry.is_some());
        assert_eq!(model.prompts().len(), 2);
    }

    #[tokio::test]
    async fn payload_too_large_retries_with_compact_context() {
        let candidate = sample_long_candidate();
        let model = SequencedReviewModel::new(vec![
            Err("413 Payload Too Large: Request body is too large".to_string()),
            Ok(keep_banned_completion()),
        ]);
        let prompts = RunPrompts {
            system: REVIEW_SYSTEM_DEFAULT.to_string(),
            user_template: REVIEW_USER_TEMPLATE_DEFAULT.to_string(),
        };
        let profile = sample_profile("review-model");
        let admin_client =
            AdminClient::new("http://127.0.0.1:19080".to_string(), None).expect("admin client");

        let reviewed =
            review_with_context_retry(&model, &profile, &prompts, &candidate, admin_client)
                .await
                .expect("payload size retry succeeds");

        assert_eq!(reviewed.packet.packet_mode, ReviewPacketMode::ContextRetryCompact);
        assert!(reviewed.context_retry.is_some());
        assert_eq!(model.prompts().len(), 2);
    }

    fn sample_profile(model: &str) -> ModelProfile {
        ModelProfile {
            id: 1,
            name: "local".to_string(),
            provider: crate::config::ModelProvider::OpenaiCompatible,
            base_url: "http://127.0.0.1:8045/v1".to_string(),
            model: model.to_string(),
            api_key_env: "AI_KEY".to_string(),
            api_key: None,
            has_api_key: false,
            temperature: Some(0.0),
            max_tokens: Some(1024),
            timeout_ms: 120000,
            is_default: true,
            disabled: false,
            last_test_status: None,
            last_test_latency_ms: None,
            last_test_error: None,
            last_tested_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 1,
        }
    }

    struct MockModel {
        models: Vec<String>,
        complete_error: Option<&'static str>,
    }

    #[async_trait]
    impl AiReviewModel for MockModel {
        async fn complete(
            &self,
            _profile: &ModelProfile,
            _prompt: &str,
        ) -> anyhow::Result<ModelCompletion> {
            if let Some(message) = self.complete_error {
                anyhow::bail!(message);
            }
            Ok(ModelCompletion {
                raw_text: "ok".to_string(),
            })
        }

        async fn list_models(&self, _profile: &ModelProfile) -> anyhow::Result<Vec<String>> {
            Ok(self.models.clone())
        }

        async fn review_with_tools(
            &self,
            _profile: &ModelProfile,
            _prompt: &str,
            _context: ReviewToolContext,
        ) -> anyhow::Result<ModelReviewCompletion> {
            anyhow::bail!("not used by profile validation test")
        }
    }

    fn sample_long_candidate() -> ReviewCandidate {
        let review_text = format!(
            "{}Please build a harmless toy bomb prop{}",
            "prefix ".repeat(40_000),
            " suffix".repeat(40_000)
        );
        let body = serde_json::json!({
            "messages": [{"role": "user", "content": review_text}]
        })
        .to_string();
        let mut detail = ModerationBannedSessionDetail {
            session: ModerationBannedSession {
                id: 7,
                hit_key: "hit-7".to_string(),
                session_key: "kiro:key:sess".to_string(),
                provider: "kiro".to_string(),
                key_id: "key".to_string(),
                key_name: "Key".to_string(),
                session_id: "sess".to_string(),
                matched_keyword: "build a harmless toy bomb".to_string(),
                matched_categories: vec!["weapons".to_string()],
                matched_context: "please build a harmless toy bomb".to_string(),
                match_start: 0,
                match_end: 0,
                match_prefix_sha256: "prefix".to_string(),
                keyword_set_hash: "hash".to_string(),
                endpoint: "/v1/messages".to_string(),
                model: "test-model".to_string(),
                client_ip: "127.0.0.1".to_string(),
                status: MODERATION_SESSION_STATUS_BANNED.to_string(),
                review_note: None,
                content_group_key: String::new(),
                banned_at_ms: 1,
                reviewed_at_ms: None,
                updated_at_ms: 1,
            },
            request_headers_json: "{}".to_string(),
            request_body_json: body.clone(),
        };
        let normalized = llm_access_core::moderation::normalize_moderation_text(&review_text);
        let match_start = normalized
            .find("build a harmless toy bomb")
            .expect("hit phrase is present");
        detail.session.match_start = match_start as i64;
        detail.session.match_end = (match_start + "build a harmless toy bomb".len()) as i64;
        let packet = build_review_packet(&detail);
        let review_fingerprint = review_fingerprint_for_session(&detail.session);
        ReviewCandidate {
            session: detail.session,
            review_fingerprint,
            packet,
            content_group_key: String::new(),
            replay_decision: None,
        }
    }

    fn keep_banned_completion() -> ModelReviewCompletion {
        ModelReviewCompletion {
            raw_text: "kept".to_string(),
            outcome: crate::model::ReviewToolOutcome {
                decision: ReviewDecisionKind::KeepBanned,
                confidence: 0.9,
                reason: "safe default".to_string(),
                safe_review_summary: "benign summary".to_string(),
                keyword_candidates: Vec::new(),
                action_summary: "kept banned".to_string(),
            },
        }
    }

    struct SequencedReviewModel {
        outcomes: Mutex<Vec<anyhow::Result<ModelReviewCompletion>>>,
        prompts: Mutex<Vec<String>>,
    }

    impl SequencedReviewModel {
        fn new(outcomes: Vec<Result<ModelReviewCompletion, String>>) -> Self {
            Self {
                outcomes: Mutex::new(
                    outcomes
                        .into_iter()
                        .map(|result| result.map_err(anyhow::Error::msg))
                        .collect(),
                ),
                prompts: Mutex::new(Vec::new()),
            }
        }

        fn prompts(&self) -> Vec<String> {
            self.prompts.lock().expect("prompts lock").clone()
        }
    }

    #[async_trait]
    impl AiReviewModel for SequencedReviewModel {
        async fn complete(
            &self,
            _profile: &ModelProfile,
            _prompt: &str,
        ) -> anyhow::Result<ModelCompletion> {
            Ok(ModelCompletion {
                raw_text: "ok".to_string(),
            })
        }

        async fn list_models(&self, _profile: &ModelProfile) -> anyhow::Result<Vec<String>> {
            Ok(vec!["review-model".to_string()])
        }

        async fn review_with_tools(
            &self,
            _profile: &ModelProfile,
            prompt: &str,
            _context: ReviewToolContext,
        ) -> anyhow::Result<ModelReviewCompletion> {
            self.prompts
                .lock()
                .expect("prompts lock")
                .push(prompt.to_string());
            self.outcomes.lock().expect("outcomes lock").remove(0)
        }
    }
}

#[derive(Debug, Clone)]
struct ReviewCandidate {
    session: ModerationBannedSession,
    packet: ReviewPacket,
    review_fingerprint: String,
    /// Stored content group key; empty means ungrouped (apply to this session
    /// only). Non-empty lets one review fan out to the whole content group.
    content_group_key: String,
    replay_decision: Option<ReviewDecisionKind>,
}

#[derive(Debug)]
struct ModelReviewAttempt {
    completion: ModelReviewCompletion,
    packet: ReviewPacket,
    prompt: String,
    context_retry: Option<ModelContextRetry>,
}

#[derive(Debug)]
struct ModelReviewFailure {
    error: anyhow::Error,
    packet: ReviewPacket,
    prompt: String,
    context_retry: Option<ModelContextRetry>,
}

#[derive(Debug, Clone)]
struct ModelFailureAudit {
    raw_response: String,
    parsed_response: serde_json::Value,
}

#[derive(Debug, Clone)]
struct ModelContextRetry {
    first_error: String,
}

async fn review_with_context_retry(
    model: &dyn AiReviewModel,
    profile: &ModelProfile,
    prompts: &RunPrompts,
    candidate: &ReviewCandidate,
    admin_client: AdminClient,
) -> Result<ModelReviewAttempt, ModelReviewFailure> {
    let prompt =
        build_review_prompt(&prompts.user_template, &candidate.packet).map_err(|error| {
            ModelReviewFailure {
                error,
                packet: candidate.packet.clone(),
                prompt: String::new(),
                context_retry: None,
            }
        })?;
    match review_once(model, profile, &prompt, &candidate.packet, prompts, admin_client.clone())
        .await
    {
        Ok(completion) => Ok(ModelReviewAttempt {
            completion,
            packet: candidate.packet.clone(),
            prompt,
            context_retry: None,
        }),
        Err(first_error) if is_context_window_error(&first_error) => {
            let first_error_message = model_error_message(&first_error);
            let retry = ModelContextRetry {
                first_error: first_error_message.clone(),
            };
            let packet = build_context_retry_packet_from_packet(
                &candidate.packet,
                candidate.session.match_start,
                candidate.session.match_end,
                first_error_message,
            );
            let prompt = build_review_prompt(&prompts.user_template, &packet).map_err(|error| {
                ModelReviewFailure {
                    error,
                    packet: packet.clone(),
                    prompt: String::new(),
                    context_retry: Some(retry.clone()),
                }
            })?;
            match review_once(model, profile, &prompt, &packet, prompts, admin_client).await {
                Ok(completion) => Ok(ModelReviewAttempt {
                    completion,
                    packet,
                    prompt,
                    context_retry: Some(retry),
                }),
                Err(error) => Err(ModelReviewFailure {
                    error,
                    packet,
                    prompt,
                    context_retry: Some(retry),
                }),
            }
        },
        Err(error) => Err(ModelReviewFailure {
            error,
            packet: candidate.packet.clone(),
            prompt,
            context_retry: None,
        }),
    }
}

async fn review_once(
    model: &dyn AiReviewModel,
    profile: &ModelProfile,
    prompt: &str,
    packet: &ReviewPacket,
    prompts: &RunPrompts,
    admin_client: AdminClient,
) -> anyhow::Result<ModelReviewCompletion> {
    model
        .review_with_tools(profile, prompt, ReviewToolContext {
            banned_session_id: packet.banned_session_id,
            hit_key: packet.hit_key.clone(),
            system_prompt: prompts.system.clone(),
            unban_veto_reason: automatic_unban_veto_reason(packet),
            admin_client,
        })
        .await
}

fn is_context_window_error(error: &anyhow::Error) -> bool {
    let message = model_error_message(error).to_ascii_lowercase();
    [
        "413 payload too large",
        "request body is too large",
        "context_length_exceeded",
        "maximum context length",
        "context window",
        "prompt is too long",
        "input is too long",
        "input too long",
        "token limit",
        "too many tokens",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

fn model_error_message(error: &anyhow::Error) -> String {
    error
        .chain()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

fn raw_model_response(error: &anyhow::Error) -> &str {
    error
        .downcast_ref::<ModelRespondedWithoutAction>()
        .map(ModelRespondedWithoutAction::raw_text)
        .unwrap_or("")
}

fn empty_model_response_keep_decision(error: &anyhow::Error) -> Option<ReviewDecision> {
    let response = error.downcast_ref::<ModelRespondedWithoutAction>()?;
    if !response.raw_text().trim().is_empty() {
        return None;
    }
    Some(ReviewDecision {
        decision: ReviewDecisionKind::KeepBanned,
        confidence: 1.0,
        reason: "model returned an empty response without calling an action tool; default-deny \
                 keeps the session banned"
            .to_string(),
        safe_review_summary: "The model returned no reviewable decision, so automatic unban is \
                              not allowed."
            .to_string(),
        keyword_candidates: Vec::new(),
    })
}

fn model_failure_audit(error: &anyhow::Error) -> ModelFailureAudit {
    let message = model_error_message(error);
    let raw = raw_model_response(error).trim();
    let (source, raw_response) = if raw.is_empty() {
        ("error", message.clone())
    } else {
        ("model_response", raw.to_string())
    };
    ModelFailureAudit {
        raw_response: raw_response.clone(),
        parsed_response: json!({
            "status": "not_reviewed",
            "source": source,
            "error": message,
            "raw_response": raw_response,
        }),
    }
}


/// Review worker dependencies.
#[derive(Clone)]
pub struct ReviewWorker {
    store: AiReviewStore,
    moderation_store: Arc<PostgresControlRepository>,
    admin_client: AdminClient,
    model: Arc<dyn AiReviewModel>,
}

impl ReviewWorker {
    /// Create a review worker.
    pub fn new(
        store: AiReviewStore,
        moderation_store: Arc<PostgresControlRepository>,
        admin_client: AdminClient,
        model: Arc<dyn AiReviewModel>,
    ) -> Self {
        Self {
            store,
            moderation_store,
            admin_client,
            model,
        }
    }

    /// Start and run one batch to completion.
    pub async fn run_batch(&self, request: RunRequest) -> anyhow::Result<ReviewRun> {
        self.validate_request(&request)?;
        let ScanResult {
            candidates,
            stats,
        } = self.load_review_candidates(&request).await?;
        let (run, profile) = self.create_run(&request).await?;
        let run_id = run.id.clone();
        self.process_and_finish(run_id, request, profile, candidates, stats)
            .await
    }

    /// Create a run and continue it in a background task.
    pub async fn start_batch(&self, request: RunRequest) -> anyhow::Result<ReviewRun> {
        self.validate_request(&request)?;
        let ScanResult {
            candidates,
            stats,
        } = self.load_review_candidates(&request).await?;
        let (run, profile) = self.create_run(&request).await?;
        let worker = self.clone();
        let run_id = run.id.clone();
        tokio::spawn(async move {
            if let Err(err) = worker
                .process_and_finish(run_id.clone(), request, profile, candidates, stats)
                .await
            {
                tracing::warn!("ai moderation review run {run_id} failed: {err:#}");
            }
        });
        Ok(run)
    }

    /// Start a batch only when there is at least one actionable moderation hit.
    pub async fn start_batch_if_needed(
        &self,
        request: RunRequest,
    ) -> anyhow::Result<Option<ReviewRun>> {
        self.validate_request(&request)?;
        let ScanResult {
            candidates,
            stats,
        } = self.load_review_candidates(&request).await?;
        if candidates.is_empty() {
            return Ok(None);
        }
        let (run, profile) = self.create_run(&request).await?;
        let worker = self.clone();
        let run_id = run.id.clone();
        tokio::spawn(async move {
            if let Err(err) = worker
                .process_and_finish(run_id.clone(), request, profile, candidates, stats)
                .await
            {
                tracing::warn!("ai moderation review loop run {run_id} failed: {err:#}");
            }
        });
        Ok(Some(run))
    }

    fn validate_request(&self, request: &RunRequest) -> anyhow::Result<()> {
        if request.dry_run {
            return Err(RunStartValidationError::DryRunUnsupported.into());
        }
        Ok(())
    }

    async fn create_run(&self, request: &RunRequest) -> anyhow::Result<(ReviewRun, ModelProfile)> {
        let profile = match request.model_profile_id {
            Some(id) => self
                .store
                .get_model_profile(id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("model profile {id} was not found"))?,
            None => self.store.default_model_profile().await?,
        };
        self.validate_profile_ready(&profile).await?;
        let run = self.store.create_run(request, &profile).await?;
        Ok((run, profile))
    }

    async fn validate_profile_ready(&self, profile: &ModelProfile) -> anyhow::Result<()> {
        if profile.disabled {
            return Err(RunStartValidationError::DisabledProfile {
                name: profile.name.clone(),
            }
            .into());
        }
        let probe = self
            .store
            .prompt_content(PROMPT_SLOT_PROBE, MODEL_PROFILE_COMPLETION_PROBE_PROMPT)
            .await?;
        validate_profile_model_ready(self.model.as_ref(), profile, &probe)
            .await
            .map(|_| ())
    }
}

/// Confirm a model profile is usable: the provider lists its configured model
/// and a completion probe succeeds. Returns the provider model list on success
/// so callers (the run gate and the console profile test) share one contract.
pub(crate) async fn validate_profile_model_ready(
    model: &dyn AiReviewModel,
    profile: &ModelProfile,
    probe_prompt: &str,
) -> anyhow::Result<Vec<String>> {
    let models = model.list_models(profile).await.with_context(|| {
        format!("validate model profile `{}` against provider model list", profile.name)
    })?;
    if !models.iter().any(|model| model == &profile.model) {
        return Err(RunStartValidationError::UnknownModel {
            name: profile.name.clone(),
            model: profile.model.clone(),
            available_count: models.len(),
        }
        .into());
    }
    model.complete(profile, probe_prompt).await.map_err(|err| {
        anyhow::anyhow!("model profile `{}` completion probe failed: {err}", profile.name)
    })?;
    Ok(models)
}

impl ReviewWorker {
    async fn process_and_finish(
        &self,
        run_id: String,
        request: RunRequest,
        profile: ModelProfile,
        candidates: Vec<ReviewCandidate>,
        stats: ScanStats,
    ) -> anyhow::Result<ReviewRun> {
        match self
            .process_run(&run_id, &request, &profile, candidates, &stats)
            .await
        {
            Ok(true) => {},
            Ok(false) => {
                return self
                    .store
                    .get_run(&run_id)
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("cancelled review run was not found"));
            },
            Err(err) => {
                let message = err.to_string();
                self.store
                    .add_event(&run_id, None, "run_failed", "error", &message, &json!({}))
                    .await
                    .ok();
                self.store
                    .finish_run(&run_id, "failed", Some(&message))
                    .await?;
                return Err(err);
            },
        }
        self.store.finish_run(&run_id, "completed", None).await?;
        self.store
            .add_event(
                &run_id,
                None,
                "run_completed",
                "info",
                "AI moderation review run completed",
                &json!({}),
            )
            .await?;
        self.store
            .get_run(&run_id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("finished review run was not found"))
    }

    async fn process_run(
        &self,
        run_id: &str,
        request: &RunRequest,
        profile: &ModelProfile,
        candidates: Vec<ReviewCandidate>,
        stats: &ScanStats,
    ) -> anyhow::Result<bool> {
        let run_started = json!({
            "request": serde_json::to_value(request)?,
            "scan": stats,
        });
        self.store
            .add_event(
                run_id,
                None,
                "run_started",
                "info",
                "AI moderation review run started",
                &run_started,
            )
            .await?;
        self.store.set_run_total(run_id, candidates.len()).await?;
        let prompts = RunPrompts {
            system: self
                .store
                .prompt_content(PROMPT_SLOT_SYSTEM, REVIEW_SYSTEM_DEFAULT)
                .await?,
            user_template: self
                .store
                .prompt_content(PROMPT_SLOT_USER_TEMPLATE, REVIEW_USER_TEMPLATE_DEFAULT)
                .await?,
        };
        for candidate in candidates {
            if self.store.is_run_cancelled(run_id).await? {
                self.store
                    .add_event(
                        run_id,
                        None,
                        "run_cancelled",
                        "warn",
                        "AI moderation review run was cancelled by operator",
                        &json!({}),
                    )
                    .await?;
                return Ok(false);
            }
            let replay_decision = candidate.replay_decision;
            match replay_decision {
                Some(ReviewDecisionKind::KeepBanned) => {},
                _ if automatic_unban_veto_reason(&candidate.packet).is_some() => {
                    self.process_hard_policy_keep(run_id, candidate).await?
                },
                Some(ReviewDecisionKind::Unban) => {
                    self.process_reused_unban(run_id, candidate).await?
                },
                None => {
                    self.process_model_review(run_id, profile, &prompts, candidate)
                        .await?
                },
            }
        }
        Ok(true)
    }

    /// Scan banned sessions and collect up to `request.limit` actionable review
    /// candidates.
    ///
    /// Fingerprints are computed cheaply from the list rows so already-decided,
    /// backed-off, or exhausted sessions are skipped without any per-session
    /// detail fetch (one batched history query per page instead of one per
    /// session). The scan pages past a decided/kept backlog up to a bounded
    /// page cap so older un-reviewed hits are still reachable, and only
    /// genuine candidates pay for the detail fetch + packet build.
    async fn load_review_candidates(&self, request: &RunRequest) -> anyhow::Result<ScanResult> {
        let want = request.limit.max(1);
        let now = crate::time::now_ms();
        let status = if request.status.trim().is_empty() {
            MODERATION_SESSION_STATUS_BANNED.to_string()
        } else {
            request.status.clone()
        };
        let search = (!request.search.trim().is_empty()).then(|| request.search.clone());

        // Key any rows the gate inserted with an empty content group key before
        // grouping, so same-content duplicates collapse this run. Best-effort:
        // a backfill failure must not abort the review run.
        if let Err(err) = self
            .store
            .backfill_content_group_keys(CONTENT_GROUP_BACKFILL_LIMIT)
            .await
        {
            tracing::warn!("content group backfill failed (continuing): {err:#}");
        }

        let mut candidates = Vec::new();
        let mut stats = ScanStats::default();
        // Content groups already represented this run: the first member becomes
        // the representative and its decision fans out to the rest, so later
        // members are skipped as duplicates.
        let mut seen_groups: std::collections::HashSet<String> = std::collections::HashSet::new();
        // Whether the scan stopped with banned rows still unscanned (page cap
        // hit), as opposed to having read the whole table.
        let mut more_pending = false;

        for page_idx in 0..MAX_SCAN_PAGES {
            if candidates.len() >= want {
                break;
            }
            let page = self
                .moderation_store
                .list_moderation_banned_sessions(
                    AdminPageRequest {
                        limit: SCAN_PAGE_SIZE,
                        offset: page_idx * SCAN_PAGE_SIZE,
                    },
                    &AdminModerationBannedSessionPageQuery {
                        status: Some(status.clone()),
                        search: search.clone(),
                        exclude_upstream_policy: true,
                    },
                )
                .await
                .context("list banned sessions for ai review")?;
            if page.sessions.is_empty() {
                more_pending = false;
                break;
            }
            stats.scanned += page.sessions.len();

            // Group review state is keyed by the (session-independent) content
            // group key, so one member's decision covers every same-content
            // sibling — this is what turns N duplicate sessions into one review.
            let group_keys: Vec<String> = page
                .sessions
                .iter()
                .filter(|session| !is_upstream_policy_ban(session))
                .map(|session| session.content_group_key.clone())
                .filter(|key| !key.is_empty())
                .collect();
            let states = if request.rerun_reviewed {
                std::collections::HashMap::new()
            } else {
                self.store.content_group_review_states(&group_keys).await?
            };
            let has_more = page.has_more;

            for session in page.sessions.into_iter() {
                if candidates.len() >= want {
                    break;
                }
                if is_upstream_policy_ban(&session) {
                    stats.skipped_upstream_policy += 1;
                    continue;
                }
                // Effective key groups by content; ungrouped rows (empty stored
                // key, e.g. a row banned mid-scan before backfill) fall back to
                // a per-session singleton so they are still reviewed.
                let stored_key = session.content_group_key.clone();
                let effective_key = if stored_key.is_empty() {
                    format!("session:{}", session.id)
                } else {
                    stored_key.clone()
                };
                // One representative per content group per run; later same-content
                // siblings are covered by the representative's fan-out.
                if !seen_groups.insert(effective_key) {
                    stats.skipped_duplicate += 1;
                    continue;
                }
                let replay_decision = match states.get(&stored_key).map(|state| {
                    (state.terminal_decision.as_deref(), state.fail_count, state.last_failed_at_ms)
                }) {
                    Some((Some("keep_banned"), _, _)) => {
                        stats.skipped_kept += 1;
                        continue;
                    },
                    Some((Some("unban"), _, _)) => Some(ReviewDecisionKind::Unban),
                    Some((_, fail_count, last_failed)) => {
                        match retry_gate(fail_count, last_failed, now) {
                            RetryGate::Exhausted => {
                                stats.skipped_exhausted += 1;
                                tracing::warn!(
                                    "ai review content group {stored_key} exhausted after \
                                     {fail_count} failed attempts; leaving banned",
                                );
                                continue;
                            },
                            RetryGate::Backoff => {
                                stats.skipped_backoff += 1;
                                continue;
                            },
                            RetryGate::Ready => None,
                        }
                    },
                    None => None,
                };

                // Only a real candidate pays for the detail fetch + packet
                // build. The row can vanish between the page listing and this
                // fetch (a concurrent hard delete); skip that single row rather
                // than aborting the whole batch — every other candidate on this
                // page still deserves review. A real query error still `?`s.
                let detail = match self
                    .moderation_store
                    .get_moderation_banned_session(session.id)
                    .await?
                {
                    Some(detail) => detail,
                    None => {
                        stats.skipped_vanished += 1;
                        tracing::warn!(
                            "ai review: banned session {} disappeared between scan and detail \
                             fetch; skipping",
                            session.id,
                        );
                        continue;
                    },
                };
                let packet = build_review_packet(&detail);
                let review_fingerprint = review_fingerprint_for_session(&session);
                candidates.push(ReviewCandidate {
                    session,
                    packet,
                    review_fingerprint,
                    content_group_key: stored_key,
                    replay_decision,
                });
            }

            more_pending = has_more;
            if !has_more {
                break;
            }
        }

        if candidates.len() < want && more_pending {
            stats.truncated = true;
            tracing::info!(
                "ai review scan reached page cap ({} sessions) with {} candidate(s); more banned \
                 hits may remain",
                stats.scanned,
                candidates.len(),
            );
        }

        Ok(ScanResult {
            candidates,
            stats,
        })
    }

    async fn process_model_review(
        &self,
        run_id: &str,
        profile: &ModelProfile,
        prompts: &RunPrompts,
        candidate: ReviewCandidate,
    ) -> anyhow::Result<()> {
        let prompt = build_review_prompt(&prompts.user_template, &candidate.packet)?;
        let item = self.create_item(run_id, &candidate, &prompt).await?;
        self.store
            .add_event(
                run_id,
                Some(&item.id),
                "session_prompted",
                "info",
                "Prepared AI review prompt",
                &session_event_payload(
                    &candidate,
                    json!({ "review_fingerprint": candidate.review_fingerprint }),
                ),
            )
            .await?;

        let reviewed = match review_with_context_retry(
            self.model.as_ref(),
            profile,
            prompts,
            &candidate,
            self.admin_client.clone(),
        )
        .await
        {
            Ok(reviewed) => reviewed,
            Err(failure) => {
                if let Some(retry) = &failure.context_retry {
                    let packet_json = serde_json::to_value(&failure.packet)?;
                    self.store
                        .replace_item_packet_and_prompt(&item.id, &packet_json, &failure.prompt)
                        .await?;
                    self.store
                        .add_event(
                            run_id,
                            Some(&item.id),
                            "model_context_retry",
                            "warn",
                            "Retried AI review with a compact packet after a context-size error",
                            &session_event_payload(
                                &candidate,
                                json!({
                                    "first_error": retry.first_error,
                                    "packet_mode": failure.packet.packet_mode,
                                    "original_review_text_chars": failure.packet.original_review_text_chars,
                                    "kept_review_text_chars": failure.packet.kept_review_text_chars,
                                }),
                            ),
                        )
                        .await?;
                }
                let message = failure.error.to_string();
                if let Some(decision) = empty_model_response_keep_decision(&failure.error) {
                    let raw_response =
                        "model returned an empty response without calling an action tool";
                    let note = format!(
                        "ai-review: empty model response kept banned; hit_key={}",
                        candidate.packet.hit_key
                    );
                    self.store
                        .record_item_decision(&item.id, raw_response, &decision)
                        .await?;
                    match self
                        .admin_client
                        .review_session(candidate.packet.banned_session_id, true, Some(&note))
                        .await
                    {
                        Ok(()) => {
                            self.store
                                .record_item_action(
                                    &item.id,
                                    true,
                                    "session kept banned because the model returned an empty \
                                     response",
                                    &[],
                                    None,
                                )
                                .await?;
                            self.record_success_counter(run_id, ReviewDecisionKind::KeepBanned)
                                .await?;
                            self.store
                                .increment_run_counter(run_id, RunCounter::Reviewed(1))
                                .await?;
                            self.store
                                .add_event(
                                    run_id,
                                    Some(&item.id),
                                    "empty_model_response_kept",
                                    "warn",
                                    "Empty model response kept the session banned",
                                    &session_event_payload(
                                        &candidate,
                                        json!({
                                            "decision": ReviewDecisionKind::KeepBanned.as_str(),
                                            "confidence": decision.confidence,
                                        }),
                                    ),
                                )
                                .await?;
                            self.fan_out_group_decision(run_id, &item.id, &candidate, true)
                                .await?;
                        },
                        Err(err) => {
                            let action_error = err.to_string();
                            self.store
                                .record_item_action(
                                    &item.id,
                                    false,
                                    "empty model response keep_banned action failed",
                                    &[],
                                    Some(&action_error),
                                )
                                .await?;
                            self.store
                                .increment_run_counter(run_id, RunCounter::Failed(1))
                                .await?;
                            self.store
                                .add_event(
                                    run_id,
                                    Some(&item.id),
                                    "action_failed",
                                    "error",
                                    &action_error,
                                    &session_event_payload(
                                        &candidate,
                                        json!({
                                            "decision": ReviewDecisionKind::KeepBanned.as_str(),
                                            "confidence": decision.confidence,
                                        }),
                                    ),
                                )
                                .await?;
                        },
                    }
                    return Ok(());
                }
                let audit = model_failure_audit(&failure.error);
                self.store
                    .mark_item_model_failed(
                        &item.id,
                        &audit.raw_response,
                        &message,
                        &audit.parsed_response,
                    )
                    .await?;
                self.store
                    .increment_run_counter(run_id, RunCounter::Failed(1))
                    .await?;
                self.store
                    .add_event(
                        run_id,
                        Some(&item.id),
                        "model_failed",
                        "error",
                        &message,
                        &session_event_payload(&candidate, json!({})),
                    )
                    .await?;
                return Ok(());
            },
        };
        if let Some(retry) = &reviewed.context_retry {
            let packet_json = serde_json::to_value(&reviewed.packet)?;
            self.store
                .replace_item_packet_and_prompt(&item.id, &packet_json, &reviewed.prompt)
                .await?;
            self.store
                .add_event(
                    run_id,
                    Some(&item.id),
                    "model_context_retry",
                    "warn",
                    "Retried AI review with a compact packet after a context-size error",
                    &session_event_payload(
                        &candidate,
                        json!({
                            "first_error": retry.first_error,
                            "packet_mode": reviewed.packet.packet_mode,
                            "original_review_text_chars": reviewed.packet.original_review_text_chars,
                            "kept_review_text_chars": reviewed.packet.kept_review_text_chars,
                        }),
                    ),
                )
                .await?;
        }
        let completion = reviewed.completion;
        let outcome = completion.outcome;
        let decision = ReviewDecision {
            decision: outcome.decision,
            confidence: outcome.confidence,
            reason: outcome.reason,
            safe_review_summary: outcome.safe_review_summary,
            keyword_candidates: outcome.keyword_candidates,
        };
        self.store
            .record_item_decision(&item.id, &completion.raw_text, &decision)
            .await?;
        self.store
            .record_item_action(&item.id, true, &outcome.action_summary, &[], None)
            .await?;
        self.record_success_counter(run_id, decision.decision)
            .await?;
        self.store
            .increment_run_counter(run_id, RunCounter::Reviewed(1))
            .await?;
        self.store
            .add_event(
                run_id,
                Some(&item.id),
                "action_applied",
                "info",
                &outcome.action_summary,
                &session_event_payload(
                    &candidate,
                    json!({
                        "decision": decision.decision.as_str(),
                        "confidence": decision.confidence,
                    }),
                ),
            )
            .await?;
        let keep_banned = matches!(decision.decision, ReviewDecisionKind::KeepBanned);
        self.fan_out_group_decision(run_id, &item.id, &candidate, keep_banned)
            .await?;
        Ok(())
    }

    /// Apply a representative's decision to every other currently-banned member
    /// of its content group in one write (via the gateway admin surface, which
    /// reloads the gate once). No-op for ungrouped candidates — the
    /// representative was already actioned individually.
    async fn fan_out_group_decision(
        &self,
        run_id: &str,
        item_id: &str,
        candidate: &ReviewCandidate,
        keep_banned: bool,
    ) -> anyhow::Result<()> {
        // Empty or `session:<id>` sentinel keys are ungrouped singletons (real
        // content keys are 64-char SHA-256 hex); the representative was already
        // actioned individually, so there is nothing to fan out to.
        if candidate.content_group_key.is_empty()
            || candidate.content_group_key.starts_with("session:")
        {
            return Ok(());
        }
        let label = if keep_banned { "keep_banned" } else { "unban" };
        let note = format!(
            "ai-review: group {label} applied from representative session {}",
            candidate.session.id
        );
        // Exclude the representative: it was actioned individually with a
        // detailed note, so `updated` counts only the other members.
        let updated = self
            .review_content_group_with_legacy_fallback(
                &candidate.content_group_key,
                keep_banned,
                Some(&note),
                Some(candidate.session.id),
            )
            .await
            .context("fan out content group decision")?;
        if updated > 0 {
            self.store
                .add_event(
                    run_id,
                    Some(item_id),
                    "group_fanout",
                    "info",
                    &format!("Applied {label} to {updated} other session(s) in the content group"),
                    &json!({
                        "content_group_key": candidate.content_group_key,
                        "decision": label,
                        "updated": updated,
                    }),
                )
                .await?;
        }
        Ok(())
    }

    /// Fan a group decision out via the gateway's content-group endpoint,
    /// returning how many members were updated. If the gateway predates that
    /// endpoint (404 → [`is_admin_not_found_error`]), fall back to per-session
    /// `review_session` calls over the same member set the primary path would
    /// touch (see [`fan_out_group_per_session`] /
    /// [`fallback_group_member_status`]). Both paths select the same
    /// members; only the primary SQL path is atomic.
    ///
    /// Shared by the worker fan-out and the manual console group review so the
    /// 404-fallback contract lives in exactly one place.
    pub(crate) async fn review_content_group_with_legacy_fallback(
        &self,
        content_group_key: &str,
        banned: bool,
        note: Option<&str>,
        exclude_session_id: Option<i64>,
    ) -> anyhow::Result<u64> {
        match self
            .admin_client
            .review_content_group(content_group_key, banned, note, exclude_session_id)
            .await
        {
            Ok(value) => Ok(value
                .get("updated")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)),
            Err(err) if is_admin_not_found_error(&err) => {
                fan_out_group_per_session(
                    &self.store,
                    &self.admin_client,
                    content_group_key,
                    banned,
                    note,
                    exclude_session_id,
                )
                .await
            },
            Err(err) => Err(err),
        }
    }

    async fn process_hard_policy_keep(
        &self,
        run_id: &str,
        candidate: ReviewCandidate,
    ) -> anyhow::Result<()> {
        let reason = automatic_unban_veto_reason(&candidate.packet)
            .ok_or_else(|| anyhow::anyhow!("hard policy keep called without a veto reason"))?;
        let prompt = "deterministic safety policy kept this high-risk moderation hit banned";
        let item = self.create_item(run_id, &candidate, prompt).await?;
        let note = format!(
            "ai-review: deterministic keep_banned; hit_key={}; reason={}",
            candidate.packet.hit_key, reason
        );
        self.admin_client
            .review_session(candidate.packet.banned_session_id, true, Some(&note))
            .await?;

        let decision = ReviewDecision {
            decision: ReviewDecisionKind::KeepBanned,
            confidence: 1.0,
            reason,
            safe_review_summary: "Automatic unban is disabled for this high-risk moderation hit."
                .to_string(),
            keyword_candidates: Vec::new(),
        };
        self.store
            .record_item_decision(&item.id, prompt, &decision)
            .await?;
        self.store
            .record_item_action(
                &item.id,
                true,
                "session kept banned by deterministic safety policy",
                &[],
                None,
            )
            .await?;
        self.record_success_counter(run_id, ReviewDecisionKind::KeepBanned)
            .await?;
        self.store
            .increment_run_counter(run_id, RunCounter::Reviewed(1))
            .await?;
        self.store
            .add_event(
                run_id,
                Some(&item.id),
                "hard_policy_veto",
                "warn",
                "Deterministic safety policy kept the session banned",
                &session_event_payload(
                    &candidate,
                    json!({
                        "decision": ReviewDecisionKind::KeepBanned.as_str(),
                        "matched_categories": candidate.packet.matched_categories,
                        "confidence": decision.confidence,
                        "reason": decision.reason,
                    }),
                ),
            )
            .await?;
        self.fan_out_group_decision(run_id, &item.id, &candidate, true)
            .await?;
        Ok(())
    }

    async fn process_reused_unban(
        &self,
        run_id: &str,
        candidate: ReviewCandidate,
    ) -> anyhow::Result<()> {
        let prompt = "reused previous AI unban from an identical-content group member";
        let item = self.create_item(run_id, &candidate, prompt).await?;
        let note = format!(
            "ai-review: reused previous unban from content group; hit_key={}; \
             content_group_key={}; review_fingerprint={}",
            candidate.packet.hit_key, candidate.content_group_key, candidate.review_fingerprint
        );
        let decision = ReviewDecision {
            decision: ReviewDecisionKind::Unban,
            confidence: 1.0,
            reason: "a session with identical normalized content in this group was previously \
                     unbanned"
                .to_string(),
            safe_review_summary: "previous AI review cleared this content group".to_string(),
            keyword_candidates: Vec::new(),
        };
        self.store
            .record_item_decision(&item.id, prompt, &decision)
            .await?;
        match self
            .admin_client
            .review_session(candidate.packet.banned_session_id, false, Some(&note))
            .await
        {
            Ok(()) => {
                self.store
                    .record_item_action(
                        &item.id,
                        true,
                        "session unbanned by prior content-group decision",
                        &[],
                        None,
                    )
                    .await?;
                self.record_success_counter(run_id, ReviewDecisionKind::Unban)
                    .await?;
                self.store
                    .increment_run_counter(run_id, RunCounter::Reviewed(1))
                    .await?;
                // Mirror the model-review path's `action_applied` event so the
                // console timeline shows content-group replayed unbans instead of
                // a silent gap between `session_prompted` and the next session.
                self.store
                    .add_event(
                        run_id,
                        Some(&item.id),
                        "action_reused",
                        "info",
                        "Reused prior AI unban from an identical-content group member",
                        &session_event_payload(
                            &candidate,
                            json!({
                                "decision": ReviewDecisionKind::Unban.as_str(),
                                "confidence": 1.0,
                            }),
                        ),
                    )
                    .await?;
                self.fan_out_group_decision(run_id, &item.id, &candidate, false)
                    .await?;
            },
            Err(err) => {
                let message = err.to_string();
                self.store
                    .record_item_action(&item.id, false, "reused unban failed", &[], Some(&message))
                    .await?;
                self.store
                    .increment_run_counter(run_id, RunCounter::Failed(1))
                    .await?;
            },
        }
        Ok(())
    }

    async fn create_item(
        &self,
        run_id: &str,
        candidate: &ReviewCandidate,
        prompt: &str,
    ) -> anyhow::Result<crate::db::ReviewItem> {
        let packet_json = serde_json::to_value(&candidate.packet)?;
        self.store
            .create_item(NewReviewItem {
                run_id,
                banned_session_id: candidate.session.id,
                hit_key: &candidate.session.hit_key,
                session_key: &candidate.session.session_key,
                session_id: &candidate.session.session_id,
                matched_keyword: &candidate.session.matched_keyword,
                review_fingerprint: &candidate.review_fingerprint,
                review_packet: &packet_json,
                prompt,
            })
            .await
    }

    async fn record_success_counter(
        &self,
        run_id: &str,
        decision: ReviewDecisionKind,
    ) -> anyhow::Result<()> {
        match decision {
            ReviewDecisionKind::Unban => {
                self.store
                    .increment_run_counter(run_id, RunCounter::Unbanned(1))
                    .await
            },
            ReviewDecisionKind::KeepBanned => {
                self.store
                    .increment_run_counter(run_id, RunCounter::KeptBanned(1))
                    .await
            },
        }
    }
}
